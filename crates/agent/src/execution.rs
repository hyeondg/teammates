use std::fmt;
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use futures_util::future::BoxFuture;
use rig::driver::{Backoff, Deadline, Limits, PermitPool, PolicyClock, RetryPolicy, StallPolicy};
use rig::error::FailureClass;
use rig::operation::Completion;
use rig::{DynModel, ProviderError, http_client};
use tokio::time::Instant;

static PERMITS: LazyLock<PermitPool> = LazyLock::new(|| PermitPool::new(8));

/// Keep upstream details available for classification, but never chain their
/// bodies, URLs or headers into errors sent to ACP or the owner log.
pub(super) enum ExecutionError {
    Provider {
        error: Box<ProviderError>,
        class: FailureClass,
    },
    MissingCredential,
    InvalidRequest,
    InvalidPairing,
    ContextOverflow,
    NoProgress,
    OutputLimit,
    InvalidResponse,
    ResponseTooLarge,
    InvalidToolId,
    InvalidToolCall,
    Denied,
    ReceiptRejected,
    AuditRejected,
    Deadline,
    Budget,
}

impl ExecutionError {
    pub fn provider(error: ProviderError) -> Self {
        let class = error.failure_class();
        Self::Provider {
            error: Box::new(error),
            class,
        }
    }

    pub fn at(error: anyhow::Error, fallback: Self) -> Self {
        error.downcast::<Self>().unwrap_or(fallback)
    }

    pub fn code(&self) -> &'static str {
        match self {
            Self::Provider { error, class } => match error.as_ref() {
                ProviderError::TooLarge { .. } => "response_too_large",
                _ => class.as_str(),
            },
            Self::MissingCredential => "missing_credential",
            Self::InvalidRequest => "invalid_model_request",
            Self::InvalidPairing => "invalid_tool_pairing",
            Self::NoProgress => "compaction_no_progress",
            Self::OutputLimit => "output_limit_exceeded",
            Self::ContextOverflow => "context_overflow",
            Self::InvalidResponse => "incomplete_response",
            Self::ResponseTooLarge => "response_too_large",
            Self::InvalidToolId => "invalid_tool_id",
            Self::InvalidToolCall => "invalid_tool_call",
            Self::Denied => "permission_denied",
            Self::ReceiptRejected => "receipt_rejected",
            Self::AuditRejected => "audit_rejected",
            Self::Deadline => "deadline_exceeded",
            Self::Budget => "budget_exceeded",
        }
    }

    pub fn request_id(&self) -> Option<&str> {
        let Self::Provider { error, .. } = self else {
            return None;
        };
        error.provider_request_id().filter(|id| {
            id.len() <= 96
                && id.strip_prefix("req_").is_some_and(|suffix| {
                    !suffix.is_empty()
                        && suffix
                            .bytes()
                            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
                })
        })
    }
}

impl fmt::Display for ExecutionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.code())
    }
}
impl fmt::Debug for ExecutionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}
impl std::error::Error for ExecutionError {}

struct Clock(Instant);
impl PolicyClock for Clock {
    fn now(&self) -> Duration {
        self.0.elapsed()
    }
    fn sleep_until(&self, at: Duration) -> BoxFuture<'static, ()> {
        Box::pin(tokio::time::sleep_until(self.0 + at))
    }
}

pub(super) struct ExecutionPolicy {
    pub deadline: Instant,
    pub permits: PermitPool,
    pub retry: RetryPolicy,
}

impl ExecutionPolicy {
    pub fn new(deadline: Instant) -> Self {
        Self {
            deadline,
            permits: PERMITS.clone(),
            retry: RetryPolicy::new(1).with_backoff(Backoff::fixed(Duration::from_secs(1))),
        }
    }

    /// Build from the pinned, unlayered handle on every attempt. The retry
    /// policy is consulted by our loop only, never installed as a Rig layer.
    pub fn model(
        &self,
        model: &DynModel<Completion>,
    ) -> Result<DynModel<Completion>, ExecutionError> {
        let now = Instant::now();
        if now >= self.deadline {
            return Err(ExecutionError::Deadline);
        }
        Ok(model
            .clone()
            .with_clock(Arc::new(Clock(now)))
            .layer(self.permits.clone())
            .layer(Deadline::total(self.deadline - now))
            .layer(StallPolicy::new(Duration::from_secs(60)))
            .with_limits(Limits::max_response_bytes(protocol::MAX_BUFFER_BYTES)))
    }

    pub fn retry_at(
        &self,
        failure: &ExecutionError,
        observed: bool,
        retries: u32,
    ) -> Option<Instant> {
        let ExecutionError::Provider { error, class } = failure else {
            return None;
        };
        if observed || retries >= self.retry.retries || !self.retry.allows(*class) {
            return None;
        }
        // A transient classification alone cannot prove the upstream rejected
        // the POST. Never replay a lost reply, a stall or an ambiguous timeout.
        let safe = match class {
            FailureClass::RateLimited | FailureClass::Overloaded => {
                // A provider can also signal overload inside a successful stream.
                // Require the HTTP rejection metadata supplied by the transport.
                error.provider_response_headers()?;
                matches!(error.provider_response_status()?.as_u16(), 429 | 503 | 529)
            }
            FailureClass::Transport => {
                let ProviderError::Http(http) = error.as_ref() else {
                    return None;
                };
                let http_client::Error::Transient(cause) = http.as_ref() else {
                    return None;
                };
                cause.downcast_ref::<reqwest::Error>()?.is_connect()
            }
            _ => false,
        };
        if !safe {
            return None;
        }
        let delay = self
            .retry
            .delay_for(error, retries, std::time::SystemTime::now());
        let at = Instant::now().checked_add(delay)?;
        (at < self.deadline).then_some(at)
    }
}
