use agent_client_protocol::v2::schema::SessionId;
use anyhow::{Result, ensure};
use futures_util::future::BoxFuture;
use protocol::MessageId;
use rig::completion::{FinishReason, Usage};
use rig::streaming::Part;
use serde::Serialize;
use serde_json::Value;
use tokio::sync::mpsc;

use crate::runner::record;
use crate::{AgentEvent, Call};

#[derive(Clone, Copy, Serialize)]
#[serde(tag = "purpose", rename_all = "snake_case")]
pub(super) enum Purpose {
    Answer,
    Summary { source_end: usize },
}

#[derive(Clone, Copy, Serialize)]
pub(super) struct Attempt {
    #[serde(flatten)]
    pub purpose: Purpose,
    pub message_id: MessageId,
    pub turn: usize,
    pub attempt: usize,
}

/// Describes the envelope. An acknowledged tool envelope still requires admission.
#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Disposition {
    FinalText,
    ToolCalls,
    Rejected,
}

#[derive(Serialize)]
#[serde(untagged)]
pub(super) enum ModelAudit<'a> {
    Requested(Attempt),
    Failed {
        #[serde(flatten)]
        scope: Attempt,
        code: &'static str,
        #[serde(skip_serializing_if = "Option::is_none")]
        request_id: Option<&'a str>,
        #[serde(skip_serializing_if = "Option::is_none")]
        retry_delay_ms: Option<u64>,
    },
    Summary {
        #[serde(flatten)]
        scope: Attempt,
        usage: &'a Usage,
        accepted: bool,
    },
    Responded {
        #[serde(flatten)]
        scope: Attempt,
        text: String,
        calls: &'a [Call],
        usage: &'a Usage,
        finish_reason: Option<FinishReason>,
        disposition: Disposition,
    },
}

impl ModelAudit<'_> {
    pub fn wire(self) -> Result<(&'static str, Value)> {
        let kind = match self {
            Self::Failed { .. } => "model.failed",
            Self::Requested(_) => "model.requested",
            Self::Summary { .. } | Self::Responded { .. } => "model.responded",
        };
        let payload = serde_json::to_value(self)?;
        ensure!(
            serde_json::to_vec(&payload)?.len() <= protocol::MAX_BUFFER_BYTES,
            crate::execution::ExecutionError::ResponseTooLarge
        );
        Ok((kind, payload))
    }
}

pub(super) trait AuditSink: Send + Sync {
    fn record<'a>(&'a self, audit: ModelAudit<'a>) -> BoxFuture<'a, Result<()>>;
}

impl AuditSink for mpsc::Sender<AgentEvent> {
    fn record<'a>(&'a self, audit: ModelAudit<'a>) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let (kind, payload) = audit.wire()?;
            record(self, kind, payload).await?;
            Ok(())
        })
    }
}

/// Only fixed-size metadata crosses this boundary. Even answer fragments can
/// contain credentials split across multiple parts, so expose counts only.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct ThreadEvent {
    session_id: SessionId,
    message_id: MessageId,
    attempt: usize,
    #[serde(flatten)]
    update: Update,
}

#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(super) enum Update {
    Compacting {
        source_end: usize,
    },
    Retry {
        delay_ms: u64,
    },
    Text {
        part: Part,
        bytes: usize,
        complete: bool,
    },
    ToolInput {
        part: Part,
        complete: bool,
    },
    Usage {
        input: Option<u64>,
        output: Option<u64>,
        total: Option<u64>,
        context_tokens: Option<u64>,
    },
}

impl Update {
    fn part(&self) -> Option<Part> {
        match self {
            Self::Text { part, .. } | Self::ToolInput { part, .. } => Some(*part),
            Self::Compacting { .. } | Self::Usage { .. } | Self::Retry { .. } => None,
        }
    }
}

pub(super) struct Progress {
    session: SessionId,
    notify: Box<dyn Fn(ThreadEvent) + Send + Sync>,
}

impl Progress {
    pub fn new(session: SessionId, notify: impl Fn(ThreadEvent) + Send + Sync + 'static) -> Self {
        Self {
            session,
            notify: Box::new(notify),
        }
    }
}

pub(super) const CHUNK: usize = 32;
const MAX_UPDATES: usize = 64;

/// One stream owns one queue. Flush at every ready chunk, including before
/// waiting for more input. Limit traffic even if the transport stops draining.
pub(super) struct Presentation<'a> {
    destination: Option<&'a Progress>,
    scope: Attempt,
    pending: Vec<Update>,
    remaining: usize,
}

impl<'a> Presentation<'a> {
    pub fn new(destination: Option<&'a Progress>, scope: Attempt) -> Self {
        Self {
            destination,
            scope,
            pending: Vec::new(),
            remaining: MAX_UPDATES,
        }
    }

    pub fn replace(&mut self, update: Update) {
        if self.destination.is_none() || self.remaining == 0 {
            return;
        }
        self.pending
            .retain(|previous| previous.part() != update.part());
        if self.pending.len() == CHUNK {
            self.pending.remove(0);
        }
        self.pending.push(update);
    }

    pub fn flush(&mut self) {
        for update in std::mem::take(&mut self.pending)
            .into_iter()
            .take(self.remaining)
        {
            self.remaining -= 1;
            self.emit(update);
        }
    }

    pub fn compacting(&self, source_end: usize) {
        self.emit(Update::Compacting { source_end });
    }

    pub fn retry(&self, delay_ms: u64) {
        self.emit(Update::Retry { delay_ms });
    }

    pub fn usage(&self, usage: &Usage) {
        self.emit(Update::Usage {
            input: usage.input_tokens,
            output: usage.output_tokens,
            total: usage.total_tokens,
            context_tokens: usage.context_tokens(),
        });
    }

    fn emit(&self, update: Update) {
        if let Some(destination) = self.destination {
            (destination.notify)(ThreadEvent {
                session_id: destination.session.clone(),
                message_id: self.scope.message_id,
                attempt: self.scope.attempt,
                update,
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use protocol::RandomId;

    use super::*;

    #[test]
    fn coalescing_preserves_last_update_order_and_reserves_usage() -> Result<()> {
        let (tx, mut rx) = mpsc::channel(MAX_UPDATES + 1);
        let session =
            agent_client_protocol::v2::schema::SessionId::new(protocol::new_native_session_id());
        let scope = Attempt {
            purpose: Purpose::Answer,
            message_id: MessageId::random(),
            attempt: 2,
            turn: 2,
        };
        let progress = Progress::new(session.clone(), move |event| {
            assert!(tx.try_send(event).is_ok());
        });
        let mut queue = Presentation::new(Some(&progress), scope);
        let text = Part::new(0);
        queue.replace(Update::Text {
            part: text,
            bytes: 2,
            complete: false,
        });
        queue.replace(Update::ToolInput {
            part: Part::new(1),
            complete: false,
        });
        queue.replace(Update::Text {
            part: text,
            bytes: 5,
            complete: true,
        });
        queue.flush();
        for i in 0..100 {
            queue.replace(Update::ToolInput {
                part: Part::new(i),
                complete: true,
            });
            queue.flush();
        }
        queue.usage(&Usage::new().total_tokens(9));
        assert_eq!(rx.len(), MAX_UPDATES + 1);
        let event = serde_json::to_value(rx.try_recv()?)?;
        assert_eq!(event["kind"], "tool_input");
        assert_eq!(event["part"], 1);
        assert_eq!(event["sessionId"], session.to_string());
        assert_eq!(event["messageId"], scope.message_id.to_string());
        assert_eq!(event["attempt"], 2);
        let event = serde_json::to_value(rx.try_recv()?)?;
        assert_eq!(event["kind"], "text");
        assert_eq!(event["bytes"], 5);
        assert_eq!(event["complete"], true);
        while rx.len() > 1 {
            rx.try_recv()?;
        }
        let event = serde_json::to_value(rx.try_recv()?)?;
        assert_eq!(event["kind"], "usage");
        assert_eq!(event["total"], 9);
        Ok(())
    }
}
