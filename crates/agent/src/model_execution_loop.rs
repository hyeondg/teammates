use std::collections::HashMap;

use anyhow::{Context, Result, ensure};
use futures_util::StreamExt;
use rig::completion::{CompletionRequest, CompletionResponse, FinishReason, Usage, UsageTotals};
use rig::message::{AssistantContent, Message};
use rig::operation::Completion;
use rig::streaming::{Item, Part, PartKind, StreamEvent, Streamed};

use crate::compaction::CompactionCheckpoint;
use crate::execution::ExecutionError;
use crate::native_tools::NativeCalls;
use crate::thread::RunningTurn;
use crate::thread_event::{Attempt, CHUNK, Disposition, ModelAudit, Presentation, Purpose, Update};

#[derive(Debug, Default, Clone, Copy, serde::Serialize, serde::Deserialize)]
pub(super) struct TurnUsage {
    pub latest: Option<Usage>,
    pub totals: UsageTotals,
}

impl TurnUsage {
    pub fn record(&mut self, usage: &Usage) {
        self.latest = Some(*usage);
        self.totals.record(usage);
    }
}

/// The only publishable transcript change is one final text answer. No
/// failure variant can carry a partial response or a synthetic tool result.
#[derive(Debug)]
pub(super) struct TurnOutcome {
    pub checkpoint: Option<CompactionCheckpoint>,
    pub usage: TurnUsage,
    pub disposition: Terminal,
}

#[derive(Debug)]
pub(super) enum Terminal {
    Completed(String),
    Failed(ExecutionError),
}

impl TurnOutcome {
    pub fn failed(error: anyhow::Error) -> Self {
        Self {
            usage: TurnUsage::default(),
            checkpoint: None,
            disposition: Terminal::Failed(ExecutionError::at(
                error,
                ExecutionError::InvalidRequest,
            )),
        }
    }
}

enum ExecutionState {
    Preparing,
    Compacting,
    Requesting(Purpose, Box<CompletionRequest>),
    Streaming(Attempt, Box<Streamed<Completion>>),
    AttemptFailed(Attempt, ExecutionError, bool),
    Backoff(tokio::time::Instant),
    Validating(Attempt, Box<CompletionResponse>),
    Recording(Box<Envelope>),
    ExecutingTools(NativeCalls),
    ApplyingResults(Message),
}

struct Envelope {
    response: CompletionResponse,
    calls: NativeCalls,
    scope: Attempt,
    disposition: Disposition,
}

pub(super) struct ModelExecutionLoop {
    turn: RunningTurn,
    history_len: usize,
    compacted: bool,
    round: usize,
    usage: TurnUsage,
}

impl ModelExecutionLoop {
    pub fn new(mut turn: RunningTurn, prompt: Message) -> Self {
        // Only admission appends the prompt. Rebuilding a request cannot add it again.
        let history_len = turn.conversation.messages().len();
        turn.conversation.push(prompt);
        Self {
            turn,
            history_len,
            compacted: false,
            round: 1,
            usage: TurnUsage::default(),
        }
    }

    pub async fn drive(mut self) -> TurnOutcome {
        let disposition = match tokio::time::timeout_at(self.turn.policy.deadline, self.run())
            .await
            .unwrap_or(Err(ExecutionError::Deadline))
        {
            Ok(text) => Terminal::Completed(text),
            Err(error) => Terminal::Failed(error),
        };
        TurnOutcome {
            checkpoint: self.turn.checkpoint.filter(|_| self.compacted),
            usage: self.usage,
            disposition,
        }
    }

    /// Retry and compaction precede all effects. Neither path is reachable
    /// from a rejected audit, tool execution or a missing receipt.
    async fn run(&mut self) -> Result<String, ExecutionError> {
        use ExecutionState::*;
        let mut state = Preparing;
        let mut retries = 0;
        loop {
            if tokio::time::Instant::now() >= self.turn.policy.deadline {
                return Err(ExecutionError::Deadline);
            }
            state = match state {
                Preparing => match self.turn.build_completion_request() {
                    Ok(request) => Requesting(Purpose::Answer, Box::new(request)),
                    Err(ExecutionError::ContextOverflow) if !self.compacted => Compacting,
                    Err(error) => return Err(error),
                },
                Compacting => {
                    self.compacted = true;
                    let (source_end, request) = self.turn.summary_request(self.history_len)?;
                    Requesting(Purpose::Summary { source_end }, Box::new(request))
                }
                Requesting(purpose, request) => {
                    let attempt = self
                        .turn
                        .budget
                        .reserve_attempt()
                        .map_err(|_| ExecutionError::Budget)?;
                    let scope = Attempt {
                        purpose,
                        message_id: self.turn.message_id,
                        turn: self.round,
                        attempt,
                    };
                    self.turn
                        .environment
                        .record(ModelAudit::Requested(scope))
                        .await
                        .map_err(|_| ExecutionError::AuditRejected)?;
                    if let Purpose::Summary { source_end } = purpose {
                        Presentation::new(self.turn.environment.progress.as_ref(), scope)
                            .compacting(source_end);
                    }
                    match self.turn.policy.model(&self.turn.model)?.stream(*request) {
                        Ok(stream) => Streaming(scope, Box::new(stream)),
                        Err(error) => AttemptFailed(scope, ExecutionError::provider(error), false),
                    }
                }
                Streaming(scope, stream) => {
                    let progress =
                        Presentation::new(self.turn.environment.progress.as_ref(), scope);
                    let mut observed = false;
                    match consume_stream(*stream, progress, &mut observed).await {
                        Ok(response) => {
                            self.usage.record(&response.usage);
                            Validating(scope, Box::new(response))
                        }
                        Err(error) => AttemptFailed(
                            scope,
                            ExecutionError::at(error, ExecutionError::InvalidResponse),
                            observed,
                        ),
                    }
                }
                AttemptFailed(scope, error, observed) => {
                    let answer = matches!(scope.purpose, Purpose::Answer);
                    let retry = if answer && self.turn.budget.can_attempt() {
                        self.turn.policy.retry_at(&error, observed, retries)
                    } else {
                        None
                    };
                    self.turn
                        .environment
                        .record(ModelAudit::Failed {
                            scope,
                            code: error.code(),
                            request_id: error.request_id(),
                            retry_delay_ms: retry.map(|at| {
                                at.saturating_duration_since(tokio::time::Instant::now())
                                    .as_millis() as u64
                            }),
                        })
                        .await
                        .map_err(|_| ExecutionError::AuditRejected)?;
                    if answer
                        && !observed
                        && !self.compacted
                        && matches!(
                            error,
                            ExecutionError::Provider {
                                class: rig::error::FailureClass::ContextOverflow,
                                ..
                            }
                        )
                    {
                        Compacting
                    } else if let Some(at) = retry {
                        Presentation::new(self.turn.environment.progress.as_ref(), scope).retry(
                            at.saturating_duration_since(tokio::time::Instant::now())
                                .as_millis() as u64,
                        );
                        retries += 1;
                        Backoff(at)
                    } else {
                        return Err(error);
                    }
                }
                Backoff(at) => {
                    tokio::time::sleep_until(at).await;
                    Preparing
                }
                Validating(scope, response) => Recording(Box::new(
                    Envelope::validate(*response, scope)
                        .map_err(|e| ExecutionError::at(e, ExecutionError::InvalidResponse))?,
                )),
                Recording(envelope)
                    if matches!(envelope.scope.purpose, Purpose::Summary { .. }) =>
                {
                    let Envelope {
                        response,
                        scope,
                        disposition,
                        ..
                    } = *envelope;
                    let Purpose::Summary { source_end } = scope.purpose else {
                        return Err(ExecutionError::InvalidResponse);
                    };
                    let checkpoint = if matches!(disposition, Disposition::FinalText) {
                        CompactionCheckpoint::new(&self.turn, source_end, response.text())
                    } else {
                        Err(ExecutionError::InvalidResponse)
                    };
                    // A summary is private projection data. Neither the owner nor
                    // the transcript receives its text or any attempted calls.
                    self.turn
                        .environment
                        .record(ModelAudit::Summary {
                            scope,
                            usage: &response.usage,
                            accepted: checkpoint.is_ok(),
                        })
                        .await
                        .map_err(|_| ExecutionError::AuditRejected)?;
                    self.turn.checkpoint = Some(checkpoint?);
                    Preparing
                }
                Recording(envelope) => {
                    let Envelope {
                        response,
                        calls,
                        scope,
                        disposition,
                    } = *envelope;
                    self.turn
                        .environment
                        .record(ModelAudit::Responded {
                            scope,
                            text: response.text(),
                            calls: calls.as_slice(),
                            usage: &response.usage,
                            finish_reason: response.finish_reason(),
                            disposition,
                        })
                        .await
                        .map_err(|e| ExecutionError::at(e, ExecutionError::AuditRejected))?;
                    let message = response.message().ok_or(ExecutionError::InvalidResponse)?;
                    match disposition {
                        Disposition::FinalText => {
                            self.turn.conversation.push(message);
                            return Ok(response.text());
                        }
                        Disposition::ToolCalls => {
                            self.turn.conversation.push(message);
                            ExecutingTools(calls)
                        }
                        Disposition::Rejected => return Err(ExecutionError::InvalidResponse),
                    }
                }
                ExecutingTools(calls) => ApplyingResults(
                    calls
                        .execute(
                            &self.turn.environment.tools,
                            self.round,
                            &mut self.turn.budget,
                        )
                        .await?,
                ),
                ApplyingResults(message) => {
                    self.turn.conversation.push(message);
                    retries = 0;
                    self.round += 1;
                    Preparing
                }
            }
        }
    }
}

/// Rig owns assembly. Track only byte counts by Part so interleaved deltas
/// cannot be merged or counted twice when the completed block arrives.
#[derive(Default)]
struct ResponseBytes {
    open: HashMap<Part, usize>,
    total: usize,
}

impl ResponseBytes {
    fn observe(&mut self, item: Item<StreamEvent>, progress: &mut Presentation<'_>) -> Result<()> {
        let bytes = match item {
            Item::Unknown(payload) => serde_json::to_vec(payload.value())?.len(),
            Item::Event(StreamEvent::Start { part, kind, .. }) => {
                if kind == PartKind::ToolCall {
                    progress.replace(Update::ToolInput {
                        part,
                        complete: false,
                    });
                }
                ensure!(self.open.insert(part, 0).is_none(), "invalid_stream_part");
                1
            }
            Item::Event(StreamEvent::Text { part, text }) => {
                let count = self.open.get_mut(&part).context("invalid_stream_part")?;
                *count += text.len();
                progress.replace(Update::Text {
                    part,
                    bytes: *count,
                    complete: false,
                });
                text.len()
            }
            Item::Event(
                StreamEvent::Reasoning { part, text } | StreamEvent::Arguments { part, json: text },
            ) => {
                let count = self.open.get_mut(&part).context("invalid_stream_part")?;
                *count += text.len();
                text.len()
            }
            Item::Event(StreamEvent::End { part, content }) => {
                let counted = self.open.remove(&part).context("invalid_stream_part")?;
                match &content {
                    AssistantContent::Text(text) => progress.replace(Update::Text {
                        part,
                        bytes: text.text.len(),
                        complete: true,
                    }),
                    AssistantContent::ToolCall(_) => progress.replace(Update::ToolInput {
                        part,
                        complete: true,
                    }),
                    _ => {}
                }
                serde_json::to_vec(&content)?.len().saturating_sub(counted)
            }
        };
        self.total = self
            .total
            .checked_add(bytes)
            .context(ExecutionError::ResponseTooLarge)?;
        ensure!(
            self.total <= protocol::MAX_BUFFER_BYTES,
            ExecutionError::ResponseTooLarge
        );
        Ok(())
    }
}

async fn consume_stream(
    mut stream: Streamed<Completion>,
    mut progress: Presentation<'_>,
    observed: &mut bool,
) -> Result<CompletionResponse> {
    let mut bytes = ResponseBytes::default();
    let mut ready = 0;
    // Check each item before polling another. Buffering a chunk of raw provider
    // items here would multiply the response limit by the chunk size.
    while let Some(item) = std::future::poll_fn(|cx| {
        let next = stream.poll_next_unpin(cx);
        if next.is_pending() {
            progress.flush();
            ready = 0;
        }
        next
    })
    .await
    {
        let item = item.map_err(ExecutionError::provider)?;
        *observed = true;
        bytes.observe(item, &mut progress)?;
        ready += 1;
        if ready == CHUNK {
            progress.flush();
            ready = 0;
            // A continuously ready provider must still yield to session cancellation.
            tokio::task::yield_now().await;
        }
    }
    progress.flush();
    // End closes a single part. Only finish establishes provider termination.
    let response = stream.finish().await.map_err(ExecutionError::provider)?;
    ensure!(bytes.open.is_empty(), "incomplete_response");
    progress.usage(&response.usage);
    Ok(response)
}

impl Envelope {
    fn validate(response: CompletionResponse, scope: Attempt) -> Result<Self> {
        ensure!(
            response.error.is_none()
                && response.aborted.is_none()
                && response.unfinished_calls().next().is_none(),
            "incomplete_response"
        );
        let calls = NativeCalls::parse(&response)?;
        let text = response.text();
        let disposition = match response.finish_reason() {
            Some(FinishReason::Stop) if calls.as_slice().is_empty() && !text.trim().is_empty() => {
                Disposition::FinalText
            }
            Some(FinishReason::ToolCalls) if !calls.as_slice().is_empty() => Disposition::ToolCalls,
            _ => Disposition::Rejected,
        };
        Ok(Self {
            response,
            calls,
            scope,
            disposition,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use anyhow::bail;
    use protocol::{Actor, DocumentId, Grants, RandomId, RunId};
    use rig::Model;
    use rig::conversation::Conversation;
    use rig::message::ToolResultContent;
    use rig::operation::Finish;
    use rig::test_utils::{MockRuntime, MockScript, MockStreamEvent as Event};
    use serde_json::{Value, json};
    use tokio::sync::{mpsc, oneshot};
    use tokio::task::JoinHandle;
    use tokio::time::timeout;

    use super::*;
    use crate::execution::ExecutionPolicy;
    use crate::thread_event::Progress;
    use crate::turn_budget::TurnBudget;
    use crate::{AgentEvent, Task};

    const LIMIT: Duration = Duration::from_secs(5);

    fn end(reason: FinishReason) -> Event {
        Event::FinalResponse(Finish {
            reason: Some(reason),
            ..Default::default()
        })
    }

    fn answer() -> Vec<Event> {
        vec![Event::text("done"), end(FinishReason::Stop)]
    }

    const FILE: &str = "82bc09ad-4515-4aaa-a27e-b0e445006c95";

    fn file_arguments() -> Value {
        json!({"document_id": FILE})
    }

    fn read(id: &str) -> Vec<Event> {
        vec![
            Event::tool_call(id, "read_file", file_arguments()),
            end(FinishReason::ToolCalls),
        ]
    }

    fn batch(second_id: &str) -> Vec<Event> {
        vec![
            Event::tool_call("a", "read_file", file_arguments()),
            Event::tool_call(second_id, "memory_for_file", file_arguments()),
            end(FinishReason::ToolCalls),
        ]
    }

    fn long_history() -> Conversation {
        Conversation::from_messages([
            Message::user("old private question".repeat(40)),
            Message::assistant("old answer"),
            Message::user("recent"),
            Message::assistant("keep"),
        ])
    }

    fn overflow() -> Vec<Event> {
        vec![Event::Error(rig::test_utils::MockError::provider(
            "prompt is too long",
        ))]
    }

    #[test]
    fn usage_keeps_unknown_latest_and_does_not_double_charge_cache() {
        let mut usage = TurnUsage::default();
        assert!(usage.latest.is_none());
        usage.record(
            &Usage::new()
                .input_tokens(100)
                .cached_input_tokens(20)
                .cache_creation_input_tokens(30)
                .output_tokens(4),
        );
        assert_eq!(usage.latest.unwrap().context_tokens(), Some(104));
        usage.record(&Usage::new());
        assert_eq!(usage.latest.unwrap().context_tokens(), None);
        assert_eq!(usage.totals.calls, 2);
        assert_eq!(usage.totals.tokens.input_tokens, Some(100));
        assert_eq!(usage.totals.tokens.cached_input_tokens, Some(20));
        assert_eq!(usage.totals.tokens.cache_creation_input_tokens, Some(30));
        assert!(!usage.totals.tokens.tokens_complete());
        assert_eq!(usage.totals.unpriced, 2);
    }

    #[tokio::test]
    async fn upstream_overflow_projects_once_and_keeps_the_live_tool_exchange() -> Result<()> {
        let mut scenario = Scenario::with_prefix(
            vec![read("a"), overflow(), answer(), answer()],
            4,
            1,
            long_history(),
        )?;
        scenario.model_step(1).await?;
        let reply = scenario.invocation("a", 1).await?;
        assert!(reply.send(Ok(json!({"receipt_id":"only-once"}))).is_ok());
        scenario.audit("model.requested", 2).await?;
        assert_eq!(
            scenario.audit("model.failed", 2).await?["code"],
            "context_overflow"
        );
        let summary = scenario.attempt_audit("model.requested", 2, 3).await?;
        assert_eq!(summary["purpose"], "summary");
        assert_eq!(summary["source_end"], 2);
        let audit = scenario.attempt_audit("model.responded", 2, 3).await?;
        assert_eq!(audit["accepted"], true);
        assert!(audit.get("text").is_none());
        let resumed = scenario.attempt_audit("model.requested", 2, 4).await?;
        assert_eq!(resumed["purpose"], "answer");
        assert_eq!(summary["message_id"], resumed["message_id"]);
        scenario.attempt_audit("model.responded", 2, 4).await?;
        let outcome = timeout(LIMIT, &mut scenario.running).await??;
        assert!(matches!(outcome.disposition,Terminal::Completed(text) if text=="done"));
        assert_eq!(outcome.usage.totals.calls, 3);
        let requests = scenario.model.requests();
        let [_, original, summary, resumed] = requests.as_slice() else {
            bail!("wrong request count")
        };
        assert_eq!(summary.max_tokens, Some(512));
        assert!(summary.tools.is_empty());
        assert_eq!(summary.chat_history.len(), 4);
        assert_eq!(
            summary.chat_history[0].as_ref(),
            &Message::system("instructions")
        );
        assert_eq!(summary.chat_history[1..3], original.chat_history[1..3]);
        assert_eq!(resumed.chat_history[0], original.chat_history[0]);
        // Rig joins adjacent user messages for the wire. The summary and
        // retained question must remain separate content blocks.
        let Message::User { content } = resumed.chat_history[1].as_ref() else {
            bail!("missing summary")
        };
        assert_eq!(
            content.last().and_then(|item| item.as_text()),
            Some("recent")
        );
        assert!(
            content
                .first()
                .and_then(|item| item.as_text())
                .is_some_and(|text| text.ends_with("done"))
        );
        assert_eq!(resumed.chat_history[2..], original.chat_history[4..]);
        assert_eq!(resumed.tools, original.tools);

        assert!(scenario.events.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn compaction_stops_on_expansion_tool_requests_or_repeat_overflow() -> Result<()> {
        for (summary, code) in [
            (
                vec![Event::text("long".repeat(500)), end(FinishReason::Stop)],
                "compaction_no_progress",
            ),
            (read("forbidden"), "incomplete_response"),
            (answer(), "context_overflow"),
        ] {
            let mut scenario = Scenario::with_prefix(
                vec![overflow(), summary, overflow(), answer()],
                4,
                1,
                long_history(),
            )?;
            scenario.audit("model.requested", 1).await?;
            scenario.audit("model.failed", 1).await?;
            scenario.attempt_audit("model.requested", 1, 2).await?;
            let audit = scenario.attempt_audit("model.responded", 1, 2).await?;
            let accepted = code == "context_overflow";
            assert_eq!(audit["accepted"], accepted);
            if accepted {
                scenario.attempt_audit("model.requested", 1, 3).await?;
                scenario.attempt_audit("model.failed", 1, 3).await?;
            }
            let model = scenario.model.clone();
            assert_eq!(scenario.finish().await.unwrap_err().to_string(), code);
            assert_eq!(model.request_count(), if accepted { 3 } else { 2 });
        }
        Ok(())
    }

    #[tokio::test]
    async fn compaction_needs_answer_capacity_and_an_unobserved_failure() -> Result<()> {
        for partial in [false, true] {
            let mut script = overflow();
            if partial {
                script.insert(0, Event::text("started"));
            }
            let mut scenario = Scenario::with_prefix(
                vec![script, answer()],
                if partial { 4 } else { 2 },
                1,
                long_history(),
            )?;
            scenario.audit("model.requested", 1).await?;
            scenario.audit("model.failed", 1).await?;
            let model = scenario.model.clone();
            let error = scenario.finish().await.unwrap_err();
            assert_eq!(
                error.to_string(),
                if partial {
                    "context_overflow"
                } else {
                    "budget_exceeded"
                }
            );
            assert_eq!(model.request_count(), 1);
        }
        Ok(())
    }

    fn history() -> Vec<Message> {
        vec![Message::user("previous"), Message::assistant("committed")]
    }

    struct Scenario {
        model: Model<MockScript, MockRuntime>,
        events: mpsc::Receiver<AgentEvent>,
        running: JoinHandle<TurnOutcome>,
    }

    impl Scenario {
        fn start(script: Vec<Vec<Event>>, turns: usize, tools: usize) -> Result<Self> {
            Self::with_prefix(script, turns, tools, Conversation::from_messages(history()))
        }

        fn with_prefix(
            script: Vec<Vec<Event>>,
            turns: usize,
            tools: usize,
            conversation: Conversation,
        ) -> Result<Self> {
            Self::run(script, turns, tools, conversation, None)
        }

        fn run(
            script: Vec<Vec<Event>>,
            turns: usize,
            tools: usize,
            conversation: Conversation,
            progress: Option<Progress>,
        ) -> Result<Self> {
            Self::configured(
                script,
                turns,
                tools,
                conversation,
                progress,
                ExecutionPolicy::new(tokio::time::Instant::now() + Duration::from_secs(180)),
            )
        }

        fn configured(
            script: Vec<Vec<Event>>,
            turns: usize,
            tools: usize,
            conversation: Conversation,
            progress: Option<Progress>,
            policy: ExecutionPolicy,
        ) -> Result<Self> {
            let model = Model::from_stream_turns(script);
            let task = Task {
                run_id: RunId::random(),
                source: crate::TaskSource::fixture(
                    DocumentId::parse(FILE, "document_id")?,
                    "file.rs",
                    b"test",
                ),
                turns,
                tools,
                peers: Vec::new(),
                subagents: Vec::new(),
            };
            let actor = Actor::agent("test", "reader", None).with_grants(Grants {
                allow_read_file: true,
                ..Grants::default()
            });
            let (sender, events) = mpsc::channel(8);
            let mut environment = crate::task::TaskWorkspace::bind(&task, &actor, sender)?;
            environment.progress = progress;
            let provider = protocol::LanguageModelProviderId::from_config(
                "fixture",
                "openai",
                "chat",
                "https://example.org",
            );
            let thread = RunningTurn {
                scope: crate::compaction::Scope {
                    revision: "fixture".into(),
                    model: protocol::LanguageModelId::from_provider(provider, "fixture"),
                },
                checkpoint: None,
                instructions: "instructions".into(),
                message_id: protocol::MessageId::random(),
                policy,
                budget: TurnBudget::new(turns, task.tools),
                environment,
                model: model.clone().erase(),
                max_tokens: None,
                temperature: None,
                conversation,
                preamble_suffix: "\ncontext".into(),
            };
            let execution = ModelExecutionLoop::new(thread, Message::user("question"));
            let running = tokio::spawn(execution.drive());
            Ok(Self {
                model,
                events,
                running,
            })
        }

        async fn next(&mut self) -> Result<AgentEvent> {
            timeout(LIMIT, self.events.recv())
                .await?
                .context("missing event")
        }

        async fn audit(&mut self, expected: &str, turn: usize) -> Result<Value> {
            self.attempt_audit(expected, turn, turn).await
        }

        async fn attempt_audit(
            &mut self,
            expected: &str,
            turn: usize,
            attempt: usize,
        ) -> Result<Value> {
            let AgentEvent::Durable {
                kind,
                payload,
                acknowledgement,
            } = self.next().await?
            else {
                bail!("expected {expected}");
            };
            assert_eq!(kind, expected);
            assert_eq!(payload["turn"], turn);
            assert_eq!(payload["attempt"], attempt);
            assert_eq!(
                self.model.request_count(),
                if expected == "model.requested" {
                    attempt - 1
                } else {
                    attempt
                }
            );
            assert!(self.events.is_empty());
            assert!(acknowledgement.send(Ok("recorded".into())).is_ok());
            Ok(payload)
        }

        async fn model_step(&mut self, turn: usize) -> Result<Value> {
            self.audit("model.requested", turn).await?;
            self.audit("model.responded", turn).await
        }

        async fn invocation(
            &mut self,
            id: &str,
            expected_turn: usize,
        ) -> Result<oneshot::Sender<Result<Value>>> {
            let AgentEvent::Invoke {
                call, turn, reply, ..
            } = self.next().await?
            else {
                bail!("expected tool call {id}");
            };
            assert_eq!(turn, expected_turn);
            assert_eq!(call.call_id, id);
            assert_eq!(call.arguments, file_arguments());
            Ok(reply)
        }

        async fn finish(mut self) -> Result<String> {
            let result=timeout(LIMIT,async {
        loop {
          tokio::select! {
            result=&mut self.running => return result,
            Some(event)=self.events.recv()=> {
              let AgentEvent::Durable {kind,acknowledgement,..}=event else {panic!("unexpected effect")};
              assert_eq!(kind,"model.failed");
              assert!(acknowledgement.send(Ok("recorded".into())).is_ok());
            }
          }
        }
      }).await??;
            assert!(self.events.is_empty());
            match result.disposition {
                Terminal::Completed(text) => Ok(text),
                Terminal::Failed(error) => Err(error.into()),
            }
        }
    }

    fn rejection(status: u16, delay: u64) -> Event {
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert("retry-after", delay.to_string().parse().unwrap());
        let response = rig::ProviderResponseError::new(
            reqwest::StatusCode::from_u16(status).unwrap(),
            "private body",
        )
        .with_provider_request_id(Some("req_fixture".into()))
        .with_headers(Some(headers));
        Event::Error(rig::test_utils::MockError::ProviderResponse(response))
    }

    fn limited(
        script: Vec<Vec<Event>>,
        attempts: usize,
        seconds: u64,
        pool: rig::driver::PermitPool,
    ) -> Result<Scenario> {
        let mut policy =
            ExecutionPolicy::new(tokio::time::Instant::now() + Duration::from_secs(seconds));
        policy.permits = pool;
        Scenario::configured(
            script,
            attempts,
            1,
            Conversation::from_messages(history()),
            None,
            policy,
        )
    }

    #[tokio::test(start_paused = true)]
    async fn each_retry_is_charged_and_acknowledged_without_replaying_a_tool() -> Result<()> {
        let pool = rig::driver::PermitPool::new(1);
        let mut scenario = limited(
            vec![read("a"), vec![rejection(429, 3)], answer()],
            3,
            30,
            pool.clone(),
        )?;
        scenario.model_step(1).await?;
        let reply = scenario.invocation("a", 1).await?;
        assert!(reply.send(Ok(json!({"receipt_id":"unique"}))).is_ok());
        let request = scenario.audit("model.requested", 2).await?;
        let failed = scenario.audit("model.failed", 2).await?;
        assert_eq!(failed["code"], "rate_limited");
        assert_eq!(failed["request_id"], "req_fixture");
        assert_eq!(failed["retry_delay_ms"], 3000);
        assert!(!failed.to_string().contains("private"));
        assert_eq!(pool.available(), 1);
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_secs(2)).await;
        tokio::task::yield_now().await;
        assert!(scenario.events.is_empty());
        let retried = scenario.attempt_audit("model.requested", 2, 3).await?;
        assert_eq!(retried["message_id"], request["message_id"]);
        scenario.attempt_audit("model.responded", 2, 3).await?;
        let requests = scenario.model.requests();
        assert_eq!(requests.len(), 3);
        assert_eq!(requests[1].chat_history, requests[2].chat_history);
        assert_eq!(scenario.finish().await?, "done");
        assert_eq!(pool.available(), 1);
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn exhaustion_ambiguous_failures_and_partial_output_stop_without_replay() -> Result<()> {
        for (script, attempts, code) in [
            (vec![rejection(429, 0)], 1, "rate_limited"),
            (vec![rejection(503, 30)], 2, "overloaded"),
            (vec![rejection(400, 0)], 2, "final"),
            (vec![rejection(401, 0)], 2, "auth"),
            (
                vec![Event::text("partial"), rejection(503, 0)],
                2,
                "overloaded",
            ),
            (
                vec![Event::Error(rig::test_utils::MockError::Stalled(
                    Duration::from_secs(1),
                ))],
                2,
                "timeout",
            ),
            (vec![Event::text("unfinished")], 2, "transport"),
        ] {
            let pool = rig::driver::PermitPool::new(1);
            let mut scenario = limited(vec![script, answer()], attempts, 20, pool.clone())?;
            scenario.audit("model.requested", 1).await?;
            let failure = scenario.audit("model.failed", 1).await?;
            assert_eq!(failure["code"], code);
            assert!(failure.get("retry_delay_ms").is_none());
            let model = scenario.model.clone();
            let error = scenario.finish().await.expect_err("unexpected retry");
            assert_eq!(error.to_string(), code);
            assert!(!format!("{error:?}").contains("private"));
            assert_eq!(model.request_count(), 1);
            assert_eq!(pool.available(), 1);
        }
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn rejected_failure_audit_blocks_retry() -> Result<()> {
        let pool = rig::driver::PermitPool::new(1);
        let mut scenario = limited(vec![vec![rejection(429, 0)], answer()], 2, 20, pool.clone())?;
        scenario.audit("model.requested", 1).await?;
        let AgentEvent::Durable {
            kind,
            acknowledgement,
            ..
        } = scenario.next().await?
        else {
            bail!("missing failure record");
        };
        assert_eq!(kind, "model.failed");
        assert_eq!(pool.available(), 1);
        drop(acknowledgement);
        let model = scenario.model.clone();
        assert_eq!(
            scenario.finish().await.unwrap_err().to_string(),
            "audit_rejected"
        );
        assert_eq!(model.request_count(), 1);
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn a_second_rejection_ends_the_round_even_with_unused_capacity() -> Result<()> {
        let pool = rig::driver::PermitPool::new(1);
        let mut scenario = limited(
            vec![vec![rejection(429, 1)], vec![rejection(503, 1)], answer()],
            3,
            20,
            pool.clone(),
        )?;
        scenario.audit("model.requested", 1).await?;
        scenario.audit("model.failed", 1).await?;
        scenario.attempt_audit("model.requested", 1, 2).await?;
        let failure = scenario.attempt_audit("model.failed", 1, 2).await?;
        assert!(failure.get("retry_delay_ms").is_none());
        let model = scenario.model.clone();
        assert_eq!(
            scenario.finish().await.unwrap_err().to_string(),
            "overloaded"
        );
        assert_eq!(model.request_count(), 2);
        assert_eq!(pool.available(), 1);
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn cancellation_during_permit_wait_or_backoff_never_opens_another_request() -> Result<()>
    {
        for blocked in [true, false] {
            let pool = rig::driver::PermitPool::new(1);
            let permit = blocked.then(|| pool.try_acquire().unwrap());
            let mut scenario =
                limited(vec![vec![rejection(503, 4)], answer()], 2, 20, pool.clone())?;
            scenario.audit("model.requested", 1).await?;
            if !blocked {
                scenario.audit("model.failed", 1).await?;
            }
            tokio::task::yield_now().await;
            assert!(scenario.events.is_empty());
            scenario.running.abort();
            assert!(scenario.running.await.unwrap_err().is_cancelled());
            drop(permit);
            tokio::time::advance(Duration::from_secs(21)).await;
            assert_eq!(scenario.model.request_count(), usize::from(!blocked));
            assert_eq!(pool.available(), 1);
        }
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn a_second_round_inherits_the_original_deadline() -> Result<()> {
        let pool = rig::driver::PermitPool::new(1);
        let mut scenario = limited(vec![read("a"), answer()], 2, 10, pool.clone())?;
        scenario.model_step(1).await?;
        let reply = scenario.invocation("a", 1).await?;
        tokio::time::advance(Duration::from_secs(8)).await;
        let held = pool.try_acquire().unwrap();
        assert!(reply.send(Ok(json!({}))).is_ok());
        scenario.audit("model.requested", 2).await?;
        tokio::time::advance(Duration::from_secs(3)).await;
        assert!(matches!(
            scenario.running.await?.disposition,
            Terminal::Failed(ExecutionError::Deadline)
        ));
        drop(held);
        assert_eq!(pool.available(), 1);
        assert_eq!(scenario.model.request_count(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn rejected_finishes_are_audited_once_and_cannot_authorize_tools() -> Result<()> {
        for reason in [
            FinishReason::Other("future_reason".into()),
            FinishReason::ContentFilter,
            FinishReason::Length,
        ] {
            let response = vec![
                Event::tool_call("a", "read_file", file_arguments()),
                end(reason),
            ];
            let mut scenario = Scenario::start(vec![response, answer()], 2, 1)?;
            let audit = scenario.model_step(1).await?;
            assert_eq!(audit["disposition"], "rejected");
            let model = scenario.model.clone();
            assert_eq!(
                scenario
                    .finish()
                    .await
                    .expect_err("invalid finish")
                    .to_string(),
                "incomplete_response"
            );
            assert_eq!(model.request_count(), 1);
        }
        Ok(())
    }

    #[tokio::test]
    async fn interleaved_parts_are_charged_once_and_usage_survives_the_turn() -> Result<()> {
        use rig::completion::Usage;
        let first = vec![
            Event::tool_call_name_delta("a", "read_file"),
            Event::tool_call_name_delta("b", "memory_for_file"),
            Event::tool_call_arguments_delta("a", r#"{"document_id":"#),
            Event::tool_call_arguments_delta("b", file_arguments().to_string()),
            Event::tool_call_arguments_delta("a", format!("\"{FILE}\"}}")),
            Event::tool_call_end("b"),
            Event::tool_call_end("a"),
            Event::FinalResponse(Finish {
                reason: Some(FinishReason::ToolCalls),
                usage: Usage::new().total_tokens(11),
                ..Default::default()
            }),
        ];
        let last = vec![
            Event::text("done"),
            Event::FinalResponse(Finish {
                reason: Some(FinishReason::Stop),
                usage: Usage::new().total_tokens(7),
                ..Default::default()
            }),
        ];
        let mut scenario = Scenario::start(vec![first, last], 2, 2)?;
        let audit = scenario.model_step(1).await?;
        assert_eq!(audit["disposition"], "tool_calls");
        for id in ["a", "b"] {
            let reply = scenario.invocation(id, 1).await?;
            assert!(reply.send(Ok(json!({}))).is_ok());
        }
        assert_eq!(scenario.model_step(2).await?["disposition"], "final_text");
        let outcome = timeout(LIMIT, &mut scenario.running).await??;
        assert_eq!(outcome.usage.totals.calls, 2);
        assert_eq!(outcome.usage.totals.tokens.total_tokens, Some(18));
        assert!(matches!(outcome.disposition,Terminal::Completed(text) if text=="done"));
        assert_eq!(scenario.model.request_count(), 2);
        assert!(scenario.events.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn presentation_excludes_provider_data_and_cannot_finish_a_turn() -> Result<()> {
        let (tx, mut rx) = mpsc::channel(8);
        let progress = Progress::new(
            agent_client_protocol::v2::schema::SessionId::new(protocol::new_native_session_id()),
            move |event| {
                assert!(tx.try_send(event).is_ok());
            },
        );
        let script = vec![
            Event::unknown(json!({"opaque":"secret"})),
            Event::reasoning("private").with_reasoning_id("signature"),
            Event::text_start("item", Some(json!({"native":"secret"}))),
            Event::text("sensitive"),
            end(FinishReason::Stop),
        ];
        let mut scenario = Scenario::run(
            vec![script],
            1,
            0,
            Conversation::from_messages(history()),
            Some(progress),
        )?;
        scenario.audit("model.requested", 1).await?;
        let AgentEvent::Durable {
            acknowledgement, ..
        } = scenario.next().await?
        else {
            bail!("missing response audit")
        };
        assert!(!scenario.running.is_finished());
        let mut updates = Vec::new();
        while let Ok(event) = rx.try_recv() {
            updates.push(serde_json::to_value(event)?);
        }
        assert_eq!(updates.len(), 2);
        assert_eq!(updates[0]["kind"], "text");
        assert_eq!(updates[0]["bytes"], 9);
        assert_eq!(updates[0]["complete"], true);
        assert_eq!(updates[1]["kind"], "usage");
        for private in [
            "secret",
            "private",
            "signature",
            "sensitive",
            "native",
            "opaque",
        ] {
            assert!(!serde_json::to_string(&updates)?.contains(private));
        }
        drop(acknowledgement);
        assert!(scenario.finish().await.is_err());
        Ok(())
    }

    #[tokio::test]
    async fn stalled_or_disconnected_progress_cannot_authorize_interleaved_calls() -> Result<()> {
        for disconnected in [false, true] {
            let (tx, rx) = mpsc::channel(1);
            let mut subscriber = (!disconnected).then_some(rx);
            let progress = Progress::new(
                agent_client_protocol::v2::schema::SessionId::new(protocol::new_native_session_id()),
                move |event| {
                    let _ = tx.try_send(event);
                },
            );
            let first = vec![
                Event::tool_call_name_delta("a", "read_file"),
                Event::tool_call_name_delta("b", "memory_for_file"),
                Event::tool_call_arguments_delta("a", r#"{"document_id":"#),
                Event::text("provisional secret"),
                Event::tool_call_arguments_delta("b", r#"{"document_id":"other"}"#),
                Event::tool_call_arguments_delta("a", format!("\"{FILE}\"}}")),
                Event::tool_call_end("b"),
                Event::tool_call_end("a"),
                end(FinishReason::ToolCalls),
            ];
            let mut scenario = Scenario::run(
                vec![first],
                1,
                2,
                Conversation::from_messages(history()),
                Some(progress),
            )?;
            scenario.audit("model.requested", 1).await?;
            let AgentEvent::Durable {
                kind,
                payload,
                acknowledgement,
            } = scenario.next().await?
            else {
                bail!("missing response audit");
            };
            assert_eq!(kind, "model.responded");
            assert_eq!(payload["calls"][0]["arguments"]["document_id"], FILE);
            assert_eq!(payload["calls"][1]["arguments"]["document_id"], "other");
            assert!(scenario.events.is_empty());
            scenario.running.abort();
            assert!(
                timeout(LIMIT, scenario.running)
                    .await?
                    .expect_err("cancelled")
                    .is_cancelled()
            );
            assert!(acknowledgement.send(Ok("late".into())).is_err());
            assert!(scenario.events.is_empty());
            if let Some(receiver) = &mut subscriber {
                let event = serde_json::to_value(receiver.try_recv()?)?;
                assert_eq!(event["messageId"], payload["message_id"]);
                assert!(!event.to_string().contains("secret"));
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn cancelling_audit_drops_waiters_before_the_dependent_effect() -> Result<()> {
        for completed in 0..=1 {
            let mut scenario = Scenario::start(vec![read("a"), answer()], 2, 1)?;
            if completed == 1 {
                scenario.audit("model.requested", 1).await?;
            }
            let AgentEvent::Durable {
                acknowledgement, ..
            } = scenario.next().await?
            else {
                bail!("missing audit")
            };
            scenario.running.abort();
            assert!(
                scenario
                    .running
                    .await
                    .expect_err("expected cancellation")
                    .is_cancelled()
            );
            assert!(acknowledgement.send(Ok("late".into())).is_err());
            assert!(scenario.events.is_empty());
            assert_eq!(scenario.model.request_count(), completed);
        }
        Ok(())
    }

    #[tokio::test]
    async fn completed_blocks_and_unknown_items_share_the_response_limit() -> Result<()> {
        let large = "x".repeat(protocol::MAX_BUFFER_BYTES);
        for payload in [
            vec![
                Event::unknown(json!({"raw":large})),
                Event::text("done"),
                end(FinishReason::Stop),
            ],
            vec![
                Event::text_start("item", Some(json!({"opaque":large}))),
                Event::text("done"),
                end(FinishReason::Stop),
            ],
        ] {
            let mut scenario = Scenario::start(vec![payload], 1, 0)?;
            scenario.audit("model.requested", 1).await?;
            assert_eq!(
                scenario.finish().await.expect_err("oversized").to_string(),
                "response_too_large"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn history_preserves_prefix_and_appends_each_round_once() -> Result<()> {
        for script in [
            vec![answer()],
            vec![read("a"), answer()],
            vec![read("a"), read("b"), answer()],
        ] {
            let turns = script.len();
            let mut scenario = Scenario::start(script, turns, 2)?;
            let model = scenario.model.clone();
            for turn in 1..turns {
                let event = scenario.model_step(turn).await?;
                let id = if turn == 1 { "a" } else { "b" };
                assert_eq!(
                    event["calls"],
                    json!([{"call_id":id,"name":"read_file","arguments":file_arguments()}])
                );
                let reply = scenario.invocation(id, turn).await?;
                assert!(reply.send(Ok(json!({"text":"file"}))).is_ok());
            }
            let last = scenario.model_step(turns).await?;
            assert_eq!(last["text"], "done");
            assert_eq!(scenario.finish().await?, "done");
            assert_eq!(model.request_count(), turns);
            let prefix = [
                Message::system("instructions\ncontext"),
                Message::user("previous"),
                Message::assistant("committed"),
                Message::user("question"),
            ];
            for (i, actual) in model.requests().iter().enumerate() {
                assert_eq!(actual.chat_history.len(), 4 + 2 * i);
                assert!(
                    actual
                        .chat_history
                        .iter()
                        .take(4)
                        .map(Arc::as_ref)
                        .eq(prefix.iter())
                );
                for (pair, id) in actual.chat_history[4..]
                    .as_chunks::<2>()
                    .0
                    .iter()
                    .zip(["a", "b"])
                {
                    assert!(matches!(pair[0].as_ref(), Message::Assistant(_)));
                    assert_eq!(
                        pair[1]
                            .results()
                            .next()
                            .context("missing reply")?
                            .call
                            .to_string(),
                        id
                    );
                }
                assert_eq!(actual.max_tokens, None);
                assert_eq!(actual.temperature, None);
                assert_eq!(actual.tools.len(), 1);
                assert_eq!(
                    actual.tools.first().map(|tool| tool.name.as_str()),
                    Some("read_file")
                );
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn provider_metadata_and_reused_ids_survive_separate_rounds() -> Result<()> {
        use rig::message::{AssistantContent, StopReason};
        let mut first = read("same");
        first.insert(
            0,
            Event::reasoning("fixture").with_reasoning_id("reasoning-item"),
        );
        let mut scenario = Scenario::start(vec![first, read("same"), answer()], 3, 2)?;
        for turn in 1..=2 {
            scenario.model_step(turn).await?;
            let reply = scenario.invocation("same", turn).await?;
            assert!(reply.send(Ok(json!({"round":turn}))).is_ok());
        }
        scenario.model_step(3).await?;
        let requests = scenario.model.requests();
        assert_eq!(scenario.finish().await?, "done");
        let last = &requests
            .last()
            .context("missing continuation")?
            .chat_history;
        assert_eq!(last.len(), 8);
        let Message::Assistant(turn) = last[4].as_ref() else {
            bail!("missing assistant turn")
        };
        assert_eq!(
            turn.origin.as_ref().context("lost origin")?.provider,
            "mock"
        );
        assert_eq!(turn.stop, Some(StopReason::ToolUse));
        let [
            AssistantContent::Reasoning(reasoning),
            AssistantContent::ToolCall(call),
        ] = turn.content.as_slice()
        else {
            bail!("provider order changed")
        };
        assert_eq!(
            reasoning
                .native
                .as_ref()
                .context("lost provider item")?
                .item,
            json!({"id":"reasoning-item"})
        );
        assert_eq!(call.id.to_string(), "same");
        for (round, index) in [(1, 5), (2, 7)] {
            let result = last[index].results().next().context("missing result")?;
            // Rig can rename a reused ID in wire history. The task saw the
            // original ID both times, and each result must follow its own call.
            let Message::Assistant(assistant) = last[index - 1].as_ref() else {
                bail!("missing call")
            };
            assert_eq!(
                result.call,
                assistant
                    .tool_calls()
                    .next()
                    .context("missing tool call")?
                    .id
            );
            assert_eq!(
                result.content,
                [ToolResultContent::text(json!({"round":round}).to_string())]
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn missing_or_orphan_results_fail_before_audit_without_repair() -> Result<()> {
        use rig::message::{AssistantContent, AssistantMessage, ToolName};
        let call = AssistantContent::tool_call("a", ToolName::new("read_file")?, file_arguments());
        let result = call
            .as_tool_call()
            .context("missing call")?
            .result(vec![ToolResultContent::text("orphan")]);
        for invalid in [
            Message::Assistant(AssistantMessage::new(vec![call])),
            Message::tool_results(vec![result]),
        ] {
            let prefix = Conversation::from_messages([Message::user("earlier"), invalid]);
            let scenario = Scenario::with_prefix(vec![answer()], 1, 0, prefix)?;
            let model = scenario.model.clone();
            let error = scenario
                .finish()
                .await
                .expect_err("invalid conversation accepted");
            assert_eq!(error.to_string(), "invalid_tool_pairing");
            assert_eq!(model.request_count(), 0);
        }
        Ok(())
    }

    #[tokio::test]
    async fn mixed_permissions_keep_call_order_when_denial_arrives_first() -> Result<()> {
        let malformed = json!({"document_id":"file","unexpected":true});
        let first = vec![
            Event::tool_call("a", "read_file", file_arguments()),
            Event::tool_call("b", "memory_for_file", malformed.clone()),
            Event::tool_call("c", "read_file", malformed.clone()),
            end(FinishReason::ToolCalls),
        ];
        let mut scenario = Scenario::start(vec![first, answer()], 2, 3)?;
        let audit = scenario.model_step(1).await?;
        assert_eq!(audit["calls"][2]["arguments"], malformed);
        let read = scenario.invocation("a", 1).await?;
        let AgentEvent::Invoke {
            call,
            input: crate::TaskToolInput::Forbidden,
            reply: memory,
            ..
        } = scenario.next().await?
        else {
            bail!("withheld input must be denied before decoding");
        };
        assert_eq!(call.call_id, "b");
        assert_eq!(call.arguments, malformed);
        let AgentEvent::Invoke {
            call,
            input: crate::TaskToolInput::Invalid,
            reply: invalid,
            ..
        } = scenario.next().await?
        else {
            bail!("invalid input must reach the owner");
        };
        assert_eq!(call.call_id, "c");
        assert_eq!(call.arguments, malformed);
        let rejected = json!({"error":"invalid_arguments","receipt_id":"third"});
        let denied = json!({"error":"permission_denied","receipt_id":"second"});
        let allowed = json!({"text":"file","receipt_id":"first"});
        assert!(invalid.send(Ok(rejected.clone())).is_ok());
        assert!(memory.send(Ok(denied.clone())).is_ok());
        assert_eq!(scenario.model.request_count(), 1);
        assert!(read.send(Ok(allowed.clone())).is_ok());
        scenario.model_step(2).await?;
        let requests = scenario.model.requests();
        let last = requests.last().context("no follow-up")?;
        assert_eq!(last.tools.len(), 1);
        assert_eq!(
            last.tools.first().map(|tool| tool.name.as_str()),
            Some("read_file")
        );
        let Some(Message::User { content }) = last.chat_history.last().map(Arc::as_ref) else {
            bail!("missing results");
        };
        assert_eq!(content.len(), 3);
        for (item, (id, output)) in
            content
                .iter()
                .zip([("a", allowed), ("b", denied), ("c", rejected)])
        {
            let result = item.as_tool_result().context("missing result")?;
            assert_eq!(result.call.to_string(), id);
            assert_eq!(
                result.content,
                [ToolResultContent::text(output.to_string())]
            );
        }
        assert_eq!(scenario.finish().await?, "done");
        Ok(())
    }

    #[tokio::test]
    async fn incomplete_unknown_or_over_budget_batches_cannot_advance() -> Result<()> {
        for (first, tools, error) in [
            (batch("b"), 1, "budget_exceeded"),
            (
                vec![
                    Event::tool_call("valid", "read_file", file_arguments()),
                    Event::tool_call("x", "unknown", json!({})),
                    end(FinishReason::ToolCalls),
                ],
                2,
                "invalid_tool_call",
            ),
            (
                vec![Event::text("  "), end(FinishReason::Stop)],
                2,
                "incomplete_response",
            ),
            (
                vec![Event::text("cut"), end(FinishReason::Length)],
                2,
                "incomplete_response",
            ),
            (
                vec![
                    Event::text("missing reason"),
                    Event::final_response_with_default_usage(),
                ],
                2,
                "incomplete_response",
            ),
        ] {
            let mut scenario = Scenario::start(vec![first, answer()], 2, tools)?;
            scenario.model_step(1).await?;
            let model = scenario.model.clone();
            assert_eq!(
                scenario.finish().await.expect_err("must fail").to_string(),
                error
            );
            assert_eq!(model.request_count(), 1);
        }
        Ok(())
    }

    #[tokio::test]
    async fn malformed_envelopes_fail_before_response_audit_or_dispatch() -> Result<()> {
        for (first, error) in [
            // Rig replaces the second occurrence of a duplicate with a local ID.
            (batch("a"), "invalid_tool_id"),
            (read(""), "invalid_tool_id"),
            (
                vec![
                    Event::tool_call_name_delta("a", "read_file"),
                    Event::tool_call_arguments_delta("a", r#"{"document_id":"#),
                    Event::tool_call_end("a"),
                    end(FinishReason::ToolCalls),
                ],
                "invalid_tool_call",
            ),
            (read(&"x".repeat(257)), "invalid_tool_id"),
            (
                vec![
                    Event::tool_call("x", "read_file", json!([1])),
                    end(FinishReason::ToolCalls),
                ],
                "invalid_tool_call",
            ),
            (
                vec![
                    Event::text("x".repeat(1024 * 1024)),
                    end(FinishReason::Stop),
                ],
                "response_too_large",
            ),
            (vec![Event::error("failure")], "final"),
            // Even a completed tool part is provisional without a provider terminator.
            (
                vec![Event::tool_call("a", "read_file", file_arguments())],
                "transport",
            ),
        ] {
            let mut scenario = Scenario::start(vec![first, answer()], 2, 2)?;
            scenario.audit("model.requested", 1).await?;
            assert_eq!(
                scenario.finish().await.expect_err("must fail").to_string(),
                error
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn model_budget_stops_before_another_dispatch() -> Result<()> {
        let mut scenario = Scenario::start(vec![read("a"), answer()], 1, 2)?;
        scenario.model_step(1).await?;
        let reply = scenario.invocation("a", 1).await?;
        assert!(reply.send(Ok(json!({}))).is_ok());
        let model = scenario.model.clone();
        assert_eq!(
            scenario.finish().await.expect_err("budget").to_string(),
            "budget_exceeded"
        );
        assert_eq!(model.request_count(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn missing_receipt_and_cancellation_discard_pending_work() -> Result<()> {
        let mut scenario = Scenario::start(vec![batch("b"), answer()], 2, 2)?;
        scenario.model_step(1).await?;
        let first = scenario.invocation("a", 1).await?;
        let second = scenario.invocation("b", 1).await?;
        // Losing a later receipt must fail even while the first is outstanding.
        drop(second);
        let model = scenario.model.clone();
        assert_eq!(
            scenario
                .finish()
                .await
                .expect_err("missing receipt")
                .to_string(),
            "receipt_rejected"
        );
        assert!(first.send(Ok(json!({}))).is_err());
        assert_eq!(model.request_count(), 1);

        let mut scenario = Scenario::start(vec![read("a"), answer()], 2, 1)?;
        scenario.model_step(1).await?;
        let pending = scenario.invocation("a", 1).await?;
        scenario.running.abort();
        assert!(
            scenario
                .running
                .await
                .expect_err("cancelled")
                .is_cancelled()
        );
        assert!(pending.send(Ok(json!({}))).is_err());
        assert_eq!(scenario.model.request_count(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn rejected_audit_stops_the_dependent_effect() -> Result<()> {
        for before_request in [true, false] {
            let mut scenario = Scenario::start(vec![read("a"), answer()], 2, 1)?;
            if !before_request {
                scenario.audit("model.requested", 1).await?;
            }
            let AgentEvent::Durable {
                acknowledgement, ..
            } = scenario.next().await?
            else {
                bail!("expected model event");
            };
            assert!(
                acknowledgement
                    .send(Err(anyhow::anyhow!("storage error")))
                    .is_ok()
            );
            let model = scenario.model.clone();
            assert!(scenario.finish().await.is_err());
            assert_eq!(model.request_count(), usize::from(!before_request));
        }
        Ok(())
    }
}
