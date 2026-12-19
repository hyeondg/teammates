use crate::{Call, thread::RunningTurn};
use anyhow::{Context, Result, bail, ensure};
use futures_util::StreamExt;
use rig::{
  completion::{CompletionRequest, CompletionResponse, FinishReason, UsageTotals},
  message::{Message, ToolCall, ToolResultContent},
  operation::Completion,
  streaming::{Item, Part, StreamEvent, Streamed},
};
use serde_json::{Value, json};
use std::collections::HashMap;

/// The only publishable transcript change is one final text answer. No
/// failure variant can carry a partial response or a synthetic tool result.
#[derive(Debug)]
pub(super) struct TurnOutcome {
  pub usage: UsageTotals,
  pub disposition: Terminal,
}

#[derive(Debug)]
pub(super) enum Terminal {
  Completed(String),
  Failed(anyhow::Error),
}

impl TurnOutcome {
  pub fn failed(error: anyhow::Error) -> Self {
    Self {
      usage: UsageTotals::default(),
      disposition: Terminal::Failed(error),
    }
  }
}

enum ExecutionState {
  Preparing,
  Requesting(Box<CompletionRequest>),
  Streaming(Box<Streamed<Completion>>),
  Validating(Box<CompletionResponse>),
  Recording(Box<Envelope>),
  ExecutingTools(Vec<ToolCall>, Vec<Call>),
  ApplyingResults(Vec<ToolCall>, Vec<Value>),
}

/// A disposition describes the envelope only. Authorization, budget and
/// the response acknowledgement are still required to execute a batch.
#[derive(Clone, Copy, serde::Serialize)]
#[serde(rename_all = "snake_case")]
enum Disposition {
  FinalText,
  ToolCalls,
  Rejected,
}

struct Envelope {
  response: CompletionResponse,
  calls: Vec<Call>,
  audit: Value,
  disposition: Disposition,
}

pub(super) struct ModelExecutionLoop {
  turn: RunningTurn,
  round: usize,
  usage: UsageTotals,
}

impl ModelExecutionLoop {
  pub fn new(mut turn: RunningTurn, prompt: Message) -> Self {
    // Only admission appends the prompt. Rebuilding a request cannot add it again.
    turn.conversation.push(prompt);
    Self {
      turn,
      round: 1,
      usage: UsageTotals::default(),
    }
  }

  pub async fn drive(mut self) -> TurnOutcome {
    let disposition = match self.run().await {
      Ok(text) => Terminal::Completed(text),
      Err(error) => Terminal::Failed(error),
    };
    TurnOutcome {
      usage: self.usage,
      disposition,
    }
  }

  /// A transition takes ownership of its payload. There is no retry edge
  /// until the host can prove safe replay and charge a new physical attempt.
  async fn run(&mut self) -> Result<String> {
    use ExecutionState::*;
    let mut state = Preparing;
    loop {
      state = match state {
        Preparing => {
          let request = self.turn.build_completion_request()?;
          Requesting(Box::new(request))
        }
        Requesting(request) => {
          let attempt = self.turn.budget.reserve_attempt()?;
          self
            .turn
            .events
            .record(
              "model.requested",
              json!({"message_id":self.turn.message_id,"turn":self.round,"attempt":attempt}),
            )
            .await?;
          let stream = self.turn.model.stream(*request).context("provider_error")?;
          Streaming(Box::new(stream))
        }
        Streaming(stream) => {
          let response = consume_stream(*stream).await?;
          self.usage.record(&response.usage);
          Validating(Box::new(response))
        }
        Validating(response) => Recording(Box::new(Envelope::validate(
          *response,
          self.turn.message_id,
          self.round,
          self.turn.budget.attempts(),
        )?)),
        Recording(envelope) => {
          let Envelope {
            response,
            calls,
            audit,
            disposition,
          } = *envelope;
          self.turn.events.record("model.responded", audit).await?;
          let message = response.message().context("incomplete_response")?;
          match disposition {
            Disposition::FinalText => {
              self.turn.conversation.push(message);
              return Ok(response.text());
            }
            Disposition::ToolCalls => {
              self.turn.conversation.push(message);
              ExecutingTools(response.tool_calls().cloned().collect(), calls)
            }
            Disposition::Rejected => bail!("incomplete_response"),
          }
        }
        ExecutingTools(calls, batch) => {
          ensure!(
            batch
              .iter()
              .all(|call| self.turn.tools.recognizes(&call.name)),
            "invalid_tool_call"
          );
          let replies = self
            .turn
            .tools
            .invoke_batch(batch, self.round, &mut self.turn.budget)
            .await?;
          ApplyingResults(calls, replies)
        }
        ApplyingResults(calls, replies) => {
          ensure!(calls.len() == replies.len(), "invalid_tool_results");
          let results = calls
            .into_iter()
            .zip(replies)
            .map(|(call, reply)| call.result(vec![ToolResultContent::text(reply.to_string())]))
            .collect();
          self.turn.conversation.push(Message::tool_results(results));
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
  fn observe(&mut self, item: Item<StreamEvent>) -> Result<()> {
    let bytes = match item {
      Item::Unknown(payload) => serde_json::to_vec(payload.value())?.len(),
      Item::Event(StreamEvent::Start { part, .. }) => {
        ensure!(self.open.insert(part, 0).is_none(), "invalid_stream_part");
        1
      }
      Item::Event(
        StreamEvent::Text { part, text }
        | StreamEvent::Reasoning { part, text }
        | StreamEvent::Arguments { part, json: text },
      ) => {
        let count = self.open.get_mut(&part).context("invalid_stream_part")?;
        *count += text.len();
        text.len()
      }
      Item::Event(StreamEvent::End { part, content }) => {
        let counted = self.open.remove(&part).context("invalid_stream_part")?;
        serde_json::to_vec(&content)?.len().saturating_sub(counted)
      }
    };
    self.total = self
      .total
      .checked_add(bytes)
      .context("response_too_large")?;
    ensure!(
      self.total <= protocol::MAX_BUFFER_BYTES,
      "response_too_large"
    );
    Ok(())
  }
}

async fn consume_stream(mut stream: Streamed<Completion>) -> Result<CompletionResponse> {
  let mut bytes = ResponseBytes::default();
  while let Some(item) = stream.next().await {
    bytes.observe(item.context("provider_error")?)?;
  }
  // End closes a single part. Only finish establishes provider termination.
  let response = stream.finish().await.context("provider_error")?;
  ensure!(bytes.open.is_empty(), "incomplete_response");
  Ok(response)
}

fn provider_call(call: &ToolCall) -> Result<Call> {
  // A Rig-minted fallback ID cannot identify an invocation across replays.
  let id = call.id.provider().context("missing_call_id")?.as_str();
  let arguments = call.function.arguments_value();
  ensure!(
    call.function.invalid_arguments.is_none() && arguments.is_object(),
    "invalid_tool_call"
  );
  Ok(Call {
    call_id: id.to_owned(),
    name: call.function.name.as_str().to_owned(),
    arguments,
  })
}

impl Envelope {
  fn validate(
    response: CompletionResponse,
    message_id: protocol::MessageId,
    round: usize,
    attempt: usize,
  ) -> Result<Self> {
    ensure!(
      response.error.is_none()
        && response.aborted.is_none()
        && response.unfinished_calls().next().is_none(),
      "incomplete_response"
    );
    let calls = response
      .tool_calls()
      .map(provider_call)
      .collect::<Result<Vec<_>>>()?;
    ensure!(
      calls.is_empty() || Call::valid_batch(&calls),
      "invalid_tool_call"
    );
    let text = response.text();
    let disposition = match response.finish_reason() {
      Some(FinishReason::Stop) if calls.is_empty() && !text.trim().is_empty() => {
        Disposition::FinalText
      }
      Some(FinishReason::ToolCalls) if !calls.is_empty() => Disposition::ToolCalls,
      _ => Disposition::Rejected,
    };
    let audit = json!({
      "message_id": message_id,
      "turn": round,
      "attempt": attempt,
      "text": text,
      "calls": calls,
      "usage": response.usage,
      "finish_reason": response.finish_reason(),
      "disposition": disposition,
    });
    ensure!(
      serde_json::to_vec(&audit)?.len() <= protocol::MAX_BUFFER_BYTES,
      "response_too_large"
    );
    Ok(Self {
      response,
      calls,
      audit,
      disposition,
    })
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use crate::{AgentEvent, Task, turn_budget::TurnBudget};
  use protocol::{Actor, DocumentId, Grants, RandomId, RunId};
  use rig::conversation::Conversation;
  use rig::{
    Model,
    operation::Finish,
    test_utils::{MockRuntime, MockScript, MockStreamEvent as Event},
  };

  use std::{sync::Arc, time::Duration};
  use tokio::sync::{mpsc, oneshot};
  use tokio::task::JoinHandle;
  use tokio::time::timeout;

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

  fn file_arguments() -> Value {
    json!({"file_id": "file"})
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
      let model = Model::from_stream_turns(script);
      let task = Task {
        run_id: RunId::random(),
        file_id: DocumentId::random(),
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
      let tools = crate::task::tools(&task, &actor, sender.clone())?;
      let thread = RunningTurn {
        message_id: protocol::MessageId::random(),
        budget: TurnBudget::new(turns, task.tools),
        events: Arc::new(sender),
        model: model.clone().erase(),
        max_tokens: None,
        temperature: None,
        tools,
        conversation,
        preamble: "instructions\ncontext".into(),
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
      assert_eq!(payload["attempt"], turn);
      assert_eq!(
        self.model.request_count(),
        if expected == "model.requested" {
          turn - 1
        } else {
          turn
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
      let result = timeout(LIMIT, &mut self.running).await??;
      assert!(self.events.is_empty());
      match result.disposition {
        Terminal::Completed(text) => Ok(text),
        Terminal::Failed(error) => Err(error),
      }
    }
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
      Event::tool_call_arguments_delta("a", r#"{"file_id":"#),
      Event::tool_call_arguments_delta("b", r#"{"file_id":"file"}"#),
      Event::tool_call_arguments_delta("a", r#""file"}"#),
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
    assert_eq!(outcome.usage.calls, 2);
    assert_eq!(outcome.usage.tokens.total_tokens, Some(18));
    assert!(matches!(outcome.disposition,Terminal::Completed(text) if text=="done"));
    assert_eq!(scenario.model.request_count(), 2);
    assert!(scenario.events.is_empty());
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
    let mut scenario = Scenario::start(vec![batch("b"), answer()], 2, 2)?;
    scenario.model_step(1).await?;
    let read = scenario.invocation("a", 1).await?;
    let memory = scenario.invocation("b", 1).await?;
    let denied = json!({"error":"permission_denied"});
    let allowed = json!({"text":"file"});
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
    assert_eq!(content.len(), 2);
    for (item, (id, output)) in content.iter().zip([("a", allowed), ("b", denied)]) {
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
      (batch("a"), "missing_call_id"),
      (read(""), "missing_call_id"),
      (read(&"x".repeat(257)), "invalid_tool_call"),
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
      (vec![Event::error("failure")], "provider_error"),
      // Even a completed tool part is provisional without a provider terminator.
      (
        vec![Event::tool_call("a", "read_file", file_arguments())],
        "provider_error",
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
    assert!(first.send(Ok(json!({}))).is_ok());
    drop(second);
    let model = scenario.model.clone();
    assert!(scenario.finish().await.is_err());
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
