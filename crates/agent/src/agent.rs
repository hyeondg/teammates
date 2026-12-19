//! Native Rig sessions and snapshot-scoped automation over ACP v2.
mod acp_thread;
mod command;
mod delegated_workspace;
mod language_models;
mod model_config;
mod model_events;
mod model_execution_loop;
mod native_agent;
mod native_agent_connection;
mod prompt;
mod registry;
mod session;
mod stdio;
mod task;
mod thread;
mod thread_store;
mod tools;
mod transport;
mod turn_budget;

use acp_thread::AcpThread;
use native_agent_connection::NativeAgentConnection;
use prompt::PromptPlan;
use registry::Backend;
pub use stdio::serve_stdio;
pub use task::{Call, Task, TaskToolInput};
pub use thread_store::SESSION_SCHEMA;

use std::path::PathBuf;

use agent_client_protocol::v2::schema;
use anyhow::{Context, Result, bail, ensure};
use protocol::{Actor, MAX_FRAME_BYTES, Permission, SessionId, Snapshot, ToolPermissionMode};
pub use registry::{Profile, Registry};
use serde_json::{Value, json};
use tokio::sync::{mpsc, oneshot};

#[derive(Debug)]
pub struct AgentInput {
  pub task: Task,
  pub actor: Actor,
  pub snapshot: Snapshot,
  pub prompt: String,
  pub agent_id: String,
  /// Immutable annotation and symbol projections at one retained frontier.
  pub workspace_context: Value,
}

#[derive(Debug)]
pub struct AgentOutput {
  pub answer: String,

  /// The prompt and final reply appended to the session history.
  pub messages: Value,
}

#[derive(Debug)]
pub enum AgentEvent {
  Invoke {
    call: Call,
    input: TaskToolInput,
    turn: usize,
    reply: oneshot::Sender<Result<Value>>,
  },
  Confirm {
    permission: Permission,
    target: String,
    detail: String,
    reply: oneshot::Sender<bool>,
  },
  Durable {
    kind: String,
    payload: Value,
    acknowledgement: oneshot::Sender<Result<String>>,
  },
}

/// Wait for a durable receipt before returning tool output to the agent.
async fn record(events: &mpsc::Sender<AgentEvent>, kind: &str, payload: Value) -> Result<String> {
  let (acknowledgement, receiver) = oneshot::channel();
  events
    .send(AgentEvent::Durable {
      kind: kind.into(),
      payload,
      acknowledgement,
    })
    .await
    .context("agent event receiver closed")?;
  receiver
    .await
    .context("durable event acknowledgement lost")?
}

async fn authorize(
  actor: &Actor,
  events: &mpsc::Sender<AgentEvent>,
  permission: Permission,
  target: &str,
  detail: &str,
) -> Result<()> {
  match actor.decision(permission, target) {
    ToolPermissionMode::Allow => return Ok(()),
    ToolPermissionMode::Deny => bail!("permission_denied: tool blocked by policy"),
    ToolPermissionMode::Confirm => {}
  }
  let (reply, receive) = oneshot::channel();
  events
    .send(AgentEvent::Confirm {
      permission,
      target: target.to_owned(),
      detail: detail.to_owned(),
      reply,
    })
    .await
    .context("owner disconnected")?;
  ensure!(
    receive.await.unwrap_or(false),
    "permission_denied: tool was not approved"
  );
  Ok(())
}

const READ_FILE: &str = "_teammates/read_text_file";
const PROPOSE_EDIT: &str = "_teammates/propose_edit";
const CONTEXT: &str = "_teammates/context";
const MODEL_EVENT: &str = "_teammates/model_event";
const TASK_TOOLS: &str = "_teammates/tools";

fn callback_permission(method: &str) -> Option<Permission> {
  match method {
    READ_FILE => Some(Permission::ReadFile),
    PROPOSE_EDIT => Some(Permission::ProposeEdit),
    CONTEXT => Some(Permission::ReadContext),
    _ => None,
  }
}

fn supports(actor: &Actor, method: &str) -> bool {
  callback_permission(method).is_some_and(|permission| actor.grants.enabled(permission))
}

enum Execution {
  Native(SessionId, Box<NativeAgentConnection<PromptPlan, AcpThread>>),
  Stdio(Box<command::Connection>),
}

pub async fn run(
  root: PathBuf,
  profile: Profile,
  mut cancelled: oneshot::Receiver<()>,
  input: AgentInput,
  events: mpsc::Sender<AgentEvent>,
) -> Result<AgentOutput> {
  let actor = &input.actor;
  let mut expected = profile.grants();
  expected.scope_to_path(input.snapshot.path.as_str());
  ensure!(
    matches!(actor.kind, protocol::ActorKind::Agent { .. }) && actor.grants == expected,
    "permission_denied: actor does not match the configured agent"
  );
  if !input.workspace_context.is_null() && supports(actor, CONTEXT) {
    tokio::select! {
        _ = &mut cancelled => bail!("cancelled"),
        result = authorize(
            actor,
            &events,
            Permission::ReadContext,
            input.snapshot.path.as_str(),
            "Include pinned workspace context in the prompt",
        ) => result?,
    }
  }

  let plan = PromptPlan::task(&root, &input);
  let (session_id, mut session) = match profile.backend {
    Backend::Native(config) => {
      let mut connection = NativeAgentConnection::new(
        native_agent::NativeProfile::new(config)?,
        AcpThread::default(),
      );
      let id = connection.native.open(|_| Ok(()))?;
      (
        schema::SessionId::new(id.to_string()),
        Execution::Native(id, Box::new(connection)),
      )
    }
    Backend::Stdio(config) => {
      let (id, connection) = tokio::select! {
          _ = &mut cancelled => bail!("cancelled"),
          result = command::Connection::open(root, &config, &input, &events) => result?,
      };
      (id, Execution::Stdio(Box::new(connection)))
    }
  };
  let prompt = plan.request(session_id, &input.task, actor)?;
  let prepared = json!({"agent_id":input.agent_id,"request":prompt});
  ensure!(
    serde_json::to_vec(&prepared)?.len() <= MAX_FRAME_BYTES,
    "ACP request exceeds frame limit"
  );
  let exchange = async {
    record(&events, "acp.request_prepared", prepared).await?;
    let result = match &mut session {
      Execution::Stdio(connection) => connection.prompt(prompt).await,
      Execution::Native(id, connection) => {
        let tools = task::tools(&input.task, actor, events.clone())?;
        connection.submit(*id, plan, tools, &events).await
      }
    };
    record(
      &events,
      "acp.request_outcome",
      json!({"success":result.is_ok()}),
    )
    .await?;
    let answer = result?;
    let messages = json!([
        {"role": "user", "content": input.prompt},
        {"role": "assistant", "agent_id": input.agent_id, "content": answer}
    ]);
    Ok(AgentOutput { answer, messages })
  };
  // Include preparation and outcome acknowledgements in the cancellation
  // boundary. A stalled owner must not consume the external shutdown grace.
  tokio::select! {
    biased;
    _ = &mut cancelled => {
      if let Execution::Stdio(connection) = &mut session {
        connection.cancel().await?;
      }
      bail!("cancelled");
    }
    outcome = exchange => outcome,
  }
}

#[cfg(test)]
mod tests {
  use super::*;

  #[tokio::test]
  async fn cancellation_drops_each_task_acknowledgement_wait() -> Result<()> {
    use protocol::RandomId;
    use std::time::Duration;
    let registry: Registry = serde_json::from_value(json!({"agents":{"review":{"backend":{
      "kind":"native","model":{"provider":"ollama/openai","model":"fixture"},"instructions":"Review."
    }}}}))?;
    let sequence = [
      "acp.request_prepared",
      "acp.prompt_accepted",
      "model.requested",
      "acp.request_outcome",
    ];
    for stop_at in sequence {
      let (id, profile) = registry.resolve("review")?;
      let file_id = protocol::DocumentId::random();
      let input = AgentInput {
        actor: profile.actor("owner", &id),
        agent_id: id,
        task: Task {
          run_id: protocol::RunId::random(),
          file_id,
          turns: 1,
          tools: 1,
          peers: vec![],
          subagents: vec![],
        },
        snapshot: Snapshot::from_blob(
          protocol::SnapshotId::random(),
          SessionId::random(),
          "test.rs".to_owned().try_into()?,
          "test".into(),
          file_id,
          protocol::ThreadId::random(),
          protocol::Frontiers::default(),
        )?,
        prompt: "Review".into(),
        workspace_context: Value::Null,
      };
      let (events, mut receiver) = mpsc::channel(1);
      let (cancel, cancelled) = oneshot::channel();
      let worker = tokio::spawn(run("/repo".into(), profile, cancelled, input, events));
      let mut session = Value::Null;
      for expected in sequence {
        let Some(AgentEvent::Durable {
          kind,
          payload,
          acknowledgement,
        }) = tokio::time::timeout(Duration::from_secs(5), receiver.recv()).await?
        else {
          bail!("expected {expected}");
        };
        assert_eq!(kind, expected);
        if kind == "acp.request_prepared" {
          session = payload["request"]["sessionId"].clone();
          assert!(session.is_string());
        }
        if kind == "acp.prompt_accepted" {
          assert_eq!(session, payload["session_id"]);
          protocol::MessageId::parse(
            payload["message_id"].as_str().context("missing receipt")?,
            "message_id",
          )?;
        }
        if kind == stop_at {
          assert!(cancel.send(()).is_ok());
          let failure = tokio::time::timeout(Duration::from_secs(1), worker)
            .await??
            .expect_err("cancelled worker succeeded");
          assert_eq!(failure.to_string(), "cancelled");
          assert!(acknowledgement.send(Ok("late".into())).is_err());
          assert!(receiver.recv().await.is_none());
          break;
        }
        // Reject the model audit before network I/O to exercise the final
        // outcome wait with a deterministic provider-independent failure.
        let result = if kind == "model.requested" {
          Err(anyhow::anyhow!("audit denied"))
        } else {
          Ok("committed".into())
        };
        assert!(acknowledgement.send(result).is_ok());
      }
    }
    Ok(())
  }

  #[tokio::test]
  async fn durable_acknowledgement_preserves_the_error_source() -> Result<()> {
    let (events, mut receiver) = mpsc::channel(1);
    let worker = tokio::spawn(async move { record(&events, "tool.result", json!({})).await });
    let Some(AgentEvent::Durable {
      acknowledgement, ..
    }) = receiver.recv().await
    else {
      bail!("expected a durable event");
    };
    let cause = std::io::Error::from(std::io::ErrorKind::PermissionDenied);
    let error = anyhow::Error::new(cause).context("cannot persist receipt");
    ensure!(
      acknowledgement.send(Err(error)).is_ok(),
      "worker disconnected"
    );

    let error = worker.await?.err().context("expected a storage error")?;
    assert_eq!(error.to_string(), "cannot persist receipt");
    let source = error
      .downcast_ref::<std::io::Error>()
      .context("lost I/O source")?;
    assert_eq!(source.kind(), std::io::ErrorKind::PermissionDenied);
    Ok(())
  }
}
