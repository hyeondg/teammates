//! One authorized task, one backend, one public history projection.
//! The owner commits the terminal outcome even if this future disappears.
use std::path::PathBuf;

use anyhow::{Context, Result, bail};
use serde_json::{Value, json};
use tokio::sync::{mpsc, oneshot};

use crate::external_agent::ExternalAgent;
use crate::model_execution_loop::Terminal;
use crate::native_agent::NativeProfile;
use crate::native_agent_connection::NativeAgentConnection;
use crate::prompt::PromptPlan;
use crate::registry::Backend;
use crate::task::TaskWorkspace;
use crate::thread_environment::ThreadEnvironment;
use crate::{AgentEvent, AgentInput, AgentOutput, Profile};

/// Wait for a durable receipt before returning tool output to the agent.
pub(super) async fn record(
    events: &mpsc::Sender<AgentEvent>,
    kind: &str,
    payload: Value,
) -> Result<String> {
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

pub async fn run(
    root: PathBuf,
    profile: Profile,
    mut cancelled: oneshot::Receiver<()>,
    mut input: AgentInput,
    deadline: tokio::time::Instant,
    events: mpsc::Sender<AgentEvent>,
) -> Result<AgentOutput> {
    tokio::select! {
      biased;
      _ = &mut cancelled => bail!("cancelled"),
      result = ThreadEnvironment::authorize_task(&profile, &mut input, &events) => result?,
    }
    let plan = PromptPlan::task(&root, &input, deadline);
    let revision = profile.revision()?;
    let answer = match profile.backend {
        Backend::Native(config) => {
            let profile = NativeProfile::new(config, revision)?;
            let mut connection = NativeAgentConnection::new(profile, ());
            let id = connection.native.open(|_| Ok(()))?;
            let exchange = async {
                plan.prepare(id.clone(), &input, &events).await?;
                let environment = TaskWorkspace::bind(&input.task, &input.actor, events.clone())?;
                connection.submit(id, plan, environment, &events).await
            };
            let outcome = tokio::select! {
              biased;
              _ = &mut cancelled => bail!("cancelled"),
              outcome = exchange => outcome?,
            };
            match outcome.disposition {
                Terminal::Completed(text) => text,
                Terminal::Failed(error) => return Err(error.into()),
            }
        }
        Backend::Stdio(config) => {
            let mut peer = tokio::select! {
              biased;
              _ = &mut cancelled => bail!("cancelled"),
              peer = ExternalAgent::open(root, &config, &input, &events) => peer?,
            };
            tokio::select! {
              biased;
              _ = &mut cancelled => {
                peer.cancel().await?;
                bail!("cancelled")
              },
              answer = peer.prompt(&plan, &input) => answer?,
            }
        }
    };
    Ok(project(input.prompt, input.execution_label, answer))
}

fn project(
    prompt: String,
    execution_label: protocol::ExecutionLabel,
    answer: String,
) -> AgentOutput {
    let messages = json!([
      {"role":"user","content":prompt},
      {"role":"assistant","execution_label":execution_label,"content":answer}
    ]);
    AgentOutput { answer, messages }
}

#[cfg(test)]
mod tests {
    use anyhow::ensure;
    use serde_json::Value;

    use super::*;
    use crate::{Registry, Task};

    #[test]
    fn both_backends_project_only_the_public_exchange() -> Result<()> {
        let output = project(
            "review".into(),
            "reviewer".to_owned().try_into()?,
            "result".into(),
        );
        assert_eq!(output.answer, "result");
        assert_eq!(
            output.messages,
            json!([
              {"role":"user","content":"review"},
              {"role":"assistant","execution_label":"reviewer","content":"result"}
            ])
        );
        Ok(())
    }

    #[tokio::test]
    async fn cancellation_drops_each_task_acknowledgement_wait() -> Result<()> {
        use std::time::Duration;

        use protocol::RandomId;
        let registry: Registry = serde_json::from_value(json!({"agents":{"review":{"backend":{
          "kind":"native","model":{"provider":"ollama/openai","model":"fixture"},"instructions":"Review."
        }}}}))?;
        let sequence = [
            "acp.request_prepared",
            "acp.prompt_accepted",
            "model.requested",
        ];
        for stop_at in sequence {
            let (id, profile) = registry.resolve("review")?;
            let document_id = protocol::DocumentId::random();
            let input = AgentInput {
                actor: profile.actor("owner", &id),
                execution_label: id.try_into()?,
                task: Task {
                    run_id: protocol::RunId::random(),
                    source: crate::TaskSource::fixture(document_id, "test.rs", b"test"),
                    turns: 1,
                    tools: 1,
                    peers: vec![],
                    subagents: vec![],
                },
                prompt: "Review".into(),
                workspace_context: Value::Null,
            };
            let (events, mut receiver) = mpsc::channel(1);
            let (cancel, cancelled) = oneshot::channel();
            let worker = tokio::spawn(run(
                "/repo".into(),
                profile,
                cancelled,
                input,
                tokio::time::Instant::now() + Duration::from_secs(180),
                events,
            ));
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
                assert!(acknowledgement.send(Ok("committed".into())).is_ok());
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
