use std::time::Duration;

use anyhow::{bail, ensure};
use protocol::{Actor, DocumentId, Grants, MessageId, RandomId, RunId};
use rig::conversation::Conversation;
use rig::message::Message;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio::time::{Instant, timeout};

use super::*;
use crate::compaction::Scope;
use crate::execution::ExecutionPolicy;
use crate::model_execution_loop::{ModelExecutionLoop, Terminal};
use crate::task::TaskWorkspace;
use crate::thread::RunningTurn;
use crate::turn_budget::TurnBudget;
use crate::{AgentEvent, Task};

async fn respond(listener: &TcpListener, item: Value) -> Result<Value> {
    let (stream, address) = listener.accept().await?;
    ensure!(address.ip().is_loopback());
    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    reader.read_line(&mut line).await?;
    assert_eq!(line.trim(), "POST /v1/responses HTTP/1.1");
    let mut length = None;
    let mut credentials = Vec::new();
    loop {
        line.clear();
        ensure!(reader.read_line(&mut line).await? > 0, "truncated headers");
        if line.trim().is_empty() {
            break;
        }
        let (key, value) = line.split_once(':').context("invalid header")?;
        match key.to_ascii_lowercase().as_str() {
            "authorization" | "x-api-key" | "x-goog-api-key" => {
                credentials.push(value.trim().to_owned())
            }
            "content-length" => length = Some(value.trim().parse::<usize>()?),
            _ => (),
        }
    }
    assert_eq!(credentials, ["Bearer fixture-secret"]);
    let mut body = vec![0; length.context("missing content length")?];
    reader.read_exact(&mut body).await?;
    let request: Value = serde_json::from_slice(&body)?;
    assert_eq!(request["stream"], true);
    assert_eq!(request["model"], "fixture");
    assert_eq!(request["max_output_tokens"], 512);
    assert!(!request.to_string().contains("fixture-secret"));
    let done = json!({"type":"response.output_item.done","output_index":0,"sequence_number":1,"item":item});
    let completed = json!({"type":"response.completed","sequence_number":2,
      "response":{"id":"resp_test","object":"response","created_at":0,"status":"completed",
      "model":"fixture","output":[item],"tools":[]}});
    let events = format!("data: {done}\n\ndata: {completed}\n\n");
    let response = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: \
         close\r\n\r\n{events}",
        events.len()
    );
    reader.get_mut().write_all(response.as_bytes()).await?;
    Ok(request)
}

#[tokio::test]
async fn responses_pairs_the_owner_result_with_the_call_id_across_streams() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    // Select the official route before substituting the test origin. Profile
    // overrides intentionally select Chat and must never inherit a real key.
    let config: ModelConfig =
        serde_json::from_value(json!({"provider":"openai","model":"fixture"}))?;
    let descriptor = config.bind("review")?;
    let model = descriptor
        .preset
        .with_base_url(format!("http://{}/v1", listener.local_addr()?))
        .with_credential("fixture-secret")
        .completion_model(
            "fixture",
            DynHttpClient::new(Transport::new()?),
            descriptor.facts,
        );
    let task = Task {
        run_id: RunId::random(),
        source: crate::TaskSource::fixture(DocumentId::random(), "file.rs", b"test"),
        turns: 2,
        tools: 1,
        peers: vec![],
        subagents: vec![],
    };
    let actor = Actor::agent("owner", "review", None).with_grants(Grants {
        allow_read_file: true,
        ..Default::default()
    });
    let (sender, mut events) = mpsc::channel(1);
    let deadline = Duration::from_secs(10);
    let turn = RunningTurn {
        model,
        scope: Scope {
            revision: "test".into(),
            model: descriptor.id,
        },
        instructions: "Review.".into(),
        message_id: MessageId::random(),
        checkpoint: None,
        policy: ExecutionPolicy::new(Instant::now() + deadline),
        environment: TaskWorkspace::bind(&task, &actor, sender)?,
        budget: TurnBudget::new(task.turns, task.tools),
        max_tokens: Some(512),
        temperature: None,
        conversation: Conversation::new(),
        preamble_suffix: String::new(),
    };
    let driver = ModelExecutionLoop::new(turn, Message::user("read"));
    let provider = async {
        let arguments = json!({"document_id":task.source.pin.uuid});
        let first = respond(
            &listener,
            json!({"id":"fc_item","call_id":"call_read","type":"function_call",
      "status":"completed","name":"read_file","arguments":arguments.to_string()}),
        )
        .await?;
        assert!(
            first["tools"]
                .as_array()
                .context("tools")?
                .iter()
                .any(|tool| tool["name"] == "read_file")
        );
        let next = respond(
            &listener,
            json!({"id":"msg_final","type":"message","status":"completed","role":"assistant",
      "content":[{"type":"output_text","text":"reviewed","annotations":[],"logprobs":[]}]}),
        )
        .await?;
        let paired: Vec<_> = next["input"]
            .as_array()
            .context("input")?
            .iter()
            .filter(|item| item.get("call_id").is_some())
            .collect();
        let [call, output] = paired.as_slice() else {
            bail!("expected exactly one tool exchange")
        };
        assert_eq!(call["type"], "function_call");
        assert_eq!(call["call_id"], "call_read");
        assert_eq!(output["type"], "function_call_output");
        assert_eq!(output["call_id"], "call_read");
        assert!(output["output"].to_string().contains("pinned text"));
        Ok::<_, anyhow::Error>(())
    };
    let owner = async {
        let mut observed = Vec::new();
        while let Some(event) = events.recv().await {
            match event {
                AgentEvent::Durable {
                    kind,
                    payload,
                    acknowledgement,
                } => {
                    assert!(!payload.to_string().contains("fixture-secret"));
                    observed.push(kind);
                    ensure!(acknowledgement.send(Ok("recorded".into())).is_ok());
                }
                AgentEvent::Invoke {
                    call, turn, reply, ..
                } => {
                    assert_eq!(turn, 1);
                    assert_eq!(call.name, "read_file");
                    assert_eq!(call.arguments, json!({"document_id":task.source.pin.uuid}));
                    observed.push("read_file".into());
                    ensure!(reply.send(Ok(json!({"text":"pinned text"}))).is_ok());
                }
                AgentEvent::Confirm { .. } => bail!("unexpected confirmation"),
            }
        }
        assert_eq!(
            observed,
            [
                "model.requested",
                "model.responded",
                "read_file",
                "model.requested",
                "model.responded"
            ]
        );
        Ok::<_, anyhow::Error>(())
    };
    let execute = async {
        match driver.drive().await.disposition {
            Terminal::Completed(answer) => {
                assert_eq!(answer, "reviewed");
                Ok(())
            }
            Terminal::Failed(error) => Err(anyhow::Error::from(error)),
        }
    };
    timeout(deadline, async {
        tokio::try_join!(execute, provider, owner)
    })
    .await??;
    Ok(())
}
