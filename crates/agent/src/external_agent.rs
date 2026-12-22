//! External ACP agents choose their own model and own their conversation.
use std::path::PathBuf;
use std::process::Stdio;

use acp_thread::AcpThread;
use acp_tool::callback::{CallbackContext, ToolCallback};
use agent_client_protocol::schema::ProtocolVersion;
use agent_client_protocol::v2::schema::{
    self, CLIENT_METHOD_NAMES, ClientCapabilities, InitializeRequest, InitializeResponse, Meta,
    NewSessionRequest, NewSessionResponse, PromptResponse,
};
use anyhow::{Context, Result, bail, ensure};
use futures_util::StreamExt;
use protocol::{Actor, MAX_BUFFER_BYTES, MAX_FRAME_BYTES};
use serde::Serialize;
use serde_json::{Value, json};
use tokio::process::{Child, ChildStdin, ChildStdout};
use tokio::sync::mpsc;
use tokio_util::codec::{FramedRead, LinesCodec};

use crate::prompt::PromptPlan;
use crate::registry::StdioConfig;
use crate::runner::record;
use crate::thread_environment::ThreadEnvironment;
use crate::{AgentEvent, AgentInput, task};

pub(super) const MODEL_EVENT: &str = "_teammates/model_event";
const REQUEST_PERMISSION: &str = CLIENT_METHOD_NAMES.session_request_permission;

fn client_capabilities(actor: &Actor) -> ClientCapabilities {
    let mut meta = Meta::new();
    meta.insert("teammates/access".into(), actor.access_metadata());
    meta.insert("teammates/tools".into(), json!(true));
    meta.insert("teammates/model_event".into(), json!(true));
    let supports = |callback: ToolCallback| {
        callback
            .permission()
            .is_some_and(|permission| actor.grants.enabled(permission))
    };
    if supports(ToolCallback::Context) {
        meta.insert("teammates/context".into(), json!(true));
    }
    if supports(ToolCallback::ProposeEdit) {
        meta.insert("teammates/propose_edit".into(), json!(true));
    }
    if supports(ToolCallback::ReadFile) {
        meta.insert("teammates/read_text_file".into(), json!(true));
    }
    ClientCapabilities::new().meta(meta)
}

pub(super) struct ExternalAgent {
    _child: Child,
    writer: ChildStdin,
    reader: FramedRead<ChildStdout, LinesCodec>,
    callbacks: CommandTools,
    thread: Option<AcpThread>,
    events: mpsc::Sender<AgentEvent>,
}

impl ExternalAgent {
    pub(super) async fn open(
        root: PathBuf,
        config: &StdioConfig,
        input: &AgentInput,
        events: &mpsc::Sender<AgentEvent>,
    ) -> Result<Self> {
        let mut command = tokio::process::Command::new(&config.executable);
        for (key, _) in std::env::vars_os() {
            if let Some(name) = key.to_str()
                && name.starts_with("TEAMMATES_")
                && (name.ends_with("_TOKEN") || name.ends_with("_SOCKET"))
            {
                command.env_remove(key);
            }
        }
        let mut child = command
            .args(&config.args)
            .current_dir(&root)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .with_context(|| format!("could not start ACP agent {}", input.execution_label))?;
        let writer = child.stdin.take().context("agent stdin unavailable")?;
        let reader = child.stdout.take().context("agent stdout unavailable")?;

        let path = root.join(input.task.source.path.as_str());
        let capabilities = client_capabilities(&input.actor);
        let mut connection = ExternalAgent {
            _child: child,
            writer,
            callbacks: CommandTools::new(path, &input.task, &input.actor, events.clone())?,
            reader: FramedRead::new(reader, LinesCodec::new_with_max_length(MAX_FRAME_BYTES)),
            thread: None,
            events: events.clone(),
        };
        let init = tokio::time::timeout(std::time::Duration::from_secs(30), async {
            let init: InitializeResponse = connection
                .request(
                    1,
                    "initialize",
                    InitializeRequest::new(
                        ProtocolVersion::V2,
                        schema::Implementation::new("teammates", env!("CARGO_PKG_VERSION")),
                    )
                    .capabilities(capabilities),
                )
                .await?;
            ensure!(
                init.protocol_version == ProtocolVersion::V2 && init.capabilities.session.is_some(),
                "agent does not support ACP v2"
            );
            let new: NewSessionResponse = connection
                .request(2, "session/new", NewSessionRequest::new(root))
                .await?;
            Ok::<_, anyhow::Error>(new)
        });

        let new = init.await.context("ACP initialization timed out")??;
        connection.thread = Some(AcpThread::new(new.session_id, input.actor.clone()));
        Ok(connection)
    }

    pub(super) async fn cancel(&mut self) -> Result<()> {
        // Closing has already consumed the root session.
        let Some(session) = self.thread.as_ref().map(AcpThread::session_id) else {
            return Ok(());
        };
        let cancel =
            json!({"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":session}});
        // A stalled endpoint must not retain a worker after its generation is fenced.
        if let Ok(sent) = tokio::time::timeout(std::time::Duration::from_millis(250), async {
            acp::write_frame(&mut self.writer, &cancel).await?;
            self.reader.next().await.transpose()?;
            Ok::<_, anyhow::Error>(())
        })
        .await
        {
            sent?;
        }

        Ok(())
    }

    async fn request<T: serde::de::DeserializeOwned>(
        &mut self,
        id: u32,
        method: &str,
        params: impl Serialize,
    ) -> Result<T> {
        acp::write_frame(
            &mut self.writer,
            &json!({"jsonrpc":"2.0","id":id,"method":method,"params":params}),
        )
        .await?;
        let mut response = None;
        while let Some(line) = self.reader.next().await {
            let mut frame: Value = serde_json::from_str(&line?)?;
            ensure!(frame["jsonrpc"] == "2.0", "invalid ACP message");
            if let Some(name) = frame["method"].as_str() {
                let args = &frame["params"];
                let active = self.thread.as_ref().is_some_and(|thread| {
                    Some(thread.session_id().0.as_ref()) == args["sessionId"].as_str()
                });
                if let Some(key) = frame.get("id") {
                    ensure!(
                        key.is_string() || key.is_i64() || key.is_u64(),
                        "invalid ACP request id"
                    );
                    let reply = if !active {
                        Err(anyhow::anyhow!("inactive session"))
                    } else {
                        self.callback(name, args).await
                    };
                    let result = match reply {
                        Ok(value) => json!({"jsonrpc":"2.0","id":key,"result":value}),
                        Err(error) => {
                            json!({"jsonrpc":"2.0","id":key,"error":{"code":-32602,"message":error.to_string()}})
                        }
                    };
                    acp::write_frame(&mut self.writer, &result).await?;
                } else if name == "session/update"
                    && method == "session/prompt"
                    && let Some(thread) = self.thread.as_mut()
                {
                    // Ignore unrelated sessions before decoding their payloads.
                    if !active
                        && !args["sessionId"].as_str().is_some_and(|id| {
                            thread.has_child(&schema::SessionId::new(id.to_owned()))
                        })
                    {
                        continue;
                    }
                    let notification = serde_json::from_value(frame["params"].take())?;
                    if let Some(child) = thread.apply_update(notification)? {
                        let payload = json!({
                          "parent_session_id": child.parent_session_id,
                          "actor": child.actor,
                          "update": child.update
                        });
                        record(&self.events, "acp.subagent_update", payload).await?;
                    }
                }
            } else {
                ensure!(
                    frame["id"] == id && response.is_none(),
                    "unexpected ACP response id"
                );
                if let Some(error) = frame.get("error") {
                    if method == "session/close" && error["code"] == -32002 {
                        return Ok(serde_json::from_value(json!({}))?);
                    }
                    bail!(
                        "ACP {method} failed: {}",
                        error["message"].as_str().unwrap_or("agent error")
                    )
                }
                let result = frame["result"].take();
                if method == "session/prompt" {
                    // A disconnect after acceptance may leave no idle notification.
                    let accepted: PromptResponse = serde_json::from_value(result.clone())?;
                    let thread = self.thread.as_mut().context("missing session")?;
                    let payload =
                        json!({"session_id":thread.session_id(),"message_id":accepted.message_id});
                    thread
                        .accept_receipt(accepted, async {
                            record(&self.events, "acp.prompt_accepted", payload).await?;
                            Ok(())
                        })
                        .await?;
                }
                response = Some(serde_json::from_value(result)?);
            }
            // Acceptance and completion may arrive in either order. Ignore the initial ready state.
            if (method != "session/prompt" || self.thread.as_ref().is_some_and(AcpThread::complete))
                && let Some(response) = response.take()
            {
                return Ok(response);
            }
        }
        bail!("agent disconnected during {method}")
    }

    pub(super) async fn prompt(&mut self, plan: &PromptPlan, input: &AgentInput) -> Result<String> {
        let id = self
            .thread
            .as_ref()
            .context("missing session")?
            .session_id();
        let prompt = plan.prepare(id.clone(), input, &self.events).await?;
        let _: PromptResponse = self.request(3, "session/prompt", prompt).await?;
        let thread = self.thread.take().context("missing session")?;
        let close = self.request::<schema::CloseSessionResponse>(
            4,
            "session/close",
            schema::CloseSessionRequest::new(thread.session_id().clone()),
        );
        tokio::time::timeout(std::time::Duration::from_secs(5), close)
            .await
            .context("ACP close timed out")??;

        thread.finish()
    }

    async fn callback(&mut self, method: &str, params: &Value) -> Result<Value> {
        if method == REQUEST_PERMISSION {
            return Ok(json!(acp_tool::permission::cancelled()));
        }
        if method == MODEL_EVENT {
            let kind = match params["kind"].as_str() {
                Some("model.requested") => "model.requested",
                Some("model.failed") => "model.failed",
                Some("model.responded") => "model.responded",
                _ => bail!("invalid model event"),
            };
            ensure!(
                params["payload"].is_object()
                    && serde_json::to_vec(&params["payload"])?.len() <= MAX_BUFFER_BYTES,
                "invalid model payload"
            );
            record(&self.events, kind, params["payload"].clone()).await?;
            return Ok(Value::Null);
        }
        let callback = ToolCallback::from_method(method)?;
        if let Some(permission) = callback.permission() {
            ensure!(
                self.thread
                    .as_ref()
                    .context("inactive session")?
                    .actor()
                    .grants
                    .enabled(permission),
                "permission_denied: agent lacks permission for this tool"
            );
        }
        self.callbacks.callback(callback, params).await
    }
}

struct CommandTools {
    source: CallbackContext,
    environment: ThreadEnvironment,
    budget: crate::turn_budget::TurnBudget,
}

impl CommandTools {
    fn new(
        path: PathBuf,
        task: &crate::Task,
        actor: &Actor,
        events: mpsc::Sender<AgentEvent>,
    ) -> Result<Self> {
        Ok(Self {
            source: CallbackContext::new(path, task.source.pin.uuid),
            environment: task::TaskWorkspace::bind(task, actor, events)?,
            budget: crate::turn_budget::TurnBudget::new(task.turns, task.tools),
        })
    }

    async fn callback(&mut self, callback: ToolCallback, params: &Value) -> Result<Value> {
        let previous = self.budget.last_batch();
        let calls = callback.decode(params, &self.source, previous)?;
        let results = self
            .environment
            .tools
            .admit_acp(calls, previous + 1, &mut self.budget)?
            .execute()
            .await?;
        callback.encode(results, &mut self.source)
    }
}

#[cfg(test)]
mod tests {
    use futures_util::FutureExt;
    use protocol::{Grants, RandomId};

    use super::*;

    #[test]
    fn capabilities_match_effective_agent_access() -> Result<()> {
        for flags in 0..8 {
            let grants = Grants {
                allow_read_file: flags & 1 != 0,
                allow_read_context: flags & 2 != 0,
                allow_drafts: flags & 4 != 0,
                ..Grants::default()
            };
            let actor = &Actor::agent("owner", "fixture", None).with_grants(grants.clone());
            let capabilities = client_capabilities(actor);
            let meta = capabilities.meta.context("missing access metadata")?;
            assert!(ToolCallback::from_method(REQUEST_PERMISSION).is_err());
            assert_eq!(
                meta.contains_key("teammates/read_text_file"),
                grants.allow_read_file
            );
            assert_eq!(
                meta.contains_key("teammates/propose_edit"),
                grants.allow_read_file && grants.allow_drafts
            );
            assert_eq!(
                meta.get("teammates/context"),
                grants.allow_read_context.then_some(&Value::Bool(true))
            );
            assert_eq!(
                meta["teammates/access"],
                json!({
                    "role":"agent",
                    "grants":{
                        "allow_read_file":grants.allow_read_file,
                        "allow_read_context":grants.allow_read_context,
                        "allow_drafts":meta.contains_key("teammates/propose_edit"),
                    }
                })
            );
        }
        Ok(())
    }
    #[tokio::test]
    async fn rejected_command_batches_leave_the_full_budget_available() -> Result<()> {
        let (events, mut receiver) = mpsc::channel(2);
        let task = crate::Task {
            run_id: protocol::RunId::random(),
            source: crate::TaskSource::fixture(protocol::DocumentId::random(), "file.rs", b"test"),
            turns: 3,
            tools: 2,
            peers: Vec::new(),
            subagents: Vec::new(),
        };
        let actor = Actor::agent("owner", "review", None).with_grants(Grants {
            allow_read_file: true,
            ..Grants::default()
        });
        let mut callbacks = CommandTools::new("file.rs".into(), &task, &actor, events)?;
        for method in [ToolCallback::ReadFile, ToolCallback::ProposeEdit] {
            let params = json!({"path":"../other","content":"forged"});
            assert!(callbacks.callback(method, &params).await.is_err());
            assert_eq!(callbacks.budget.last_batch(), 0);
            assert!(receiver.is_empty());
        }
        let batch = |ids: &[&str]| {
            let calls = ids
        .iter()
        .map(|id| {
          json!({
              "call_id": id, "name": "read_file", "arguments": {"document_id": task.source.pin.uuid}
          })
        })
        .collect::<Vec<_>>();
            json!({"calls": calls})
        };
        let method = ToolCallback::Batch;
        for rejected in [
            json!({"calls":[{"name":"read_file","call_id":"missing-args"}]}),
            json!({"calls":[{"name":"read_file","call_id":"a","arguments":{},"extra":true}]}),
            batch(&["a", "a"]),
            batch(&["a", "b", "c"]),
        ] {
            assert!(
                callbacks
                    .callback(method, &rejected)
                    .now_or_never()
                    .context("rejected batch waited for receipts")?
                    .is_err()
            );
            assert!(receiver.is_empty());
        }

        {
            let accepted = batch(&["a", "b"]);
            let response = callbacks.callback(method, &accepted);
            tokio::pin!(response);
            assert!(futures_util::poll!(response.as_mut()).is_pending());
            for expected in ["a", "b"] {
                let AgentEvent::Invoke {
                    call, turn, reply, ..
                } = receiver.try_recv()?
                else {
                    anyhow::bail!("expected a tool call");
                };
                assert_eq!(turn, 1);
                assert_eq!(call.call_id, expected);
                ensure!(reply.send(Ok(json!({"id":call.call_id}))).is_ok());
            }
            assert_eq!(response.await?, json!([{"id":"a"},{"id":"b"}]));
        }
        assert_eq!(
            callbacks
                .callback(method, &batch(&["c"]))
                .now_or_never()
                .context("exhausted batch waited for receipts")?
                .expect_err("budget exhausted")
                .to_string(),
            "budget_exceeded"
        );
        assert!(receiver.is_empty());
        Ok(())
    }
}
