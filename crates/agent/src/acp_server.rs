//! ACP v2 transport and protocol operations for the standalone host.
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;

use agent_client_protocol::v2::schema::SessionId;
use agent_client_protocol::{self as sdk, Agent, Client, UntypedMessage};
use anyhow::{Context, Result};
use protocol::Grants;
use rusqlite::Connection;
use sdk::schema::ProtocolVersion;
use sdk::v2::schema::{
    self, InitializeRequest, InitializeResponse, NewSessionRequest, NewSessionResponse,
    PromptRequest, SessionUpdate, StateUpdate, StopReason,
};
use sdk::v2::{ConnectionTo, Dispatch, Responder};
use serde_json::{Value, json};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::mpsc;

use crate::Registry;
use crate::delegated_workspace::DelegatedWorkspace;
use crate::language_models::{LanguageModel, ThreadModel};
use crate::model_execution_loop::Terminal;
use crate::native_agent::NativeProfile;
use crate::native_agent_connection::{Completion, NativeAgentConnection};
use crate::registry::Backend;
use crate::session::acp::Submission;
use crate::thread_store::ThreadStore;

pub async fn serve(id: &str, path: &Path) -> Result<()> {
    let (name, profile) = Registry::load()?.resolve(id)?;
    let revision = profile.revision()?;
    let scope = format!("{name}/{revision}");
    let grants = profile.grants();
    let Backend::Native(config) = profile.backend else {
        anyhow::bail!("teammates-rig requires a native backend");
    };
    let lock = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .open(path)?;
    fs2::FileExt::try_lock_exclusive(&lock).context("Rig session database in use")?;
    let database = Connection::open(path)?;
    serve_connection(
        tokio::io::stdin(),
        tokio::io::stdout(),
        NativeProfile::new(config, revision)?,
        grants,
        database,
        scope,
    )
    .await
}

pub(super) enum Input {
    Request(UntypedMessage, Box<Responder>),
    Cancel(SessionId),
    Withdraw(schema::RequestId),
}

pub(super) struct Standalone {
    pub store: ThreadStore,
    pub grants: Grants,
    pub client: ConnectionTo<Client>,
    pub capabilities: Option<Value>,
}

async fn serve_connection(
    reader: impl AsyncRead + Send + 'static,
    writer: impl AsyncWrite + Send + Unpin + 'static,
    native: NativeProfile,
    grants: Grants,
    database: Connection,
    scope: String,
) -> Result<()> {
    let store = ThreadStore::new(database, scope)?;
    let (sender, inbox) = mpsc::channel(64);
    let (output, input) = acp::transport(reader, writer);
    let agent = Agent.v2().name("teammates-rig").on_receive_dispatch(
        async move |message: Dispatch, _| {
            let input = match message {
                Dispatch::Request(request, responder) => {
                    Input::Request(request, Box::new(responder))
                }
                Dispatch::Notification(notification) if notification.method == "session/cancel" => {
                    let Ok(request) = serde_json::from_value::<schema::CancelSessionNotification>(
                        notification.params,
                    ) else {
                        return Ok(());
                    };
                    if protocol::validate_uuid(request.session_id.0.as_ref(), "sessionId").is_err()
                    {
                        return Ok(());
                    }
                    Input::Cancel(request.session_id)
                }
                Dispatch::Notification(notification)
                    if notification.method == "$/cancel_request" =>
                {
                    let Ok(request) = serde_json::from_value::<schema::CancelRequestNotification>(
                        notification.params,
                    ) else {
                        return Ok(());
                    };
                    Input::Withdraw(request.request_id)
                }
                Dispatch::Notification(_) => return Ok(()),
                Dispatch::Response(result, router) => return router.route_with_result(result),
            };
            sender
                .send(input)
                .await
                .map_err(|_| sdk::Error::internal_error())
        },
        sdk::on_receive_dispatch!(),
    );
    let outcome = agent
        .connect_with(sdk::Lines::new(output, input), async move |client| {
            let host = Standalone {
                store,
                grants,
                client,
                capabilities: None,
            };
            Ok(NativeAgentConnection::new(native, host).drive(inbox).await)
        })
        .await;
    match outcome {
        Ok(result) => result,
        Err(error) if sdk::is_incoming_transport_closed(&error) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

fn invalid() -> sdk::Error {
    sdk::Error::new(-32602, "Invalid or unsupported session parameters")
}

// Only the profile's one authorized UUID is selectable. A saved stale UUID
// remains visible for replay, but cannot be submitted as a replacement.
fn model_options(
    selection: &ThreadModel,
    allowed: &LanguageModel,
) -> Vec<schema::SessionConfigOption> {
    let mut options = vec![schema::SessionConfigSelectOption::new(
        allowed.id.to_string(),
        format!("{} ({})", allowed.name, allowed.provider_name),
    )];
    let current = match selection {
        ThreadModel::Ready(model) => model.id.to_string(),
        ThreadModel::Unresolved(id) => {
            options.push(schema::SessionConfigSelectOption::new(
                id.to_string(),
                "Unavailable model",
            ));
            id.to_string()
        }
        ThreadModel::Unset => {
            options.push(schema::SessionConfigSelectOption::new(
                "unset",
                "Select a model",
            ));
            "unset".to_owned()
        }
    };
    vec![
        schema::SessionConfigOption::select("model", "Model", current, options)
            .category(schema::SessionConfigOptionCategory::Model),
    ]
}

fn permits_model(
    id: &schema::SessionConfigId,
    value: &schema::SessionConfigOptionValue,
    allowed: &LanguageModel,
) -> bool {
    id.0.as_ref() == "model"
        && matches!(value,schema::SessionConfigOptionValue::Id{value,..} if value.0.as_ref()==allowed.id.to_string())
}

impl NativeAgentConnection<Submission, Standalone> {
    pub fn update(&self, id: &SessionId, update: SessionUpdate) -> Result<()> {
        self.host
            .client
            .send_notification(schema::UpdateSessionNotification::new(id.clone(), update))?;
        Ok(())
    }

    pub fn state(&self, id: &SessionId, reason: Option<StopReason>) -> Result<()> {
        let state = if self.native.running(id) {
            StateUpdate::Running(schema::RunningStateUpdate::new())
        } else {
            StateUpdate::Idle(schema::IdleStateUpdate::new().stop_reason(reason))
        };
        self.update(id, SessionUpdate::StateUpdate(state))
    }

    pub fn request(&mut self, message: UntypedMessage, responder: Responder) -> Result<()> {
        if message.method != "initialize" && self.host.capabilities.is_none() {
            return Ok(responder.respond_with_error(sdk::Error::invalid_request())?);
        }
        let params = message.params;
        match message.method.as_str() {
            "initialize" => return self.initialize(params, responder),
            "session/new" => return self.open_session(params, responder),
            "session/list" => return self.list(params, responder),
            "session/resume" => return self.resume(params, responder),
            "session/set_config_option" => return self.select_model(params, responder),
            "session/close" => return self.close(params, responder),
            "session/prompt" => return self.prompt(params, responder),
            _ => responder.respond_with_error(sdk::Error::new(-32601, "Unsupported method"))?,
        }
        Ok(())
    }

    fn initialize(&mut self, params: Value, responder: Responder) -> Result<()> {
        let Ok(init) = serde_json::from_value::<InitializeRequest>(params) else {
            return Ok(responder.respond_with_error(invalid())?);
        };
        if init.protocol_version != ProtocolVersion::V2 || self.host.capabilities.is_some() {
            return Ok(responder.respond_with_error(invalid())?);
        }
        self.host.capabilities = Some(serde_json::to_value(init.capabilities)?);
        let response = InitializeResponse::new(
            ProtocolVersion::V2,
            schema::Implementation::new("teammates-rig", env!("CARGO_PKG_VERSION")),
        )
        .capabilities(schema::AgentCapabilities::new().session(schema::SessionCapabilities::new()));
        responder.respond(serde_json::to_value(response)?)?;
        Ok(())
    }

    fn open_session(&mut self, params: Value, responder: Responder) -> Result<()> {
        let Ok(request) = serde_json::from_value::<NewSessionRequest>(params) else {
            return Ok(responder.respond_with_error(invalid())?);
        };
        if !request.cwd.0.is_absolute()
            || request.cwd.0.as_os_str().len() > 4096
            || !request.mcp_servers.is_empty()
            || !request.additional_directories.is_empty()
            || request.system_prompt.is_some()
        {
            return Ok(responder.respond_with_error(invalid())?);
        }
        let allowed = self.native.profile.model.clone();
        let id = self
            .native
            .open(|id| self.host.store.create(id, &request.cwd.0, Some(allowed.id)))?;
        let options = model_options(&ThreadModel::Ready(allowed.clone()), &allowed);
        responder.respond(serde_json::to_value(
            NewSessionResponse::new(id.clone()).config_options(options),
        )?)?;
        self.state(&id, None)?;
        Ok(())
    }

    fn list(&mut self, params: Value, responder: Responder) -> Result<()> {
        let Ok(request) = serde_json::from_value::<schema::ListSessionsRequest>(params) else {
            return Ok(responder.respond_with_error(invalid())?);
        };
        if request.cwd.as_ref().is_some_and(|cwd| !cwd.0.is_absolute()) {
            return Ok(responder.respond_with_error(invalid())?);
        }
        let Some(response) = self.host.store.list(request)? else {
            return Ok(responder.respond_with_error(invalid())?);
        };
        responder.respond(serde_json::to_value(response)?)?;
        Ok(())
    }

    fn resume(&mut self, params: Value, responder: Responder) -> Result<()> {
        let Ok(request) = serde_json::from_value::<schema::ResumeSessionRequest>(params) else {
            return Ok(responder.respond_with_error(invalid())?);
        };
        if !matches!(
            request.replay_from,
            None | Some(schema::ReplayFrom::Start(_))
        ) || !request.mcp_servers.is_empty()
            || !request.additional_directories.is_empty()
            || request.system_prompt.is_some()
        {
            return Ok(responder.respond_with_error(invalid())?);
        }
        if protocol::validate_uuid(request.session_id.0.as_ref(), "sessionId").is_err() {
            return Ok(responder.respond_with_error(
                schema::Error::session_not_found(request.session_id).into(),
            )?);
        }
        let id = request.session_id;
        let Some(saved) = self.host.store.selection(&id, &request.cwd.0)? else {
            return Ok(responder.respond_with_error(schema::Error::session_not_found(id).into())?);
        };
        let allowed = self.native.profile.model.clone();
        let session = self
            .native
            .attach(&id, ThreadModel::resolve(saved.0, &allowed));
        let options = model_options(&session.model, &allowed);
        if request.replay_from.is_some() {
            for update in self.host.store.messages(&id)? {
                self.update(&id, update)?;
            }
            self.update(
                &id,
                SessionUpdate::ReplayComplete(schema::ReplayComplete::new()),
            )?;
        }
        self.state(&id, self.host.store.reason(&id)?)?;
        responder.respond(serde_json::to_value(
            schema::ResumeSessionResponse::new().config_options(options),
        )?)?;
        Ok(())
    }

    fn select_model(&mut self, params: Value, responder: Responder) -> Result<()> {
        let Ok(request) = serde_json::from_value::<schema::SetSessionConfigOptionRequest>(params)
        else {
            return Ok(responder.respond_with_error(invalid())?);
        };
        if protocol::validate_uuid(request.session_id.0.as_ref(), "sessionId").is_err() {
            return Ok(responder.respond_with_error(invalid())?);
        }
        let id = request.session_id;
        let allowed = self.native.profile.model.clone();
        let Some(session) = self.native.session(&id) else {
            return Ok(responder.respond_with_error(schema::Error::session_not_found(id).into())?);
        };
        if session.is_running() || !permits_model(&request.config_id, &request.value, &allowed) {
            return Ok(responder.respond_with_error(invalid())?);
        }
        self.host.store.select(&id, allowed.id)?;
        session.model = ThreadModel::Ready(allowed.clone());
        let options = model_options(&session.model, &allowed);
        responder.respond(serde_json::to_value(
            schema::SetSessionConfigOptionResponse::new(options),
        )?)?;
        Ok(())
    }

    fn close(&mut self, params: Value, responder: Responder) -> Result<()> {
        let Ok(request) = serde_json::from_value::<schema::CloseSessionRequest>(params) else {
            return Ok(responder.respond_with_error(invalid())?);
        };
        if protocol::validate_uuid(request.session_id.0.as_ref(), "sessionId").is_err() {
            return Ok(responder.respond_with_error(
                schema::Error::session_not_found(request.session_id).into(),
            )?);
        }
        let id = request.session_id;
        self.cancel(id.clone())?;
        self.native.remove(&id);
        responder.respond(json!({}))?;
        Ok(())
    }

    fn prompt(&mut self, params: Value, responder: Responder) -> Result<()> {
        let Ok(request) = serde_json::from_value::<PromptRequest>(params) else {
            return Ok(responder.respond_with_error(invalid())?);
        };
        if protocol::validate_uuid(request.session_id.0.as_ref(), "sessionId").is_err() {
            return Ok(responder.respond_with_error(
                schema::Error::session_not_found(request.session_id).into(),
            )?);
        }
        let id = request.session_id.clone();
        let Some(session) = self.native.session(&id) else {
            return Ok(responder.respond_with_error(schema::Error::session_not_found(id).into())?);
        };
        let Some(submission) = Submission::from_request(request) else {
            return Ok(responder.respond_with_error(invalid())?);
        };
        session.submit(&self.host.store, submission, responder)?;
        self.advance(id)
    }
}

impl NativeAgentConnection<Submission, Standalone> {
    pub async fn drive(mut self, mut inbox: mpsc::Receiver<Input>) -> Result<()> {
        let client = self.host.client.clone();
        loop {
            tokio::select! {
              _ = client.incoming_closed() => break,
              input = inbox.recv() => match input {
                Some(Input::Request(message, responder)) => self.request(message, *responder)?,
                Some(Input::Cancel(id)) => self.cancel(id)?,
                Some(Input::Withdraw(id)) => {
                  for session in self.native.sessions_mut() {
                    if session.withdraw(&id)? {break;}
                  }
                },
                None => break,
              },
              Some(completion) = self.next_completion() => {
                self.publish(completion)?;
              }
            }
        }
        Ok(())
    }

    fn publish(&mut self, completion: Completion) -> Result<()> {
        let Some((id, active, outcome)) = self.finish(completion) else {
            return Ok(());
        };
        let session = self.native.session(&id).context("missing session")?;
        let result = match outcome.disposition {
            Terminal::Completed(answer) => Ok(answer),
            Terminal::Failed(error) => Err(anyhow::Error::new(error)),
        };
        let committed = result.and_then(|answer| {
            session
                .record_answer(
                    &self.host.store,
                    active,
                    answer,
                    outcome.checkpoint.as_ref(),
                )
                .context("answer_commit_failed")
        });
        if let Err(error) = &committed {
            session.fail(&self.host.store, active, &error.to_string())?;
        }
        let reason = match committed {
            Ok(update) => {
                self.update(&id, update)?;
                StopReason::EndTurn
            }
            Err(error) => StopReason::Error(
                schema::ErrorStopReason::new().error(schema::Error::new(-32603, error.to_string())),
            ),
        };
        self.state(&id, Some(reason))?;
        self.advance(id)
    }

    pub fn advance(&mut self, id: SessionId) -> Result<()> {
        let session = self.native.session(&id).context("missing session")?;
        let Some(mut head) = session.next_admission() else {
            return Ok(());
        };
        let replies = head.take_replies();
        let (prompt, update, source) = session.commit(&self.host.store, head)?;
        let grants = self.host.grants.clone();
        let client = self.host.client.clone();
        let capabilities = self
            .host
            .capabilities
            .clone()
            .context("missing initialization")?;
        let journal = self.host.store.journal(id.clone(), prompt.message);
        let message = prompt.message;
        let destination = id.clone();
        self.start(prompt, move || {
            DelegatedWorkspace::bind(destination, client, &source, &capabilities, grants, journal)
        })?;
        // The insertion is durable and the abort handle is installed before acknowledgement.
        let response = serde_json::to_value(schema::PromptResponse::new(message.to_string()))?;
        for reply in replies {
            reply.respond(response.clone())?;
        }
        self.update(&id, update)?;
        self.state(&id, None)
    }

    pub fn cancel(&mut self, id: SessionId) -> Result<()> {
        if let Some(session) = self.native.session(&id) {
            if let Some(message) = session.active_message() {
                self.host.store.stop(&id, message, "cancelled", None)?;
            }
            if session.cancel()? {
                self.state(&id, Some(StopReason::Cancelled))?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use protocol::{MessageId, RandomId};
    use tokio::io::{AsyncBufRead, AsyncBufReadExt, BufReader, Lines};

    use super::*;

    async fn receive(lines: &mut Lines<impl AsyncBufRead + Unpin>) -> Result<Value> {
        let line = tokio::time::timeout(Duration::from_secs(5), lines.next_line())
            .await??
            .context("unexpected EOF")?;
        Ok(serde_json::from_str(&line)?)
    }

    #[tokio::test]
    async fn provider_failure_follows_insertion_and_preserves_the_receipt() -> Result<()> {
        let (server, client) = tokio::io::duplex(4096);
        let (reader, writer) = tokio::io::split(server);
        let endpoint = tokio::spawn(serve_connection(
            reader,
            writer,
            {
                let mut config = crate::registry::NativeConfig {
                    bound: None,
                    model: crate::model_config::ModelConfig {
                        provider: "openai".into(),
                        model: "fixture".into(),
                        max_tokens: None,
                        temperature: None,
                        base_url: Some("https://example.invalid/v1".into()),
                        api_key_env: Some(format!(
                            "MISSING_{}",
                            MessageId::random().to_string().replace('-', "")
                        )),
                    },
                    instructions: "Review.".into(),
                };
                config.bind("review", &mut Default::default())?;
                NativeProfile::new(config, "test".into())?
            },
            Grants::default(),
            Connection::open_in_memory()?,
            "test".into(),
        ));
        let (reader, mut writer) = tokio::io::split(client);
        let mut lines = BufReader::new(reader).lines();
        let mut send = async |id: i32, method: &str, params: Value| {
            acp::write_frame(
                &mut writer,
                &json!({
                    "jsonrpc":"2.0","id":id,"method":method,"params":params
                }),
            )
            .await
        };

        send(
            1,
            "initialize",
            json!({
                "protocolVersion":2,"info":{"name":"editor","version":"1"},"capabilities":{}
            }),
        )
        .await?;
        assert_eq!(receive(&mut lines).await?["result"]["protocolVersion"], 2);
        send(2, "session/new", json!({"cwd":"/","mcpServers":[]})).await?;
        let session = receive(&mut lines).await?["result"]["sessionId"].clone();
        assert_eq!(
            receive(&mut lines).await?["params"]["update"]["state"],
            "idle"
        );

        let prompt = json!({
            "sessionId":session,
            "prompt":[{"type":"text","text":"hello"}],
            "idempotencyKey":"retry"
        });
        send(3, "session/prompt", prompt.clone()).await?;
        let receipt = receive(&mut lines).await?["result"].clone();
        assert!(receipt["messageId"].is_string());
        assert_eq!(
            receive(&mut lines).await?["params"]["update"]["messageId"],
            receipt["messageId"]
        );
        assert_eq!(
            receive(&mut lines).await?["params"]["update"]["state"],
            "running"
        );
        let stopped = receive(&mut lines).await?;
        let update = &stopped["params"]["update"];
        assert_eq!(update["state"], "idle");
        assert_eq!(update["stopReason"], "error");
        assert_eq!(update["error"]["message"], "missing_credential");

        send(4, "session/prompt", prompt).await?;
        assert_eq!(receive(&mut lines).await?["result"], receipt);
        send(5, "session/close", json!({"sessionId":session})).await?;
        assert_eq!(receive(&mut lines).await?["id"], 5);
        drop(writer);
        drop(lines);
        tokio::time::timeout(Duration::from_secs(5), endpoint).await???;
        Ok(())
    }
}
