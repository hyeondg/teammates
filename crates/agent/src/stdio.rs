//! Standalone ACP v2 transport and session directory for the native agent.
//! A connection owns live work. Its database retains committed messages only.

use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;

use agent_client_protocol::{self as sdk, Agent, Client, UntypedMessage};
use anyhow::{Context, Result};
use futures_util::{
  FutureExt, StreamExt,
  future::{Abortable, BoxFuture},
  stream::FuturesUnordered,
};
use protocol::{Grants, MessageId, RandomId, SessionId};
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
use crate::native_agent::{NativeAgent, NativeProfile};
use crate::registry::Backend;
use crate::session::{Session, Submission};
use crate::thread::Thread;
use crate::thread_store::ThreadStore;

pub async fn serve_stdio(id: &str, path: &Path) -> Result<()> {
  let (name, profile) = Registry::load()?.resolve(id)?;
  let scope = format!("{name}/{}", profile.revision()?);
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
  serve(
    tokio::io::stdin(),
    tokio::io::stdout(),
    NativeProfile::new(config)?,
    grants,
    database,
    scope,
  )
  .await
}

enum Input {
  Request(UntypedMessage, Box<Responder>),
  Cancel(SessionId),
  Withdraw(schema::RequestId),
}

struct Completion {
  session: SessionId,
  message: MessageId,
  result: Result<String>,
}

struct Endpoint {
  native: NativeAgent,
  grants: Grants,
  client: ConnectionTo<Client>,
  capabilities: Option<Value>,
  running: FuturesUnordered<BoxFuture<'static, Option<Completion>>>,
}

async fn serve(
  reader: impl AsyncRead + Send + 'static,
  writer: impl AsyncWrite + Send + Unpin + 'static,
  native: NativeProfile,
  grants: Grants,
  database: Connection,
  scope: String,
) -> Result<()> {
  let native = NativeAgent::new(native, ThreadStore::new(database, scope)?);
  let (sender, mut inbox) = mpsc::channel(64);
  let (output, input) = acp::transport(reader, writer);
  let agent = Agent.v2().name("teammates-rig").on_receive_dispatch(
    async move |message: Dispatch, _| {
      let input = match message {
        Dispatch::Request(request, responder) => Input::Request(request, Box::new(responder)),
        Dispatch::Notification(notification) if notification.method == "session/cancel" => {
          let Ok(request) =
            serde_json::from_value::<schema::CancelSessionNotification>(notification.params)
          else {
            return Ok(());
          };
          let Ok(id) = SessionId::parse(&request.session_id.to_string(), "session_id") else {
            return Ok(());
          };
          Input::Cancel(id)
        }
        Dispatch::Notification(notification) if notification.method == "$/cancel_request" => {
          let Ok(request) =
            serde_json::from_value::<schema::CancelRequestNotification>(notification.params)
          else {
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
      let mut endpoint = Endpoint {
        native,
        grants,
        client,
        capabilities: None,
        running: FuturesUnordered::new(),
      };
      let result: Result<()> = async {
        loop {
          tokio::select! {
              _ = endpoint.client.incoming_closed() => break,
              Some(input) = inbox.recv() => match input {
                  Input::Request(message, responder) => endpoint.request(message, *responder)?,
                  Input::Cancel(id) => endpoint.cancel(&id)?,
                  Input::Withdraw(id) => endpoint.withdraw(&id)?,
              },
              Some(output) = endpoint.running.next(), if !endpoint.running.is_empty() => {
                  if let Some(completion) = output {
                      endpoint.finish(completion)?;
                  }
              }
          }
        }
        Ok(())
      }
      .await;
      Ok(result)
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

impl Endpoint {
  fn update(&self, id: &SessionId, update: SessionUpdate) -> Result<()> {
    self
      .client
      .send_notification(schema::UpdateSessionNotification::new(
        id.to_string(),
        update,
      ))?;
    Ok(())
  }

  fn state(&self, id: &SessionId, reason: Option<StopReason>) -> Result<()> {
    let state = if self
      .native
      .sessions
      .get(id)
      .is_some_and(Session::is_running)
    {
      StateUpdate::Running(schema::RunningStateUpdate::new())
    } else {
      StateUpdate::Idle(schema::IdleStateUpdate::new().stop_reason(reason))
    };
    self.update(id, SessionUpdate::StateUpdate(state))
  }

  fn request(&mut self, message: UntypedMessage, responder: Responder) -> Result<()> {
    if message.method != "initialize" && self.capabilities.is_none() {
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
    if init.protocol_version != ProtocolVersion::V2 || self.capabilities.is_some() {
      return Ok(responder.respond_with_error(invalid())?);
    }
    self.capabilities = Some(serde_json::to_value(init.capabilities)?);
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
    let allowed = &self.native.profile.model;
    let id = SessionId::random();
    let model = ThreadModel::Ready(allowed.clone());
    let options = model_options(&model, allowed);
    self
      .native
      .store
      .create(id, &request.cwd.0, Some(allowed.id))?;
    self.native.sessions.insert(id, Session::new(id, model));
    responder.respond(serde_json::to_value(
      NewSessionResponse::new(id.to_string()).config_options(options),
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
    let Some(response) = self.native.store.list(request)? else {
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
    let Ok(id) = SessionId::parse(&request.session_id.to_string(), "session_id") else {
      return Ok(
        responder
          .respond_with_error(schema::Error::session_not_found(request.session_id).into())?,
      );
    };
    let Some(saved) = self.native.store.selection(id, &request.cwd.0)? else {
      return Ok(
        responder.respond_with_error(schema::Error::session_not_found(id.to_string()).into())?,
      );
    };
    let allowed = &self.native.profile.model;
    let session = self
      .native
      .sessions
      .entry(id)
      .or_insert_with(|| Session::new(id, ThreadModel::resolve(saved.0, allowed)));
    let options = model_options(&session.model, allowed);
    if request.replay_from.is_some() {
      for update in self.native.store.messages(id)? {
        self.update(&id, update)?;
      }
      self.update(
        &id,
        SessionUpdate::ReplayComplete(schema::ReplayComplete::new()),
      )?;
    }
    self.state(&id, None)?;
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
    let Ok(id) = SessionId::parse(&request.session_id.to_string(), "session_id") else {
      return Ok(responder.respond_with_error(invalid())?);
    };
    let Some(session) = self.native.sessions.get_mut(&id) else {
      return Ok(
        responder.respond_with_error(schema::Error::session_not_found(id.to_string()).into())?,
      );
    };
    let allowed = &self.native.profile.model;
    if session.is_running() || !permits_model(&request.config_id, &request.value, allowed) {
      return Ok(responder.respond_with_error(invalid())?);
    }
    self.native.store.select(id, allowed.id)?;
    session.model = ThreadModel::Ready(allowed.clone());
    let options = model_options(&session.model, allowed);
    responder.respond(serde_json::to_value(
      schema::SetSessionConfigOptionResponse::new(options),
    )?)?;
    Ok(())
  }

  fn close(&mut self, params: Value, responder: Responder) -> Result<()> {
    let Ok(request) = serde_json::from_value::<schema::CloseSessionRequest>(params) else {
      return Ok(responder.respond_with_error(invalid())?);
    };
    let Ok(id) = SessionId::parse(&request.session_id.to_string(), "session_id") else {
      return Ok(
        responder
          .respond_with_error(schema::Error::session_not_found(request.session_id).into())?,
      );
    };
    self.cancel(&id)?;
    self.native.sessions.remove(&id);
    responder.respond(json!({}))?;
    Ok(())
  }

  fn prompt(&mut self, params: Value, responder: Responder) -> Result<()> {
    let Ok(request) = serde_json::from_value::<PromptRequest>(params) else {
      return Ok(responder.respond_with_error(invalid())?);
    };
    let Ok(id) = SessionId::parse(&request.session_id.to_string(), "session_id") else {
      return Ok(
        responder
          .respond_with_error(schema::Error::session_not_found(request.session_id).into())?,
      );
    };
    let Some(session) = self.native.sessions.get_mut(&id) else {
      return Ok(
        responder.respond_with_error(schema::Error::session_not_found(id.to_string()).into())?,
      );
    };
    let Some(submission) = Submission::from_request(request) else {
      return Ok(responder.respond_with_error(invalid())?);
    };
    session.enqueue(&self.native.store, submission, responder)?;
    self.advance(id)
  }

  fn advance(&mut self, id: SessionId) -> Result<()> {
    let session = self
      .native
      .sessions
      .get_mut(&id)
      .context("Missing session")?;
    let Some(turn) = session.start_next(&self.native.store)? else {
      return Ok(());
    };
    self.update(&id, turn.update)?;
    self.state(&id, None)?;

    let native = self.native.profile.clone();
    let grants = self.grants.clone();
    let client = self.client.clone();
    let capabilities = self
      .capabilities
      .clone()
      .context("Missing initialization")?;
    // Poll independent sessions together. No detached task may outlive the
    // connection or execute a tool after its session has been cancelled.
    self.running.push(
      async move {
        let work = async move {
          let (tools, events) =
            DelegatedWorkspace::tools(id, client, &turn.source, &capabilities, grants)?;
          Thread::run_turn(&native, turn.plan, turn.history, tools, events).await
        };
        let result = Abortable::new(work, turn.registration).await.ok()?;
        Some(Completion {
          session: id,
          message: turn.message,
          result,
        })
      }
      .boxed(),
    );
    Ok(())
  }

  fn finish(&mut self, completion: Completion) -> Result<()> {
    let id = completion.session;
    let Some(session) = self.native.sessions.get_mut(&id) else {
      return Ok(());
    };
    if !session.finish(completion.message) {
      return Ok(());
    }
    let reason = match completion.result {
      Ok(answer) => {
        let update = session.record_answer(&self.native.store, answer)?;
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

  fn withdraw(&mut self, id: &schema::RequestId) -> Result<()> {
    for session in self.native.sessions.values_mut() {
      if session.withdraw(id)? {
        break;
      }
    }
    Ok(())
  }

  fn cancel(&mut self, id: &SessionId) -> Result<()> {
    if let Some(session) = self.native.sessions.get_mut(id)
      && session.cancel()?
    {
      self.state(id, Some(StopReason::Cancelled))?;
    }
    Ok(())
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use std::time::Duration;
  use tokio::io::{AsyncBufRead, AsyncBufReadExt, BufReader, Lines};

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
    let endpoint = tokio::spawn(serve(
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
        NativeProfile::new(config)?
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
    assert_eq!(update["error"]["message"], "missing Rig credential");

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
