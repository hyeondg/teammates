use crate::language_models::{LanguageModel, ThreadModel};
use crate::registry::NativeConfig;
use crate::session::Session;
use anyhow::{Context, Result};
use protocol::{RandomId, SessionId};
use std::{collections::HashMap, sync::Arc};

/// Only immutable provider configuration is shared across conversations.
/// Credentials are first needed on a live turn. Replay never opens a provider.
pub(super) struct NativeProfile {
  pub model: Arc<LanguageModel>,
  pub revision: String,
  pub instructions: String,
  pub max_tokens: Option<u64>,
  pub temperature: Option<f64>,
}

impl NativeProfile {
  pub(super) fn new(config: NativeConfig, revision: String) -> Result<Self> {
    Ok(Self {
      revision,
      model: config.bound.context("unbound native profile")?,
      instructions: config.instructions,
      max_tokens: config.model.max_tokens,
      temperature: config.model.temperature,
    })
  }
}

/// Only this directory attaches or detaches sessions. The host checks
/// persistent scope and cwd before restoring a saved selection.
pub(super) struct NativeAgent<P> {
  pub profile: Arc<NativeProfile>,
  sessions: HashMap<SessionId, Session<P>>,
}

impl<P> NativeAgent<P> {
  pub fn new(profile: NativeProfile) -> Self {
    Self {
      profile: Arc::new(profile),
      sessions: HashMap::new(),
    }
  }

  pub fn open(&mut self, create: impl FnOnce(SessionId) -> Result<()>) -> Result<SessionId> {
    let id = SessionId::random();
    create(id)?;
    self.attach(id, ThreadModel::Ready(self.profile.model.clone()));
    Ok(id)
  }

  pub fn attach(&mut self, id: SessionId, model: ThreadModel) -> &mut Session<P> {
    self
      .sessions
      .entry(id)
      .or_insert_with(|| Session::new(id, model))
  }

  pub fn session(&mut self, id: SessionId) -> Option<&mut Session<P>> {
    self.sessions.get_mut(&id)
  }

  pub fn running(&self, id: SessionId) -> bool {
    self.sessions.get(&id).is_some_and(Session::is_running)
  }

  pub fn remove(&mut self, id: SessionId) {
    self.sessions.remove(&id);
  }
}

impl NativeAgent<crate::session::Submission> {
  pub fn withdraw(&mut self, id: &agent_client_protocol::v2::schema::RequestId) -> Result<()> {
    for session in self.sessions.values_mut() {
      if session.withdraw(id)? {
        break;
      }
    }
    Ok(())
  }
}
