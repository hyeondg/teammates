use crate::language_models::LanguageModel;
use crate::thread::Thread;
use anyhow::Context;
use protocol::RandomId;
use std::sync::Arc;

use crate::registry::NativeConfig;
use crate::tools::ToolSet;
use crate::{AcpThread, AgentEvent, PromptPlan};
use agent_client_protocol::v2::schema::{
  self, PromptResponse, SessionUpdate, StateUpdate, StopReason,
};
use anyhow::Result;
use tokio::sync::mpsc;

/// Only immutable provider configuration is shared across conversations.
/// Credentials are first needed on a live turn. Replay never opens a provider.
pub(super) struct NativeProfile {
  pub model: Arc<LanguageModel>,
  pub instructions: String,
  pub max_tokens: Option<u64>,
  pub temperature: Option<f64>,
}

impl NativeProfile {
  pub(super) fn new(config: NativeConfig) -> Result<Self> {
    Ok(Self {
      model: config.bound.context("unbound native profile")?,
      instructions: config.instructions,
      max_tokens: config.model.max_tokens,
      temperature: config.model.temperature,
    })
  }
}

pub(super) struct NativeAgent {
  pub profile: Arc<NativeProfile>,
  pub sessions: std::collections::HashMap<protocol::SessionId, crate::session::Session>,
  pub store: crate::thread_store::ThreadStore,
}

impl NativeAgent {
  pub fn new(profile: NativeProfile, store: crate::thread_store::ThreadStore) -> Self {
    Self {
      profile: Arc::new(profile),
      sessions: Default::default(),
      store,
    }
  }

  /// Automation opens a fresh, single-submission session. Its durable insertion
  /// receipt belongs to the job log, so there is no second conversation database.
  pub(super) async fn submit(
    profile: &NativeProfile,
    session: schema::SessionId,
    plan: PromptPlan,
    tools: ToolSet,
    events: &mpsc::Sender<AgentEvent>,
  ) -> Result<String> {
    let mut thread = AcpThread::default();
    let receipt = PromptResponse::new(protocol::MessageId::random().to_string());
    thread.accept(&session, receipt, events).await?;
    thread.update(SessionUpdate::StateUpdate(StateUpdate::Running(
      schema::RunningStateUpdate::new(),
    )))?;
    let answer =
      Thread::run_turn(profile, plan, Vec::new(), tools, Arc::new(events.clone())).await?;
    thread.update(SessionUpdate::AgentMessage(
      schema::AgentMessage::new(protocol::MessageId::random().to_string())
        .content(vec![answer.into()]),
    ))?;
    thread.update(SessionUpdate::StateUpdate(StateUpdate::Idle(
      schema::IdleStateUpdate::new().stop_reason(StopReason::EndTurn),
    )))?;
    thread.finish()
  }
}
