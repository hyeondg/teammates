use crate::thread::Thread;
use language_model::LanguageModelClient;
use language_model::RigLanguageModel;
use protocol::RandomId;
use std::sync::Arc;
use tokio::sync::OnceCell;

use crate::registry::NativeConfig;
use crate::tools::ToolSet;
use crate::{AcpThread, AgentEvent, PromptPlan};
use agent_client_protocol::v2::schema::{
    self, PromptResponse, SessionUpdate, StateUpdate, StopReason,
};
use anyhow::{Context, Result};
use tokio::sync::mpsc;

/// Only immutable provider configuration is shared across conversations.
/// Credentials are first needed on a live turn. Replay never opens a provider.
pub(super) struct LanguageModels {
    config: NativeConfig,
    model: OnceCell<Arc<RigLanguageModel>>,
}

impl LanguageModels {
    pub(super) fn new(config: NativeConfig) -> Self {
        Self {
            config,
            model: OnceCell::new(),
        }
    }

    pub fn instructions(&self) -> &str {
        &self.config.instructions
    }

    pub async fn resolve(&self) -> Result<Arc<dyn LanguageModelClient>> {
        let model = self
            .model
            .get_or_try_init(|| async {
                let key = self.config.credential().context("missing Rig credential")?;
                RigLanguageModel::new(key, self.config.base_url.clone(), self.config.model.clone())
                    .map(Arc::new)
            })
            .await?
            .clone();
        Ok(model)
    }
}

pub(super) struct NativeAgent {
    pub models: Arc<LanguageModels>,
    pub sessions: std::collections::HashMap<protocol::SessionId, crate::session::Session>,
    pub store: crate::thread_store::ThreadStore,
}

impl NativeAgent {
    pub fn new(models: LanguageModels, store: crate::thread_store::ThreadStore) -> Self {
        Self {
            models: Arc::new(models),
            sessions: Default::default(),
            store,
        }
    }

    /// Automation opens a fresh, single-submission session. Its durable insertion
    /// receipt belongs to the job log, so there is no second conversation database.
    pub(super) async fn submit(
        models: &LanguageModels,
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
            Thread::run_turn(models, plan, Vec::new(), tools, Arc::new(events.clone())).await?;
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
