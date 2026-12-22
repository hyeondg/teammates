use std::sync::Arc;

use acp_tool::ToolSet;
use anyhow::{Context, Result, bail, ensure};
use protocol::{Permission, ToolPermissionMode};
use rig::completion::ToolDefinition;
use tokio::sync::{mpsc, oneshot};

use crate::thread_event::{AuditSink, ModelAudit, Progress};
use crate::{AgentEvent, AgentInput, Profile};

/// A single submission pins its handlers and audit destination together.
/// Binding limits what can be attempted. Only the live owner releases effects.
pub(super) struct ThreadEnvironment {
    pub tools: ToolSet<ToolDefinition>,
    audit: Arc<dyn AuditSink>,
    pub progress: Option<Progress>,
}

impl ThreadEnvironment {
    pub fn new(
        tools: ToolSet<ToolDefinition>,
        audit: Arc<dyn AuditSink>,
        progress: Option<Progress>,
    ) -> Self {
        Self {
            tools,
            audit,
            progress,
        }
    }

    /// Narrow the shared input before either host emits capabilities or evidence.
    /// Confirmation only covers the initial context. Tool receipts stay independent.
    pub async fn authorize_task(
        profile: &Profile,
        input: &mut AgentInput,
        events: &mpsc::Sender<AgentEvent>,
    ) -> Result<()> {
        let actor = &input.actor;
        let mut expected = profile.grants();
        expected.scope_to_path(input.task.source.path.as_str());
        ensure!(
            matches!(actor.kind, protocol::ActorKind::Agent { .. }) && actor.grants == expected,
            "permission_denied: actor does not match the configured agent"
        );
        input.task.peers.retain(|id| {
            profile.peers.contains(id)
                && actor.decision(Permission::Message, id) != ToolPermissionMode::Deny
        });
        input.task.subagents.retain(|id| {
            profile.subagents.contains(id)
                && actor.decision(Permission::SpawnAgent, id) != ToolPermissionMode::Deny
        });

        let permission = Permission::ReadContext;
        if input.workspace_context.is_null() || !actor.grants.enabled(permission) {
            return Ok(());
        }
        let target = input.task.source.path.as_str();
        match actor.decision(permission, target) {
            ToolPermissionMode::Allow => return Ok(()),
            ToolPermissionMode::Deny => bail!(crate::execution::ExecutionError::Denied),
            ToolPermissionMode::Confirm => {}
        }
        let (reply, receive) = oneshot::channel();
        events
            .send(AgentEvent::Confirm {
                permission,
                target: target.to_owned(),
                detail: "Include pinned workspace context in the prompt".to_owned(),
                reply,
            })
            .await
            .context("owner disconnected")?;
        ensure!(
            receive.await.unwrap_or(false),
            crate::execution::ExecutionError::Denied
        );
        Ok(())
    }

    pub async fn record(&self, audit: ModelAudit<'_>) -> Result<()> {
        self.audit.record(audit).await
    }
}

#[cfg(test)]
mod tests {
    use protocol::{DocumentId, RandomId, RunId};
    use serde_json::json;

    use super::*;
    use crate::Task;

    #[tokio::test]
    async fn task_scope_is_checked_before_disclosing_evidence_or_capabilities() -> Result<()> {
        let profile: Profile = serde_json::from_value(json!({
          "backend":{"kind":"stdio","executable":"fixture"},
          "peers":["peer"],"subagents":["child"]
        }))?;
        let file = DocumentId::random();
        let mut input = AgentInput {
            actor: protocol::Actor::human("owner", "uid:7", "Human"),
            execution_label: "review".to_owned().try_into().expect("valid test profile"),
            task: Task {
                run_id: RunId::random(),
                source: crate::TaskSource::fixture(file, "file.rs", b"content"),
                turns: 1,
                tools: 1,
                peers: vec!["peer".into(), "child".into()],
                subagents: vec!["child".into(), "peer".into()],
            },
            prompt: "Review".into(),
            workspace_context: json!({"private":"evidence"}),
        };
        let (events, owner) = mpsc::channel(1);
        assert!(
            ThreadEnvironment::authorize_task(&profile, &mut input, &events)
                .await
                .is_err()
        );
        assert!(owner.is_empty());
        input.actor = profile.actor("owner", "review");
        ThreadEnvironment::authorize_task(&profile, &mut input, &events).await?;
        assert_eq!(input.task.peers, ["peer"]);
        assert_eq!(input.task.subagents, ["child"]);
        assert!(owner.is_empty());
        Ok(())
    }
}
