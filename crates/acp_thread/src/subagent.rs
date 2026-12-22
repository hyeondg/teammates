use std::collections::HashMap;

use agent_client_protocol::v2::schema::{SessionId, SubagentUpdate};
use anyhow::{Context, Result, ensure};
use protocol::Actor;

/// The first authorized announcement binds a child permanently to its parent.
/// Repeated updates can rename the child without changing identity or grants.
struct Subagent {
    parent: SessionId,
    actor: Actor,
}

#[derive(Default)]
pub(super) struct Subagents(HashMap<SessionId, Subagent>);

impl Subagents {
    pub(super) fn contains(&self, id: &SessionId) -> bool {
        self.0.contains_key(id)
    }

    pub(super) fn update(
        &mut self,
        root: &SessionId,
        root_actor: &Actor,
        parent: &SessionId,
        update: &SubagentUpdate,
    ) -> Result<&Actor> {
        let child = &update.session_id;
        ensure!(
            child != root && !child.0.is_empty() && child.0.len() <= 1024,
            "invalid ACP child session"
        );
        if !self.contains(child) {
            let source = if parent == root {
                root_actor
            } else {
                &self
                    .0
                    .get(parent)
                    .context("unknown ACP parent session")?
                    .actor
            };
            let actor = source.delegated_agent("Subagent")?;
            self.0.insert(
                child.clone(),
                Subagent {
                    parent: parent.clone(),
                    actor,
                },
            );
        }
        let entry = self.0.get_mut(child).context("missing child session")?;
        ensure!(entry.parent == *parent, "ACP child changed parents");
        if let Some(title) = update.title.as_opt_deref() {
            entry.actor.name = title
                .filter(|name| Actor::valid_name(name))
                .unwrap_or("Subagent")
                .to_owned();
        }
        Ok(&entry.actor)
    }
}

#[cfg(test)]
mod tests {
    use agent_client_protocol::v2::schema;
    use protocol::Grants;

    use super::*;
    #[test]
    fn child_sessions_preserve_identity_and_parentage() -> Result<()> {
        let mut children = Subagents::default();
        let root = &Actor::agent("owner", "fixture", None);
        let child = SubagentUpdate::new("child").title("Reviewer");
        assert!(
            children
                .update(
                    &schema::SessionId::new("root"),
                    root,
                    &schema::SessionId::new("forged-parent"),
                    &child
                )
                .is_err()
        );
        assert!(!children.contains(&child.session_id));
        let id = children
            .update(
                &schema::SessionId::new("root"),
                root,
                &schema::SessionId::new("root"),
                &child,
            )?
            .id;
        let updated = children.update(
            &schema::SessionId::new("root"),
            root,
            &schema::SessionId::new("root"),
            &SubagentUpdate::new("child"),
        )?;
        assert_eq!(updated.id, id);
        assert_eq!(updated.grants, root.grants);
        assert_eq!(
            updated.clone().with_grants(Grants::HUMAN).grants,
            root.grants
        );
        assert_eq!(updated.name, "Reviewer");
        let nested = children.update(
            &schema::SessionId::new("root"),
            root,
            &schema::SessionId::new("child"),
            &SubagentUpdate::new("nested"),
        )?;
        assert_eq!(
            nested.kind,
            protocol::ActorKind::Agent {
                parent_id: Some(id)
            }
        );
        assert!(
            children
                .update(
                    &schema::SessionId::new("root"),
                    root,
                    &schema::SessionId::new("nested"),
                    &child
                )
                .is_err()
        );
        assert!(
            children
                .update(
                    &schema::SessionId::new("root"),
                    root,
                    &schema::SessionId::new("child"),
                    &SubagentUpdate::new("root")
                )
                .is_err()
        );
        Ok(())
    }
}
