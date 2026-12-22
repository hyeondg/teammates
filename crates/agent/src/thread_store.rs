//! Standalone endpoint only. The profile scope and the exact active message
//! guard every transaction. Automation owns a different receipt database.
use std::path::Path;

use agent_client_protocol::v2::schema::{
    self, IdempotencyKey, SessionId, SessionUpdate, StopReason,
};
use anyhow::{Result, ensure};
use protocol::{LanguageModelId, MessageId};
use rusqlite::Connection;

use crate::compaction::CompactionCheckpoint;
use crate::db::{Database, Journal, ScopedDb, Terminal};
use crate::model_execution_loop::TurnUsage;

pub(super) struct SavedSelection(pub Option<LanguageModelId>);
pub(super) struct ThreadStore {
    db: ScopedDb,
}

impl ThreadStore {
    pub fn new(database: Connection, scope: String) -> Result<Self> {
        Ok(Self {
            db: ScopedDb {
                database: Database::open(database)?,
                scope,
            },
        })
    }
    pub fn create(&self, id: &SessionId, cwd: &Path, model: Option<LanguageModelId>) -> Result<()> {
        self.db.create(id, cwd, model)
    }
    pub fn selection(&self, id: &SessionId, cwd: &Path) -> Result<Option<SavedSelection>> {
        self.db.selection(id, cwd)
    }
    pub fn select(&self, id: &SessionId, model: LanguageModelId) -> Result<()> {
        self.db.select(id, model)
    }
    pub fn list(
        &self,
        request: schema::ListSessionsRequest,
    ) -> Result<Option<schema::ListSessionsResponse>> {
        self.db.list(request)
    }
    pub fn messages(&self, id: &SessionId) -> Result<Vec<SessionUpdate>> {
        self.db.messages(id)
    }
    pub fn receipt(&self, id: &SessionId, key: &IdempotencyKey) -> Result<Option<String>> {
        self.db.receipt(id, key)
    }
    pub fn append(
        &self,
        id: &SessionId,
        message: MessageId,
        key: Option<&IdempotencyKey>,
        update: &SessionUpdate,
    ) -> Result<()> {
        ensure!(
            matches!(update, SessionUpdate::UserMessage(_)),
            "expected user message"
        );
        self.db.accept(id, message, key, update)
    }
    pub fn complete(
        &self,
        id: &SessionId,
        active: MessageId,
        answer: MessageId,
        update: &SessionUpdate,
        usage: &TurnUsage,
        checkpoint: Option<&CompactionCheckpoint>,
    ) -> Result<()> {
        self.db.finish(
            id,
            active,
            Terminal {
                status: "completed",
                disposition: "end_turn",
                answer: Some((answer, update)),
                usage: Some(usage),
                checkpoint,
            },
        )
    }
    pub fn stop(
        &self,
        id: &SessionId,
        active: MessageId,
        code: &str,
        usage: Option<&TurnUsage>,
    ) -> Result<()> {
        self.db.finish(
            id,
            active,
            Terminal {
                status: if code == "cancelled" {
                    "cancelled"
                } else {
                    "failed"
                },
                disposition: code,
                answer: None,
                usage,
                checkpoint: None,
            },
        )
    }
    pub fn checkpoint(&self, id: &SessionId) -> Result<Option<CompactionCheckpoint>> {
        self.db.checkpoint(id)
    }
    pub fn journal(&self, session: SessionId, message: MessageId) -> Journal {
        Journal {
            db: self.db.clone(),
            session,
            message,
        }
    }
    pub fn reason(&self, id: &SessionId) -> Result<Option<StopReason>> {
        let Some((status, code)) = self.db.last_status(id)? else {
            return Ok(None);
        };
        Ok(match (status.as_str(), code.as_deref()) {
            (_, Some("unresolved_effect")) | ("interrupted" | "failed", _) => {
                Some(StopReason::Error(schema::ErrorStopReason::new().error(
                    schema::Error::new(-32603, code.unwrap_or_else(|| "interrupted".into())),
                )))
            }
            ("completed", _) => Some(StopReason::EndTurn),
            ("cancelled", _) => Some(StopReason::Cancelled),
            _ => None,
        })
    }
}
#[cfg(test)]
mod tests {
    use std::path::Path;

    use protocol::RandomId;

    use super::*;

    #[test]
    fn offline_migration_preserves_sessions_without_guessing_model_identity() -> Result<()> {
        let database = Connection::open_in_memory()?;
        let session =
            agent_client_protocol::v2::schema::SessionId::new(protocol::new_native_session_id());
        database.execute_batch(
            "CREATE TABLE rig_sessions(id TEXT PRIMARY KEY, scope TEXT NOT NULL, cwd TEXT NOT \
             NULL);",
        )?;
        database.execute(
            "INSERT INTO rig_sessions VALUES (?, 'review', '/')",
            [session.to_string()],
        )?;
        database.execute_batch(include_str!(
            "../../../migrations/022_rig_model_selection.sql"
        ))?;
        let store = ThreadStore::new(database, "review".into())?;
        assert!(
            store
                .selection(&session, Path::new("/"))?
                .unwrap()
                .0
                .is_none()
        );
        Ok(())
    }

    #[test]
    fn session_id_alone_cannot_open_another_profiles_transcript() -> Result<()> {
        let store = ThreadStore::new(Connection::open_in_memory()?, "first".into())?;
        let session =
            agent_client_protocol::v2::schema::SessionId::new(protocol::new_native_session_id());
        let cwd = Path::new("/project");
        store.create(&session, cwd, None)?;
        assert!(store.selection(&session, cwd)?.is_some());
        assert!(store.selection(&session, Path::new("/other"))?.is_none());
        let key = IdempotencyKey::new("submission")?;
        let message = MessageId::random();
        let update = SessionUpdate::UserMessage(
            schema::UserMessage::new(message.to_string()).content(vec!["private".into()]),
        );
        store.append(&session, message, Some(&key), &update)?;
        assert_eq!(store.receipt(&session, &key)?, Some(message.to_string()));
        let other = ThreadStore {
            db: ScopedDb {
                database: store.db.database.clone(),
                scope: "second".into(),
            },
        };
        assert!(other.selection(&session, cwd)?.is_none());
        let provider = protocol::LanguageModelProviderId::from_config(
            "review",
            "openai/openai",
            "chat",
            "https://example.org",
        );
        assert!(
            other
                .select(
                    &session,
                    LanguageModelId::from_provider(provider, "example")
                )
                .is_err()
        );
        assert!(other.messages(&session)?.is_empty());
        assert!(other.receipt(&session, &key)?.is_none());
        assert!(
            other
                .append(&session, MessageId::random(), None, &update)
                .is_err()
        );
        Ok(())
    }
}
