use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard};

use agent_client_protocol::v2::schema::{self, IdempotencyKey, SessionId, SessionUpdate};
use anyhow::{Result, ensure};
use protocol::{LanguageModelId, MessageId};
use rusqlite::{Connection, OptionalExtension, params};

use crate::compaction::CompactionCheckpoint;
use crate::model_execution_loop::TurnUsage;
pub const SESSION_SCHEMA: &str = concat!(
    "
CREATE TABLE IF NOT EXISTS rig_sessions (
    id TEXT PRIMARY KEY,
    scope TEXT NOT NULL,
    cwd TEXT NOT NULL,
    model_id TEXT
);
CREATE TABLE IF NOT EXISTS rig_messages (
    id TEXT PRIMARY KEY,
    session TEXT NOT NULL REFERENCES rig_sessions(id),
    submission TEXT,
    body TEXT NOT NULL,
    UNIQUE(session, submission)
);",
    include_str!("../../../migrations/023_rig_turns.sql")
);

#[derive(Clone)]
pub(super) struct Database(Arc<Mutex<Connection>>);

impl Database {
    pub fn open(mut database: Connection) -> Result<Self> {
        database.pragma_update(None, "foreign_keys", true)?;
        let tx = database.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let version: i64 = tx.pragma_query_value(None, "user_version", |row| row.get(0))?;
        ensure!(
            matches!(version, 0 | 23),
            "unsupported private database version"
        );
        let foreign: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table'
       AND name NOT IN ('rig_sessions','rig_messages')
       AND (?1=0 OR name NOT IN ('rig_turns','rig_checkpoints','rig_effects')))",
            [version],
            |row| row.get(0),
        )?;
        ensure!(!foreign, "Use a separate Rig session database");
        if version == 0 {
            tx.execute_batch(SESSION_SCHEMA)?;
            // Roll back the entire upgrade if an old envelope cannot be replayed.
            let mut query = tx.prepare("SELECT id,session,body FROM rig_messages")?;
            let mut rows = query.query([])?;
            while let Some(row) = rows.next()? {
                MessageId::parse(&row.get::<_, String>(0)?, "message")?;
                crate::native_agent::parse_session(&row.get::<_, String>(1)?, "session")?;
                let update: SessionUpdate = serde_json::from_str(&row.get::<_, String>(2)?)?;
                ensure!(
                    crate::thread::project(&update)?.is_some(),
                    "invalid recorded message"
                );
            }
        }
        tx.prepare("SELECT model_id,sequence,revision FROM rig_sessions LIMIT 0")?;
        tx.prepare("SELECT session,position,role FROM rig_messages LIMIT 0")?;
        tx.prepare("SELECT message,receipt FROM rig_effects LIMIT 0")?;
        tx.prepare(
            "SELECT session,message,model_id,revision,source_end,summary FROM rig_checkpoints \
             LIMIT 0",
        )?;
        // The endpoint's exclusive file lock rules out any surviving worker.
        tx.execute(
            "UPDATE rig_turns SET status='interrupted', disposition='interrupted' WHERE \
             status='running'",
            [],
        )?;
        tx.execute(
            "UPDATE rig_sessions SET active_message=NULL WHERE active_message IS NOT NULL",
            [],
        )?;
        ensure!(
            !tx.prepare("PRAGMA foreign_key_check")?.exists([])?,
            "invalid private database"
        );
        tx.commit()?;
        Ok(Self(Arc::new(Mutex::new(database))))
    }

    fn lock(&self) -> Result<MutexGuard<'_, Connection>> {
        self.0
            .lock()
            .map_err(|_| anyhow::anyhow!("session database lock poisoned"))
    }
}

#[derive(Clone)]
pub(super) struct ScopedDb {
    pub database: Database,
    pub scope: String,
}

impl ScopedDb {
    pub fn create(
        &self,
        id: &SessionId,
        cwd: &std::path::Path,
        model: Option<LanguageModelId>,
    ) -> Result<()> {
        self.database.lock()?.execute(
            "INSERT INTO rig_sessions (id,scope,cwd,model_id,revision) VALUES (?,?,?,?,?)",
            params![
                id.0.as_ref(),
                self.scope,
                cwd.to_string_lossy(),
                model.map(|m| m.to_string()),
                self.scope.rsplit_once('/').map(|(_, revision)| revision)
            ],
        )?;
        Ok(())
    }

    /// An absent row is out of scope. A NULL selection still permits replay.
    pub fn selection(
        &self,
        id: &SessionId,
        cwd: &std::path::Path,
    ) -> Result<Option<crate::thread_store::SavedSelection>> {
        let row: Option<Option<String>> = self
            .database
            .lock()?
            .query_row(
                "SELECT model_id FROM rig_sessions WHERE id=? AND scope=? AND cwd=?",
                params![id.0.as_ref(), self.scope, cwd.to_string_lossy()],
                |row| row.get(0),
            )
            .optional()?;
        row.map(|value| {
            Ok(crate::thread_store::SavedSelection(
                value
                    .as_deref()
                    .map(|value| LanguageModelId::parse(value, "model_id"))
                    .transpose()?,
            ))
        })
        .transpose()
    }

    pub fn select(&self, id: &SessionId, model: LanguageModelId) -> Result<()> {
        let changed = self.database.lock()?.execute(
            "UPDATE rig_sessions SET model_id=? WHERE id=? AND scope=? AND active_message IS NULL",
            params![model.to_string(), id.0.as_ref(), self.scope],
        )?;
        ensure!(changed == 1, "session outside profile");
        Ok(())
    }

    pub fn list(
        &self,
        request: schema::ListSessionsRequest,
    ) -> Result<Option<schema::ListSessionsResponse>> {
        let cwd = request.cwd.map(|path| path.0.to_string_lossy().to_string());
        let before = if let Some(cursor) = request.cursor {
            let Ok(id) = crate::native_agent::parse_session(cursor.0.as_ref(), "cursor") else {
                return Ok(None);
            };
            let row: Option<i64> = self
                .database
                .lock()?
                .query_row(
                    "SELECT rowid FROM rig_sessions
                 WHERE scope=?1 AND (?2 IS NULL OR cwd=?2) AND id=?3",
                    params![self.scope, cwd, id.0.as_ref()],
                    |row| row.get(0),
                )
                .optional()?;
            let Some(row) = row else {
                return Ok(None);
            };
            row
        } else {
            i64::MAX
        };
        let database = self.database.lock()?;
        let mut query = database.prepare(
            "SELECT id,cwd FROM rig_sessions WHERE scope=?1 AND (?2 IS NULL OR cwd=?2)
             AND rowid<?3 ORDER BY rowid DESC LIMIT 101",
        )?;
        let mut sessions = Vec::new();
        let mut rows = query.query(params![self.scope, cwd, before])?;
        while let Some(row) = rows.next()? {
            let id =
                crate::native_agent::parse_session(row.get_ref(0)?.as_str()?, "rig_sessions.id")?;
            sessions.push(schema::SessionInfo::new(
                id,
                PathBuf::from(row.get::<_, String>(1)?),
            ));
        }
        let next = if sessions.len() > 100 {
            sessions.truncate(100);
            sessions
                .last()
                .map(|info| schema::SessionListCursor::new(info.session_id.0.as_ref()))
        } else {
            None
        };
        let response = schema::ListSessionsResponse::new(sessions).next_cursor(next);
        Ok(Some(response))
    }

    // The ID identifies a native session, but the profile still authorizes each lookup.
    pub fn messages(&self, id: &SessionId) -> Result<Vec<SessionUpdate>> {
        let database = self.database.lock()?;
        let mut query = database.prepare(
            "SELECT m.body FROM rig_messages m JOIN rig_sessions s ON s.id=m.session
                      WHERE m.session=? AND s.scope=? ORDER BY m.position",
        )?;
        query
            .query_map(params![id.0.as_ref(), self.scope], |row| {
                row.get::<_, String>(0)
            })?
            .map(|row| Ok(serde_json::from_str(&row?)?))
            .collect()
    }

    pub fn receipt(&self, id: &SessionId, key: &IdempotencyKey) -> Result<Option<String>> {
        Ok(self
            .database
            .lock()?
            .query_row(
                "SELECT m.id FROM rig_messages m JOIN rig_sessions s ON s.id=m.session
                 WHERE m.session=? AND m.submission=? AND s.scope=?",
                params![id.0.as_ref(), key.as_str(), self.scope],
                |row| row.get(0),
            )
            .optional()?)
    }
    pub fn accept(
        &self,
        session: &SessionId,
        message: MessageId,
        key: Option<&IdempotencyKey>,
        update: &SessionUpdate,
    ) -> Result<()> {
        let mut database = self.database.lock()?;
        let tx = database.transaction()?;
        let changed = tx.execute(
            "UPDATE rig_sessions SET sequence=sequence+1,active_message=?
       WHERE id=? AND scope=? AND active_message IS NULL",
            params![message.to_string(), session.0.as_ref(), self.scope],
        )?;
        ensure!(changed == 1, "cannot accept turn");
        tx.execute(
            "INSERT INTO rig_messages(id,session,submission,body,position,role)
       SELECT ?,id,?,?,sequence,'user_message' FROM rig_sessions WHERE id=?",
            params![
                message.to_string(),
                key.map(IdempotencyKey::as_str),
                serde_json::to_string(update)?,
                session.0.as_ref()
            ],
        )?;
        tx.execute(
            "INSERT INTO rig_turns(message,status) VALUES (?,'running')",
            [message.to_string()],
        )?;
        tx.commit()?;
        Ok(())
    }

    pub fn finish(
        &self,
        session: &SessionId,
        message: MessageId,
        terminal: Terminal<'_>,
    ) -> Result<()> {
        let mut database = self.database.lock()?;
        let tx = database.transaction()?;
        let id = session.0.as_ref();
        let active = message.to_string();
        let answer = terminal.answer.map(|(id, _)| id.to_string());
        ensure!(
            tx.execute(
                "UPDATE rig_sessions SET sequence=sequence+?,active_message=NULL
        WHERE id=? AND scope=? AND active_message=?",
                params![answer.is_some(), id, self.scope, active]
            )? == 1,
            "stale completion"
        );
        if let Some((_, update)) = terminal.answer {
            tx.execute(
                "INSERT INTO rig_messages(id,session,body,position,role)
         SELECT ?,id,?,sequence,'agent_message' FROM rig_sessions WHERE id=?",
                params![answer, serde_json::to_string(update)?, id],
            )?;
        }
        let changed = tx.execute(
            "UPDATE rig_turns SET status=?,disposition=?,answer=?,usage=coalesce(?,usage)
       WHERE message=? AND status='running'",
            params![
                terminal.status,
                terminal.disposition,
                answer,
                terminal.usage.map(serde_json::to_string).transpose()?,
                active
            ],
        )?;
        ensure!(changed == 1, "inactive turn");
        if let Some(checkpoint) = terminal.checkpoint {
            let changed = tx.execute(
                "INSERT OR REPLACE INTO \
                 rig_checkpoints(session,message,source_end,model_id,revision,summary)
         SELECT id,?1,?2,model_id,revision,?3 FROM rig_sessions
         WHERE id=?4 AND model_id=?5 AND revision=?6
           AND ?2 < (SELECT position FROM rig_messages WHERE id=?1)",
                params![
                    active,
                    i64::try_from(checkpoint.source_end)?,
                    checkpoint.summary,
                    id,
                    checkpoint.scope.model.to_string(),
                    checkpoint.scope.revision
                ],
            )?;
            ensure!(changed == 1, "checkpoint scope mismatch");
        }
        tx.commit()?;
        Ok(())
    }

    pub fn checkpoint(&self, id: &SessionId) -> Result<Option<CompactionCheckpoint>> {
        let row = self
            .database
            .lock()?
            .query_row(
                "SELECT c.model_id,c.revision,c.source_end,c.summary FROM rig_checkpoints c
      JOIN rig_sessions s ON s.id=c.session AND s.model_id=c.model_id AND s.revision=c.revision
      JOIN rig_messages m ON m.id=c.message AND m.session=c.session
      JOIN rig_turns t ON t.message=m.id AND t.status='completed'
      WHERE s.id=? AND s.scope=? AND c.source_end<m.position",
                params![id.0.as_ref(), self.scope],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get(1)?,
                        row.get::<_, i64>(2)?,
                        row.get(3)?,
                    ))
                },
            )
            .optional()?;
        row.map(|(model, revision, source_end, summary)| {
            Ok(CompactionCheckpoint {
                scope: crate::compaction::Scope {
                    model: LanguageModelId::parse(&model, "model_id")?,
                    revision,
                },
                source_end: usize::try_from(source_end)?,
                summary,
            })
        })
        .transpose()
    }

    pub fn last_status(&self, id: &SessionId) -> Result<Option<(String, Option<String>)>> {
        Ok(self
            .database
            .lock()?
            .query_row(
                "SELECT t.status,CASE WHEN EXISTS(
         SELECT 1 FROM rig_effects e WHERE e.message=t.message AND e.receipt IS NULL)
         THEN 'unresolved_effect' ELSE t.disposition END
       FROM rig_turns t JOIN rig_messages m ON m.id=t.message JOIN rig_sessions s ON s.id=m.session
       WHERE s.id=? AND s.scope=? ORDER BY m.position DESC LIMIT 1",
                params![id.0.as_ref(), self.scope],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?)
    }
}

pub(super) struct Terminal<'a> {
    pub status: &'static str,
    pub disposition: &'a str,
    pub answer: Option<(MessageId, &'a SessionUpdate)>,
    pub usage: Option<&'a TurnUsage>,
    pub checkpoint: Option<&'a CompactionCheckpoint>,
}

/// No lock survives a callback. An absent acknowledgement is not proof that
/// the remote owner failed to commit its effect.
pub(super) struct Journal {
    pub db: ScopedDb,
    pub session: SessionId,
    pub message: MessageId,
}
impl Journal {
    pub fn begin(&self, kind: &str) -> Result<protocol::OperationId> {
        use protocol::RandomId;
        let id = protocol::OperationId::random();
        ensure!(
            self.db.database.lock()?.execute(
                "INSERT INTO rig_effects(id,message,kind)
      SELECT ?,active_message,? FROM rig_sessions WHERE id=? AND scope=? AND active_message=?",
                params![
                    id.to_string(),
                    kind,
                    self.session.0.as_ref(),
                    self.db.scope,
                    self.message.to_string()
                ]
            )? == 1,
            "inactive effect"
        );
        Ok(id)
    }
    pub fn acknowledge(&self, id: protocol::OperationId, receipt: impl ToString) -> Result<()> {
        let changed = self.db.database.lock()?.execute(
            "UPDATE rig_effects SET receipt=? WHERE id=? AND message=? AND receipt IS NULL
       AND EXISTS(SELECT 1 FROM rig_sessions WHERE id=? AND scope=? AND \
             active_message=rig_effects.message)",
            params![
                receipt.to_string(),
                id.to_string(),
                self.message.to_string(),
                self.session.0.as_ref(),
                self.db.scope
            ],
        )?;
        ensure!(changed == 1, "stale receipt");
        Ok(())
    }
    pub fn usage(&self, report: &rig::completion::Usage) -> Result<()> {
        let database = self.db.database.lock()?;
        let prior: Option<String> = database.query_row(
            "SELECT usage FROM rig_turns t JOIN rig_sessions s ON s.active_message=t.message
      WHERE s.id=? AND s.scope=? AND t.message=? AND t.status='running'",
            params![
                self.session.0.as_ref(),
                self.db.scope,
                self.message.to_string()
            ],
            |row| row.get(0),
        )?;
        let mut usage: TurnUsage = prior
            .map(|json| serde_json::from_str(&json))
            .transpose()?
            .unwrap_or_default();
        usage.record(report);
        database.execute(
            "UPDATE rig_turns SET usage=? WHERE message=?",
            params![serde_json::to_string(&usage)?, self.message.to_string()],
        )?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use protocol::RandomId;

    use super::*;
    use crate::thread_store::ThreadStore;

    fn prompt(id: MessageId) -> SessionUpdate {
        SessionUpdate::UserMessage(
            schema::UserMessage::new(id.to_string()).content(vec!["accepted".into()]),
        )
    }

    #[test]
    fn unsupported_private_files_are_never_adopted() -> Result<()> {
        for sql in [
            "CREATE TABLE workspace_meta(key TEXT)",
            "PRAGMA user_version=24",
            "CREATE TABLE rig_sessions(id TEXT PRIMARY KEY,scope TEXT,cwd TEXT)",
        ] {
            let database = Connection::open_in_memory()?;
            database.execute_batch(sql)?;
            assert!(Database::open(database).is_err());
        }
        Ok(())
    }

    #[test]
    fn upgrade_preserves_order_and_receipts_and_can_restore_a_verified_copy() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("private.sqlite");
        let backup = dir.path().join("verified.sqlite");
        let session =
            agent_client_protocol::v2::schema::SessionId::new(protocol::new_native_session_id());
        let first = MessageId::random();
        let second = MessageId::random();
        let third = MessageId::random();
        let model = LanguageModelId::from_provider(
            protocol::LanguageModelProviderId::from_config(
                "a",
                "openai",
                "chat",
                "https://example.org",
            ),
            "model",
        );
        let old = Connection::open(&path)?;
        old.execute_batch(
            "CREATE TABLE rig_sessions(id TEXT PRIMARY KEY,scope TEXT NOT NULL,cwd TEXT NOT \
             NULL,model_id TEXT);
      CREATE TABLE rig_messages(id TEXT PRIMARY KEY,session TEXT NOT NULL REFERENCES \
             rig_sessions(id),submission TEXT,body TEXT NOT NULL,UNIQUE(session,submission));",
        )?;
        old.execute(
            "INSERT INTO rig_sessions VALUES (?,'review','/',?)",
            params![session.to_string(), model.to_string()],
        )?;
        let answer = SessionUpdate::AgentMessage(
            schema::AgentMessage::new(second.to_string()).content(vec!["answer".into()]),
        );
        let updates = [prompt(first), answer, prompt(third)];
        for ((id, key), update) in [(first, Some("one")), (second, None), (third, Some("two"))]
            .into_iter()
            .zip(&updates)
        {
            old.execute(
                "INSERT INTO rig_messages VALUES (?,?,?,?)",
                params![
                    id.to_string(),
                    session.to_string(),
                    key,
                    serde_json::to_string(update)?
                ],
            )?;
        }
        drop(old);
        std::fs::copy(&path, &backup)?;
        let original = std::fs::read(&backup)?;
        assert_eq!(
            Connection::open(&backup)?
                .query_row("PRAGMA integrity_check", [], |r| r.get::<_, String>(0))?,
            "ok"
        );
        for _ in 0..2 {
            let store = ThreadStore::new(Connection::open(&path)?, "review".into())?;
            assert_eq!(
                store.selection(&session, Path::new("/"))?.unwrap().0,
                Some(model)
            );
            assert!(store.selection(&session, Path::new("/other"))?.is_none());
            assert_eq!(
                serde_json::to_value(store.messages(&session)?)?,
                serde_json::to_value(&updates)?
            );
            assert_eq!(
                store.receipt(&session, &IdempotencyKey::new("one")?)?,
                Some(first.to_string())
            );
            assert_eq!(
                store.receipt(&session, &IdempotencyKey::new("two")?)?,
                Some(third.to_string())
            );
            assert!(store.reason(&session)?.is_none());
            let db = Connection::open(&path)?;
            assert_eq!(
                db.query_row(
                    "SELECT count(*) FROM rig_turns WHERE status='unknown' AND usage IS NULL",
                    [],
                    |r| r.get::<_, i64>(0)
                )?,
                2
            );
        }
        std::fs::copy(&backup, &path)?;
        assert_eq!(std::fs::read(&path)?, original);
        let old = Connection::open(&path)?;
        old.execute(
            "UPDATE rig_messages SET body='invalid' WHERE submission='two'",
            [],
        )?;
        drop(old);
        let damaged = std::fs::read(&path)?;
        assert!(ThreadStore::new(Connection::open(&path)?, "review".into()).is_err());
        assert_eq!(std::fs::read(&path)?, damaged);
        Ok(())
    }

    #[test]
    fn crash_boundaries_preserve_acceptance_and_terminal_identity() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("private.sqlite");
        let open = || ThreadStore::new(Connection::open(&path)?, "scope".into());
        let session =
            agent_client_protocol::v2::schema::SessionId::new(protocol::new_native_session_id());
        let first = MessageId::random();
        let next = MessageId::random();
        let answer = MessageId::random();
        let key = IdempotencyKey::new("one")?;
        let store = open()?;
        store.create(&session, Path::new("/"), None)?;
        let inject = Connection::open(&path)?;
        inject.execute_batch(
            "CREATE TRIGGER reject_turn BEFORE INSERT ON rig_turns BEGIN SELECT \
             RAISE(ABORT,'stop'); END;",
        )?;
        assert!(
            store
                .append(&session, first, Some(&key), &prompt(first))
                .is_err()
        );
        inject.execute_batch("DROP TRIGGER reject_turn")?;
        drop(store);
        for _ in 0..2 {
            let store = open()?;
            assert!(store.receipt(&session, &key)?.is_none());
            assert!(store.messages(&session)?.is_empty());
        }
        let store = open()?;
        store.append(&session, first, Some(&key), &prompt(first))?;
        drop(store);
        for _ in 0..2 {
            let store = open()?;
            assert_eq!(store.receipt(&session, &key)?, Some(first.to_string()));
            assert_eq!(store.messages(&session)?.len(), 1);
            assert!(matches!(
                store.reason(&session)?,
                Some(schema::StopReason::Error(_))
            ));
        }
        let store = open()?;
        store.append(&session, next, None, &prompt(next))?;
        let update = SessionUpdate::AgentMessage(
            schema::AgentMessage::new(answer.to_string()).content(vec!["answer".into()]),
        );
        let mut usage = TurnUsage::default();
        usage.record(&rig::completion::Usage::new().total_tokens(11));
        assert!(
            store
                .complete(&session, first, answer, &update, &usage, None)
                .is_err()
        );
        inject.execute_batch(
            "CREATE TRIGGER reject_terminal BEFORE UPDATE OF status ON rig_turns BEGIN SELECT \
             RAISE(ABORT,'stop'); END;",
        )?;
        assert!(
            store
                .complete(&session, next, answer, &update, &usage, None)
                .is_err()
        );
        assert_eq!(store.messages(&session)?.len(), 2);
        inject.execute_batch("DROP TRIGGER reject_terminal")?;
        store.complete(&session, next, answer, &update, &usage, None)?;
        drop(store);
        for _ in 0..2 {
            let store = open()?;
            assert_eq!(store.messages(&session)?.len(), 3);
            assert!(matches!(
                store.reason(&session)?,
                Some(schema::StopReason::EndTurn)
            ));
            assert_eq!(
                inject.query_row(
                    "SELECT json_extract(usage,'$.totals.tokens.total_tokens') FROM rig_turns \
                     WHERE answer=?",
                    [answer.to_string()],
                    |r| r.get::<_, i64>(0)
                )?,
                11
            );
            assert!(
                store
                    .complete(&session, next, answer, &update, &usage, None)
                    .is_err()
            );
        }
        Ok(())
    }
}
