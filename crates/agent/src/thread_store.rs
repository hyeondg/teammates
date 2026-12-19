//! One private database per endpoint. Only accepted text and idempotency keys
//! survive a restart. Raw provider traffic and tool results stay transient.
use agent_client_protocol::v2::schema::{self, IdempotencyKey, SessionUpdate};
use anyhow::{Result, ensure};
use protocol::{MessageId, RigSessionId};
use rusqlite::{Connection, OptionalExtension, params};
use std::path::PathBuf;

/// Private ACP endpoint schema. The workspace database must never contain these tables.
pub const SESSION_SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS rig_sessions (
    id TEXT PRIMARY KEY,
    scope TEXT NOT NULL,
    cwd TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS rig_messages (
    id TEXT PRIMARY KEY,
    session TEXT NOT NULL REFERENCES rig_sessions(id),
    submission TEXT,
    body TEXT NOT NULL,
    UNIQUE(session, submission)
);";

pub(super) struct ThreadStore {
    database: Connection,
    scope: String,
}

impl ThreadStore {
    pub fn new(database: Connection, scope: String) -> Result<Self> {
        let foreign: bool = database.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table'
          AND name NOT IN ('rig_sessions','rig_messages'))",
            [],
            |row| row.get(0),
        )?;
        ensure!(!foreign, "Use a separate Rig session database");
        database.pragma_update(None, "foreign_keys", true)?;
        database.execute_batch(SESSION_SCHEMA)?;

        Ok(Self { database, scope })
    }

    pub fn create(&self, id: RigSessionId, cwd: &std::path::Path) -> Result<()> {
        self.database.execute(
            "INSERT INTO rig_sessions VALUES (?,?,?)",
            params![id.to_string(), self.scope, cwd.to_string_lossy()],
        )?;
        Ok(())
    }

    pub fn contains(&self, id: RigSessionId, cwd: &std::path::Path) -> Result<bool> {
        let exists: bool = self.database.query_row(
            "SELECT EXISTS(SELECT 1 FROM rig_sessions WHERE id=? AND scope=? AND cwd=?)",
            params![id.to_string(), self.scope, cwd.to_string_lossy()],
            |row| row.get(0),
        )?;
        Ok(exists)
    }

    pub fn list(
        &self,
        request: schema::ListSessionsRequest,
    ) -> Result<Option<schema::ListSessionsResponse>> {
        let cwd = request.cwd.map(|path| path.0.to_string_lossy().to_string());
        let before = if let Some(cursor) = request.cursor {
            let row: Option<i64> = self
                .database
                .query_row(
                    "SELECT rowid FROM rig_sessions
                 WHERE scope=?1 AND (?2 IS NULL OR cwd=?2) AND id=?3",
                    params![self.scope, cwd, cursor.0.as_ref()],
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
        let mut query = self.database.prepare(
            "SELECT id,cwd FROM rig_sessions WHERE scope=?1 AND (?2 IS NULL OR cwd=?2)
             AND rowid<?3 ORDER BY rowid DESC LIMIT 101",
        )?;
        let mut sessions = query
            .query_map(params![self.scope, cwd, before], |row| {
                Ok(schema::SessionInfo::new(
                    row.get::<_, String>(0)?,
                    PathBuf::from(row.get::<_, String>(1)?),
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let next = if sessions.len() > 100 {
            sessions.truncate(100);
            sessions
                .last()
                .map(|info| schema::SessionListCursor::new(info.session_id.to_string()))
        } else {
            None
        };
        let response = schema::ListSessionsResponse::new(sessions).next_cursor(next);
        Ok(Some(response))
    }

    pub fn messages(&self, id: RigSessionId) -> Result<Vec<SessionUpdate>> {
        let mut query = self
            .database
            .prepare("SELECT body FROM rig_messages WHERE session=? ORDER BY rowid")?;
        query
            .query_map([id.to_string()], |row| row.get::<_, String>(0))?
            .map(|row| Ok(serde_json::from_str(&row?)?))
            .collect()
    }

    pub fn append(
        &self,
        id: RigSessionId,
        message: MessageId,
        key: Option<&IdempotencyKey>,
        update: &SessionUpdate,
    ) -> Result<()> {
        self.database.execute(
            "INSERT INTO rig_messages(id,session,submission,body) VALUES(?,?,?,?)",
            params![
                message.to_string(),
                id.to_string(),
                key.map(IdempotencyKey::as_str),
                serde_json::to_string(update)?
            ],
        )?;
        Ok(())
    }

    pub fn receipt(&self, id: RigSessionId, key: &IdempotencyKey) -> Result<Option<String>> {
        Ok(self
            .database
            .query_row(
                "SELECT id FROM rig_messages WHERE session=? AND submission=?",
                params![id.to_string(), key.as_str()],
                |row| row.get(0),
            )
            .optional()?)
    }
}
