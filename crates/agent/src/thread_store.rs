//! One private database per endpoint. Only accepted text and idempotency keys
//! survive a restart. Raw provider traffic and tool results stay transient.
use agent_client_protocol::v2::schema::{self, IdempotencyKey, SessionUpdate};
use anyhow::{Result, ensure};
use protocol::{LanguageModelId, MessageId, SessionId};
use rusqlite::{Connection, OptionalExtension, params};
use std::path::PathBuf;

/// Private ACP endpoint schema. The workspace database must never contain these tables.
pub const SESSION_SCHEMA: &str = "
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
);";

pub(super) struct SavedSelection(pub Option<LanguageModelId>);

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
    database
      .prepare("SELECT model_id FROM rig_sessions LIMIT 0")
      .map_err(|_| {
        anyhow::anyhow!(
          "incompatible Rig session database, use a new database or apply migration 022 offline"
        )
      })?;

    Ok(Self { database, scope })
  }

  pub fn create(
    &self,
    id: SessionId,
    cwd: &std::path::Path,
    model: Option<LanguageModelId>,
  ) -> Result<()> {
    self.database.execute(
      "INSERT INTO rig_sessions (id,scope,cwd,model_id) VALUES (?,?,?,?)",
      params![
        id.to_string(),
        self.scope,
        cwd.to_string_lossy(),
        model.map(|m| m.to_string())
      ],
    )?;
    Ok(())
  }

  /// An absent row is out of scope. A NULL selection still permits replay.
  pub fn selection(&self, id: SessionId, cwd: &std::path::Path) -> Result<Option<SavedSelection>> {
    let row: Option<Option<String>> = self
      .database
      .query_row(
        "SELECT model_id FROM rig_sessions WHERE id=? AND scope=? AND cwd=?",
        params![id.to_string(), self.scope, cwd.to_string_lossy()],
        |row| row.get(0),
      )
      .optional()?;
    row
      .map(|value| {
        Ok(SavedSelection(
          value
            .as_deref()
            .map(|value| LanguageModelId::parse(value, "model_id"))
            .transpose()?,
        ))
      })
      .transpose()
  }

  pub fn select(&self, id: SessionId, model: LanguageModelId) -> Result<()> {
    let changed = self.database.execute(
      "UPDATE rig_sessions SET model_id=? WHERE id=? AND scope=?",
      params![model.to_string(), id.to_string(), self.scope],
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

  // A SessionId identifies a record only within its issuing store. Scope
  // every lookup, including reads made after the ACP resume check.
  pub fn messages(&self, id: SessionId) -> Result<Vec<SessionUpdate>> {
    let mut query = self.database.prepare(
      "SELECT m.body FROM rig_messages m JOIN rig_sessions s ON s.id=m.session
                      WHERE m.session=? AND s.scope=? ORDER BY m.rowid",
    )?;
    query
      .query_map(params![id.to_string(), self.scope], |row| {
        row.get::<_, String>(0)
      })?
      .map(|row| Ok(serde_json::from_str(&row?)?))
      .collect()
  }

  pub fn append(
    &self,
    id: SessionId,
    message: MessageId,
    key: Option<&IdempotencyKey>,
    update: &SessionUpdate,
  ) -> Result<()> {
    let inserted = self.database.execute(
      "INSERT INTO rig_messages(id,session,submission,body)
             SELECT ?1,id,?3,?4 FROM rig_sessions WHERE id=?2 AND scope=?5",
      params![
        message.to_string(),
        id.to_string(),
        key.map(IdempotencyKey::as_str),
        serde_json::to_string(update)?,
        self.scope
      ],
    )?;
    ensure!(inserted == 1, "unknown session in this scope");
    Ok(())
  }

  pub fn receipt(&self, id: SessionId, key: &IdempotencyKey) -> Result<Option<String>> {
    Ok(
      self
        .database
        .query_row(
          "SELECT m.id FROM rig_messages m JOIN rig_sessions s ON s.id=m.session
                 WHERE m.session=? AND m.submission=? AND s.scope=?",
          params![id.to_string(), key.as_str(), self.scope],
          |row| row.get(0),
        )
        .optional()?,
    )
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use protocol::RandomId;
  use std::path::Path;

  #[test]
  fn offline_migration_preserves_sessions_without_guessing_model_identity() -> Result<()> {
    let database = Connection::open_in_memory()?;
    let session = SessionId::random();
    database.execute_batch(
      "CREATE TABLE rig_sessions(id TEXT PRIMARY KEY, scope TEXT NOT NULL, cwd TEXT NOT NULL);",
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
        .selection(session, Path::new("/"))?
        .unwrap()
        .0
        .is_none()
    );
    Ok(())
  }

  #[test]
  fn session_id_alone_cannot_open_another_profiles_transcript() -> Result<()> {
    let store = ThreadStore::new(Connection::open_in_memory()?, "first".into())?;
    let session = SessionId::random();
    let cwd = Path::new("/project");
    store.create(session, cwd, None)?;
    assert!(store.selection(session, cwd)?.is_some());
    assert!(store.selection(session, Path::new("/other"))?.is_none());
    let key = IdempotencyKey::new("submission")?;
    let message = MessageId::random();
    let update = SessionUpdate::UserMessage(
      schema::UserMessage::new(message.to_string()).content(vec!["private".into()]),
    );
    store.append(session, message, Some(&key), &update)?;
    assert_eq!(store.receipt(session, &key)?, Some(message.to_string()));
    let other = ThreadStore::new(store.database, "second".into())?;
    assert!(other.selection(session, cwd)?.is_none());
    let provider = protocol::LanguageModelProviderId::from_config(
      "review",
      "openai/openai",
      "chat",
      "https://example.org",
    );
    assert!(
      other
        .select(session, LanguageModelId::from_provider(provider, "example"))
        .is_err()
    );
    assert!(other.messages(session)?.is_empty());
    assert!(other.receipt(session, &key)?.is_none());
    assert!(
      other
        .append(session, MessageId::random(), None, &update)
        .is_err()
    );
    Ok(())
  }
}
