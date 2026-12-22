//! Local durable storage. The caller must hold the database's external owner
//! lock before automation startup and reconciliation. No method performs
//! agent calls or applies file/editor changes.

mod archive;
pub use archive::Archive;
mod fork;
pub use fork::{StagedFork, insert_publication};
pub mod github;
mod records;
pub use records::{CaptureInput, CapturedDocument, Event, Proposal, Run, RunSummary};
pub mod schedule;
pub mod task;

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, anyhow, bail, ensure};
use protocol::{
    DocumentId, Identifier, MAX_BUFFER_BYTES, MAX_FRAME_BYTES, ProjectPath, RandomId, RunId,
    SnapshotId, ThreadId, Version,
};
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use serde_json::{Value, json};

/// Workspace and owner tables share a transaction, so both layouts must match.
pub const OWNER_SCHEMA: i64 = 13;
const REQUEST_MANIFEST_VERSION: u32 = 3;

// Persist only values that can subsequently be returned over the JSONL channel.
// Leave room for the response envelope and request ID.
const MAX_STORED_RESULT_BYTES: usize = MAX_FRAME_BYTES - 1024;

pub struct Store {
    connection: Connection,
    root: PathBuf,
}

impl Store {
    /// Opens a database bound to one canonical project root and reconciles
    /// unfinished work. Requires the service's external owner lock.
    #[cfg(test)]
    fn open(db: &Path, root: &Path) -> Result<Self> {
        let mut store = Self::migrate(db, root)?;
        store.reconcile_startup()?;
        Ok(store)
    }

    /// Open an already enrolled workspace under the caller's exclusive automation lock.
    pub fn open_automation(db: &Path, root: &Path, workspace: &str, replica: &str) -> Result<Self> {
        let connection =
            Connection::open_with_flags(db, rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE)?;
        connection.busy_timeout(Duration::from_secs(3))?;
        connection.execute_batch(
            "PRAGMA foreign_keys=ON; PRAGMA recursive_triggers=ON; PRAGMA synchronous=FULL;",
        )?;
        let version: i64 = connection.pragma_query_value(None, "user_version", |row| row.get(0))?;
        ensure!(
            version == OWNER_SCHEMA,
            "unsupported automation schema {version}"
        );
        let matches: bool = connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM workspace_state WHERE workspace_id=?1
             AND (SELECT value FROM workspace_meta WHERE key='schema_version')=?4
             AND (SELECT value FROM workspace_meta WHERE key='replica_id')=?2
             AND (SELECT value FROM metadata WHERE key='project_root')=?3)",
            params![
                workspace,
                replica,
                path_text(root)?,
                protocol::WORKSPACE_SCHEMA
            ],
            |row| row.get(0),
        )?;
        ensure!(
            matches,
            "workspace_mismatch: provider and automation database disagree"
        );
        let mut store = Self {
            connection,
            root: root.to_owned(),
        };
        store.reconcile_startup()?;
        Ok(store)
    }

    /// Initialize shared storage without taking ownership of any agent jobs.
    pub fn initialize_workspace(db: &Path, root: &Path) -> Result<()> {
        Self::migrate(db, root).map(drop)
    }

    /// Open workspace and access-control storage.
    pub fn open_workspace(db: &Path, root: &Path) -> Result<Self> {
        Self::migrate(db, root)
    }

    fn migrate(db: &Path, root: &Path) -> Result<Self> {
        if !db.is_absolute() {
            bail!("invalid_params: database path must be absolute");
        }
        let root = fs::canonicalize(root).context("invalid_params: project root is unavailable")?;
        if !root.is_dir() {
            bail!("invalid_params: project root must be a directory");
        }
        let root_text = path_text(&root)?;
        if let Some(parent) = db.parent() {
            fs::create_dir_all(parent).context("storage: could not create database directory")?;
        }
        let mut connection = Connection::open(db).context("storage: could not open database")?;
        connection.busy_timeout(Duration::from_secs(3))?;
        // Reject incompatible workspaces before migrations make the database
        // unreadable by the binary that created it.
        let has_workspace: bool = connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND \
             name='workspace_meta')",
            [],
            |row| row.get(0),
        )?;
        if has_workspace {
            let schema: String = connection.query_row(
                "SELECT value FROM workspace_meta WHERE key='schema_version'",
                [],
                |row| row.get(0),
            )?;
            ensure!(
                schema == protocol::WORKSPACE_SCHEMA,
                "unsupported_format: incompatible workspace schema {schema}. Retain the original \
                 database and open a new one"
            );
        }
        let version: i64 = connection.query_row("PRAGMA user_version", [], |r| r.get(0))?;
        ensure!(
            version == 0 || version == OWNER_SCHEMA,
            "storage: unsupported database schema version {version}"
        );
        connection.execute_batch(
            "PRAGMA foreign_keys=ON; PRAGMA recursive_triggers=ON; PRAGMA journal_mode=WAL; \
             PRAGMA synchronous=FULL;",
        )?;
        if version == 0 {
            let existing: i64 = connection.query_row(
                "SELECT count(*) FROM sqlite_master WHERE type='table' AND name NOT LIKE \
                 'sqlite_%'",
                [],
                |r| r.get(0),
            )?;
            if existing != 0 {
                bail!("storage: refusing to initialize an unrecognized existing database");
            }
            connection.execute_batch(include_str!("../../../migrations/018_store.sql"))?;
        }
        {
            let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let saved: Option<String> = tx
                .query_row(
                    "SELECT value FROM metadata WHERE key='project_root'",
                    [],
                    |r| r.get(0),
                )
                .optional()?;
            match saved {
                Some(saved) if saved != root_text => {
                    bail!("root_mismatch: database belongs to {saved}, not {root_text}");
                }
                Some(_) => {}
                None => {
                    tx.execute(
                        "INSERT INTO metadata(key,value) VALUES ('project_root',?)",
                        [&root_text],
                    )?;
                }
            }
            tx.commit()?;
        }
        Ok(Self { connection, root })
    }

    pub fn list_runs(&self) -> Result<Vec<RunSummary>> {
        let mut statement = self.connection.prepare(
            "SELECT id,agent_id,status,created_at FROM runs r
       WHERE NOT EXISTS(SELECT 1 FROM task_runs t WHERE t.run_id=r.id)
       ORDER BY (SELECT MAX(sequence) FROM events WHERE run_id=r.id) DESC, r.rowid DESC",
        )?;
        let mut rows = statement.query([])?;
        let mut summaries = Vec::new();
        while let Some(row) = rows.next()? {
            summaries.push(RunSummary {
                id: RunId::parse(row.get_ref(0)?.as_str()?, "run_id")?,
                execution_label: row.get::<_, String>(1)?.try_into()?,
                status: row.get(2)?,
                created_at: row.get(3)?,
            });
        }
        Ok(summaries)
    }

    pub fn events(&self, run: &RunId) -> Result<Vec<Event>> {
        self.get_run(run)?;
        let mut statement = self.connection.prepare(
            "SELECT e.sequence,e.id,e.run_id,e.kind,b.bytes,e.created_at FROM events e JOIN blobs \
             b ON b.hash=e.payload_hash WHERE e.run_id=? ORDER BY e.sequence",
        )?;
        let rows = statement
            .query_map([run.to_string()], event_row)?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        rows.into_iter().map(decode_event).collect()
    }

    /// Complete, oldest-first replay with count and encoded-size bounds. Unlike
    /// the UI resume window, an event payload is never silently truncated.
    pub fn event_page(
        &self,
        run: &RunId,
        after: &str,
        limit: usize,
        conversation_only: bool,
    ) -> Result<Value> {
        self.get_run(run)?;
        let after: i64 = after
            .parse()
            .context("invalid_params: after_sequence must be an integer string")?;
        if after < 0 {
            bail!("invalid_params: after_sequence must not be negative");
        }
        let limit = limit.clamp(1, 100);
        let mut statement = self.connection.prepare(
            "SELECT e.sequence,e.id,e.run_id,e.kind,b.bytes,e.created_at FROM events e JOIN blobs \
             b ON b.hash=e.payload_hash WHERE e.run_id=? AND e.sequence>? AND (?=0 OR e.kind IN \
             ('run.started','run.completed','tool.called','tool.result','proposal.created','run.\
             failed','run.cancelled','run.interrupted')) ORDER BY e.sequence LIMIT ?",
        )?;
        let rows = statement
            .query_map(
                params![
                    run.to_string(),
                    after,
                    conversation_only,
                    (limit + 1) as i64
                ],
                event_row,
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let mut events = Vec::new();
        let mut bytes = 0;
        let mut done = true;
        for row in rows {
            let event = decode_event(row)?;
            let size = serde_json::to_vec(&event)?.len();
            if size > MAX_FRAME_BYTES - 4096 {
                bail!("result_too_large: a stored event exceeds the replay frame limit");
            }
            if events.len() == limit || bytes + size > MAX_FRAME_BYTES - 4096 {
                done = false;
                break;
            }
            bytes += size;
            events.push(event);
        }
        let next = events
            .last()
            .map(|e| e.sequence.clone())
            .unwrap_or_else(|| after.to_string());
        Ok(json!({"events":events,"next_sequence":next,"done":done}))
    }

    fn capture_in(
        tx: &Transaction<'_>,
        root: &Path,
        snapshot: &CapturedDocument,
    ) -> Result<protocol::EventId> {
        validate_path(root, snapshot.path())?;
        put_blob_with_hash(
            tx,
            snapshot.text().as_bytes(),
            snapshot.content_hash().as_str(),
        )?;
        let event_id = protocol::EventId::random();
        append_event(
            tx,
            &event_id.to_string(),
            snapshot.run_id(),
            "buffer.captured",
            &snapshot_metadata(snapshot, json!({})),
            &[],
        )?;
        tx.execute(
            "INSERT INTO snapshots VALUES (?,?,?,?,?,?)",
            params![
                snapshot.id().to_string(),
                snapshot.run_id().to_string(),
                snapshot.path().as_str(),
                snapshot.content_hash().as_str(),
                event_id.to_string(),
                now()
            ],
        )?;
        tx.execute(
            "INSERT INTO snapshot_sources VALUES (?,?,?,?)",
            params![
                snapshot.id().to_string(),
                snapshot.source().uuid.to_string(),
                snapshot.source().version.thread_id.to_string(),
                protocol::encode_frontiers(&snapshot.source().version.frontiers)
            ],
        )?;
        Ok(event_id)
    }

    /// Loads the original capture by snapshot ID without consulting the live buffer or disk.
    pub fn captured_document(&self, id: &SnapshotId) -> Result<CapturedDocument> {
        load_snapshot(&self.connection, id)
    }

    /// Allocate ownership before capture. Deferred foreign keys require the complete
    /// run, capture and causal links to exist together at commit.
    fn admit_run(tx: &Transaction<'_>, root: &Path, input: task::TaskInput<'_>) -> Result<Run> {
        let task::TaskInput {
            capture,
            execution_label,
            prompt,
            context,
        } = input;
        validate_text(&prompt, MAX_BUFFER_BYTES, "prompt")?;
        ensure!(
            !prompt.trim().is_empty(),
            "invalid_params: prompt must not be empty"
        );
        let id = RunId::random();
        let snapshot = capture.bind(id)?;
        snapshot.validate_context(context)?;
        let capture_parent = Self::capture_in(tx, root, &snapshot)?;
        let context_bytes = serde_json::to_vec(context)?;
        if context_bytes.len() > 2 * 1024 * 1024 {
            bail!("context_too_large: pinned context exceeds 2 MiB, narrow the selection");
        }
        let context_hash = put_blob(tx, &context_bytes)?;
        let manifest = snapshot_metadata(
            &snapshot,
            json!({
                "schema_version": REQUEST_MANIFEST_VERSION,
                "prompt": prompt,
                "execution_label": execution_label, "actor":context["actor"],
                "scope": "logical input before ACP dispatch",
                "context_hash":context_hash,"context_frontiers":context["frontiers"],"selection":context["selection"]["context"]
            }),
        );
        let manifest_hash = put_blob(tx, &serde_json::to_vec(&manifest)?)?;
        let run = Run {
            id,
            snapshot_id: snapshot.id(),
            prompt,
            execution_label,
            actor: serde_json::from_value(context["actor"].clone())?,
            status: "running".to_owned(),
            generation: "0".to_owned(),
            answer: None,
        };
        let event_id = protocol::EventId::random().to_string();
        tx.execute(
            "INSERT INTO \
             runs(id,snapshot_id,prompt,agent_id,status,generation,request_manifest_hash,\
             started_event_id,last_event_id,created_at) VALUES (?,?,?,?,'running',0,?,?,?,?)",
            params![
                run.id.to_string(),
                run.snapshot_id.to_string(),
                run.prompt,
                run.execution_label.to_string(),
                manifest_hash,
                event_id,
                event_id,
                now()
            ],
        )?;
        append_event(
            tx,
            &event_id,
            run.id,
            "run.started",
            &json!({
                "generation": run.generation, "request_manifest_hash": manifest_hash, "context_hash":context_hash,
                "snapshot_id": snapshot.id(), "prompt": run.prompt,
                "execution_label": run.execution_label, "actor":run.actor
            }),
            &[capture_parent.to_string()],
        )?;
        let pinned = append_event(
            tx,
            &protocol::EventId::random().to_string(),
            run.id,
            "run.context_pinned",
            context,
            &[event_id],
        )?;
        tx.execute(
            "UPDATE runs SET last_event_id=? WHERE id=?",
            params![pinned.id.to_string(), run.id.to_string()],
        )?;
        Ok(run)
    }

    pub fn run_context(&self, id: &RunId) -> Result<Value> {
        let id = id.to_string();
        let (hash, bytes, manifest_hash, manifest): (String, Vec<u8>, String, Vec<u8>) = self
            .connection
            .query_row(
                "SELECT e.payload_hash,b.bytes,r.request_manifest_hash,m.bytes
             FROM events e JOIN blobs b ON b.hash=e.payload_hash
             JOIN runs r ON r.id=e.run_id JOIN blobs m ON m.hash=r.request_manifest_hash
             WHERE e.run_id=? AND e.kind='run.context_pinned'",
                [id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .optional()?
            .context("not_found: missing run context")?;
        ensure!(hash_bytes(&bytes) == hash, "storage: corrupted run context");
        ensure!(
            hash_bytes(&manifest) == manifest_hash,
            "storage: corrupted request manifest"
        );
        let manifest: Value = serde_json::from_slice(&manifest)?;
        ensure!(
            manifest["schema_version"] == REQUEST_MANIFEST_VERSION,
            "storage: unsupported request manifest"
        );
        ensure!(
            manifest["context_hash"] == hash,
            "storage: run context differs from request manifest"
        );
        Ok(serde_json::from_slice(&bytes)?)
    }

    pub fn get_run(&self, id: &RunId) -> Result<Run> {
        load_run(&self.connection, &id.to_string())
    }

    /// Save the completed attempt’s structured output for audit and idempotent retries.
    pub fn complete_run(
        &mut self,
        id: &str,
        generation: &str,
        answer: &str,
        messages: &Value,
    ) -> Result<Run> {
        validate_messages(messages)?;
        validate_text(answer, MAX_FRAME_BYTES, "answer")?;
        let expected = parse_generation(generation)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let current = load_run(&tx, id)?;
        ensure_generation(&current, expected)?;
        if current.status == "completed" {
            let old: Vec<u8> = tx.query_row(
                "SELECT b.bytes FROM runs r JOIN blobs b ON b.hash=r.messages_hash WHERE r.id=?",
                [id],
                |r| r.get(0),
            )?;
            if current.answer.as_deref() == Some(answer)
                && serde_json::from_slice::<Value>(&old)? == *messages
            {
                return Ok(current);
            }
            bail!("invalid_state: a completed run cannot be replaced");
        }
        ensure_running(&current)?;
        let messages_hash = put_blob(&tx, &serde_json::to_vec(messages)?)?;
        task::record_outcome(&tx, &current, task::RequestOutcome::Completed)?;
        let parent = run_last_event(&tx, id)?;
        let event_id = protocol::EventId::random().to_string();
        append_event(
            &tx,
            &event_id,
            current.id,
            "run.completed",
            &json!({
                "generation": generation, "answer": answer, "messages_hash": messages_hash
            }),
            &[parent],
        )?;
        require_cas(tx.execute(
            "UPDATE runs SET status='completed',answer=?,messages_hash=?,last_event_id=? WHERE \
             id=? AND generation=? AND status='running'",
            params![answer, messages_hash, event_id, id, expected],
        )?)?;
        let result = load_run(&tx, id)?;
        validate_result_frame(&result, "completed run")?;
        tx.commit()?;
        Ok(result)
    }

    pub fn fail_run(&mut self, id: &str, generation: &str, message: &str) -> Result<Run> {
        validate_text(message, MAX_BUFFER_BYTES, "failure detail")?;
        let expected = parse_generation(generation)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let current = load_run(&tx, id)?;
        ensure_generation(&current, expected)?;
        if current.status == "failed" {
            return Ok(current);
        }
        ensure_running(&current)?;
        task::cancel_dependents(&tx, id)?;
        let outcome = match message {
            "timeout" | "deadline_exceeded" => task::RequestOutcome::Timeout,
            "cancelled" => task::RequestOutcome::Cancelled,
            _ => task::RequestOutcome::Failed,
        };
        task::record_outcome(&tx, &current, outcome)?;
        let event_id = protocol::EventId::random().to_string();
        append_event(
            &tx,
            &event_id,
            current.id,
            "run.failed",
            &json!({
                "generation": generation, "message": message
            }),
            &[run_last_event(&tx, id)?],
        )?;
        require_cas(tx.execute(
            "UPDATE runs SET status='failed',last_event_id=? WHERE id=? AND generation=? AND \
             status='running'",
            params![event_id, id, expected],
        )?)?;
        let result = load_run(&tx, id)?;
        tx.commit()?;
        Ok(result)
    }

    pub fn cancel_run(&mut self, id: &str) -> Result<Run> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let result = Self::cancel_run_in(&tx, id)?;
        tx.commit()?;
        Ok(result)
    }

    fn cancel_run_in(tx: &Transaction<'_>, id: &str) -> Result<Run> {
        let current = load_run(tx, id)?;
        if current.status == "cancelled" {
            return Ok(current);
        }
        ensure_running(&current)?;
        task::record_outcome(tx, &current, task::RequestOutcome::Cancelled)?;
        let previous = parse_generation(&current.generation)?;
        let next = previous
            .checked_add(1)
            .ok_or_else(|| anyhow!("invalid_state: generation exhausted"))?;
        let event_id = protocol::EventId::random().to_string();
        append_event(
            tx,
            &event_id,
            current.id,
            "run.cancelled",
            &json!({
                "previous_generation": current.generation, "generation": next.to_string()
            }),
            &[run_last_event(tx, id)?],
        )?;
        require_cas(tx.execute(
            "UPDATE runs SET status='cancelled',generation=?,last_event_id=? WHERE id=? AND \
             generation=? AND status='running'",
            params![next, event_id, id, previous],
        )?)?;
        let result = load_run(tx, id)?;
        Ok(result)
    }

    pub fn record_tool_event(
        &mut self,
        id: &str,
        generation: &str,
        kind: &str,
        payload: &Value,
    ) -> Result<Event> {
        ensure!(
            kind != "acp.request_outcome",
            "invalid_params: owner-only outcome"
        );
        ensure!(
            !matches!(kind, "task.offered" | "task.accepted"),
            "invalid_params: handoff events require a task command"
        );
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let result = Self::record_tool_event_in(&tx, id, generation, kind, payload)?;
        tx.commit()?;
        Ok(result)
    }

    fn record_tool_event_in(
        tx: &Transaction<'_>,
        id: &str,
        generation: &str,
        kind: &str,
        payload: &Value,
    ) -> Result<Event> {
        Self::record_event_with_id(
            tx,
            id,
            generation,
            protocol::EventId::random(),
            kind,
            payload,
        )
    }

    // Only store-owned transactions may allocate an ID before constructing the payload.
    fn record_event_with_id(
        tx: &Transaction<'_>,
        id: &str,
        generation: &str,
        event_id: protocol::EventId,
        kind: &str,
        payload: &Value,
    ) -> Result<Event> {
        validate_text(kind, 128, "event kind")?;
        if kind.is_empty() {
            bail!("invalid_params: event kind must not be empty");
        }
        let expected = parse_generation(generation)?;
        let run = load_run(tx, id)?;
        ensure_generation(&run, expected)?;
        ensure_running(&run)?;
        let event = append_event(
            tx,
            &event_id.to_string(),
            run.id,
            kind,
            payload,
            &[run_last_event(tx, id)?],
        )?;
        require_cas(tx.execute(
            "UPDATE runs SET last_event_id=? WHERE id=? AND generation=? AND status='running'",
            params![event.id.to_string(), id, expected],
        )?)?;
        Ok(event)
    }

    #[cfg(test)]
    fn create_proposal(
        &mut self,
        id: &str,
        generation: &str,
        lines: Vec<String>,
        reason: &str,
    ) -> Result<Proposal> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let result = Self::create_proposal_in(&tx, id, generation, lines, reason)?;
        tx.commit()?;
        Ok(result)
    }

    fn create_proposal_in(
        tx: &Transaction<'_>,
        id: &str,
        generation: &str,
        lines: Vec<String>,
        reason: &str,
    ) -> Result<Proposal> {
        validate_lines(&lines)?;
        validate_text(reason, 64 * 1024, "proposal reason")?;
        let expected = parse_generation(generation)?;
        let run = load_run(tx, id)?;
        ensure_generation(&run, expected)?;
        ensure_running(&run)?;
        let proposal_id = protocol::ProposalId::random().to_string();
        let event_id = protocol::EventId::random().to_string();
        let replacement_hash = put_blob(tx, lines.join("\n").as_bytes())?;
        append_event(
            tx,
            &event_id,
            run.id,
            "proposal.created",
            &json!({
                "proposal_id": proposal_id, "base_snapshot_id": run.snapshot_id,
                "replacement_hash": replacement_hash, "reason": reason, "generation": generation
            }),
            &[run_last_event(tx, id)?],
        )?;
        tx.execute(
            "INSERT INTO \
             proposals(id,run_id,run_generation,base_snapshot_id,replacement_hash,reason,status,\
             created_event_id,last_event_id) VALUES (?,?,?,?,?,?,'proposed',?,?)",
            params![
                proposal_id,
                id,
                expected,
                run.snapshot_id.to_string(),
                replacement_hash,
                reason,
                event_id,
                event_id
            ],
        )?;
        require_cas(tx.execute(
            "UPDATE runs SET last_event_id=? WHERE id=? AND generation=? AND status='running'",
            params![event_id, id, expected],
        )?)?;
        let proposal = load_proposal(tx, &proposal_id)?;
        validate_result_frame(&proposal, "proposal")?;
        Ok(proposal)
    }

    pub fn get_proposal(&self, id: &str) -> Result<Proposal> {
        load_proposal(&self.connection, id)
    }

    pub fn proposals(&self, run: &RunId) -> Result<Vec<Proposal>> {
        self.get_run(run)?;
        let mut statement = self
            .connection
            .prepare("SELECT id FROM proposals WHERE run_id=? ORDER BY rowid")?;
        let ids = statement
            .query_map([run.to_string()], |r| r.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        ids.iter()
            .map(|id| load_proposal(&self.connection, id))
            .collect()
    }

    pub fn reject_proposal(&mut self, id: &str) -> Result<Proposal> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let proposal = load_proposal(&tx, id)?;
        if proposal.status == "rejected" {
            return Ok(proposal);
        }
        if proposal.status != "proposed" {
            bail!("invalid_state: only a pending proposal can be rejected");
        }
        let event_id = protocol::EventId::random().to_string();
        append_event(
            &tx,
            &event_id,
            proposal.run_id,
            "proposal.rejected",
            &json!({"proposal_id": id}),
            &[proposal_last_event(&tx, id)?],
        )?;
        require_cas(tx.execute(
            "UPDATE proposals SET status='rejected',last_event_id=? WHERE id=? AND \
             status='proposed'",
            params![event_id, id],
        )?)?;
        let result = load_proposal(&tx, id)?;
        tx.commit()?;
        Ok(result)
    }

    pub fn search(&self, query: &str, limit: usize) -> Result<Vec<Event>> {
        validate_text(query, 2048, "search query")?;
        if query.trim().is_empty() || !(1..=100).contains(&limit) {
            bail!("invalid_params: search needs nonempty text and limit between 1 and 100");
        }
        // Treat input as literal terms; user text is neither SQL nor raw FTS syntax.
        let query = query
            .split_whitespace()
            .map(|word| format!("\"{}\"", word.replace('"', "\"\"")))
            .collect::<Vec<_>>()
            .join(" AND ");
        let mut statement = self.connection.prepare(
            "SELECT e.sequence,e.id,e.run_id,e.kind,b.bytes,e.created_at FROM memory_fts JOIN \
             memory_documents m ON m.id=memory_fts.rowid JOIN events e ON e.id=m.event_id JOIN \
             blobs b ON b.hash=e.payload_hash WHERE memory_fts MATCH ? AND NOT EXISTS(SELECT 1 \
             FROM task_runs t WHERE t.run_id=e.run_id)
             ORDER BY bm25(memory_fts),e.sequence DESC LIMIT ?",
        )?;
        let rows = statement
            .query_map(params![query, limit as i64], event_row)?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        rows.into_iter().map(decode_event).collect()
    }

    fn reconcile_startup(&mut self) -> Result<()> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut statement = tx.prepare("SELECT id FROM runs WHERE status='running'")?;
        let runs = statement
            .query_map([], |r| r.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        drop(statement);
        for id in runs {
            let run = load_run(&tx, &id)?;
            task::record_outcome(&tx, &run, task::RequestOutcome::Interrupted)?;
            let previous = parse_generation(&run.generation)?;
            let next = previous
                .checked_add(1)
                .ok_or_else(|| anyhow!("invalid_state: generation exhausted"))?;
            let event_id = protocol::EventId::random().to_string();
            append_event(
                &tx,
                &event_id,
                run.id,
                "run.interrupted",
                &json!({
                    "previous_generation":run.generation,"invocations":task::recover_invocations(&tx,&run)?,
                    "generation": next.to_string(), "message": "Previous service exited before run completion; no automatic replay"
                }),
                &[run_last_event(&tx, &id)?],
            )?;
            tx.execute(
                "UPDATE runs SET status='interrupted',generation=?,last_event_id=? WHERE id=? AND \
                 status='running'",
                params![next, event_id, id],
            )?;
        }
        tx.commit()?;
        Ok(())
    }
}

fn load_run(db: &Connection, id: &str) -> Result<Run> {
    let mut statement = db.prepare_cached(
        "SELECT r.id,r.snapshot_id,r.prompt,r.agent_id,r.status,r.generation,r.answer,
                json_extract(CAST(m.bytes AS TEXT),'$.actor')
         FROM runs r JOIN blobs m ON m.hash=r.request_manifest_hash WHERE r.id=?",
    )?;
    let mut rows = statement.query([id])?;
    let row = rows
        .next()?
        .with_context(|| format!("not_found: run {id}"))?;
    Ok(Run {
        id: protocol::RunId::parse(row.get_ref(0)?.as_str()?, "run_id")?,
        snapshot_id: SnapshotId::parse(row.get_ref(1)?.as_str()?, "snapshot_id")?,
        prompt: row.get(2)?,
        execution_label: row.get::<_, String>(3)?.try_into()?,
        status: row.get(4)?,
        generation: row.get::<_, i64>(5)?.to_string(),
        answer: row.get(6)?,
        actor: row
            .get_ref(7)?
            .as_str_or_null()?
            .map(serde_json::from_str)
            .transpose()?,
    })
}

fn snapshot_metadata(snapshot: &CapturedDocument, mut metadata: Value) -> Value {
    metadata["snapshot_id"] = json!(snapshot.id());
    metadata["path"] = json!(snapshot.path());
    metadata["content_hash"] = json!(snapshot.content_hash());
    metadata["representation"] = "workspace-lf".into();
    metadata["document_id"] = json!(snapshot.source().uuid);
    metadata["thread_id"] = json!(snapshot.source().version.thread_id);
    metadata["frontiers"] = json!(protocol::encode_frontiers(
        &snapshot.source().version.frontiers
    ));
    metadata
}

fn load_snapshot(db: &Connection, id: &SnapshotId) -> Result<CapturedDocument> {
    let mut query = db.prepare_cached(
        "SELECT s.run_id,s.path,s.content_hash,b.bytes,w.document_id,w.thread_id,w.frontiers
        FROM snapshots s JOIN blobs b ON b.hash=s.content_hash
        JOIN snapshot_sources w ON w.snapshot_id=s.id WHERE s.id=?",
    )?;
    let mut rows = query.query([id.to_string()])?;
    let row = rows
        .next()?
        .with_context(|| format!("not_found: snapshot {id}"))?;
    let run = RunId::parse(row.get_ref(0)?.as_str()?, "run_id")?;
    let path = ProjectPath::try_from(row.get::<_, String>(1)?)?;
    CapturedDocument::restore(
        *id,
        run,
        CaptureInput {
            path,
            text: String::from_utf8(row.get(3)?)?,
            source: Identifier {
                uuid: DocumentId::parse(row.get_ref(4)?.as_str()?, "document_id")?,
                version: Version::new(
                    ThreadId::parse(row.get_ref(5)?.as_str()?, "thread_id")?,
                    protocol::decode_frontiers(row.get_ref(6)?.as_str()?)?,
                ),
            },
        },
        protocol::ContentHash::try_from(row.get::<_, String>(2)?)?,
    )
}

fn load_proposal(db: &Connection, id: &str) -> Result<Proposal> {
    let row = db
        .query_row(
            "SELECT p.run_id,p.run_generation,p.base_snapshot_id,b.bytes,p.reason,p.status FROM \
             proposals p JOIN blobs b ON b.hash=p.replacement_hash WHERE p.id=?",
            [id],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, i64>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, Vec<u8>>(3)?,
                    r.get::<_, String>(4)?,
                    r.get::<_, String>(5)?,
                ))
            },
        )
        .optional()?
        .ok_or_else(|| anyhow!("not_found: proposal {id}"))?;
    let lines = std::str::from_utf8(&row.3)
        .context("storage: invalid proposal UTF-8")?
        .split('\n')
        .map(str::to_owned)
        .collect();
    Ok(Proposal {
        id: protocol::ProposalId::parse(id, "proposal_id")?,
        run_id: protocol::RunId::parse(&row.0, "run_id")?,
        run_generation: row.1.to_string(),
        base: load_snapshot(db, &SnapshotId::parse(&row.2, "snapshot_id")?)?,
        replacement_lines: lines,
        reason: row.4,
        status: row.5,
    })
}

type EventRow = (i64, String, String, String, Vec<u8>, String);
fn event_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<EventRow> {
    Ok((
        r.get(0)?,
        r.get(1)?,
        r.get(2)?,
        r.get(3)?,
        r.get(4)?,
        r.get(5)?,
    ))
}
fn decode_event(row: EventRow) -> Result<Event> {
    Ok(Event {
        sequence: row.0.to_string(),
        id: protocol::EventId::parse(&row.1, "event_id")?,
        run_id: RunId::parse(&row.2, "run_id")?,
        kind: row.3,
        payload: serde_json::from_slice(&row.4)?,
        created_at: row.5,
    })
}

fn append_event(
    tx: &Transaction<'_>,
    id: &str,
    run: RunId,
    kind: &str,
    payload: &Value,
    parents: &[String],
) -> Result<Event> {
    let bytes = serde_json::to_vec(payload)?;
    if bytes.len() > MAX_FRAME_BYTES {
        bail!("invalid_params: event payload exceeds the frame limit");
    }
    let hash = put_blob(tx, &bytes)?;
    let created_at = now();
    tx.execute(
        "INSERT INTO events(id,run_id,kind,payload_hash,created_at) VALUES (?,?,?,?,?)",
        params![id, run.to_string(), kind, hash, created_at],
    )?;
    let sequence = tx.last_insert_rowid();
    for parent in parents.iter().collect::<BTreeSet<_>>() {
        tx.execute(
            "INSERT INTO event_parents VALUES (?,?,?)",
            params![run.to_string(), id, parent],
        )?;
    }
    tx.execute(
        "INSERT INTO memory_documents(event_id,body) VALUES (?,?)",
        params![id, format!("{kind} {}", String::from_utf8(bytes)?)],
    )?;
    Ok(Event {
        sequence: sequence.to_string(),
        id: protocol::EventId::parse(id, "event_id")?,
        run_id: run,
        kind: kind.to_owned(),
        payload: payload.clone(),
        created_at,
    })
}

fn put_blob(db: &Connection, bytes: &[u8]) -> Result<String> {
    let hash = hash_bytes(bytes);
    put_blob_with_hash(db, bytes, &hash)?;
    Ok(hash)
}

fn put_blob_with_hash(db: &Connection, bytes: &[u8], hash: &str) -> Result<()> {
    db.execute(
        "INSERT OR IGNORE INTO blobs(hash,bytes) VALUES (?,?)",
        params![hash, bytes],
    )?;
    let existing: Vec<u8> = db.query_row("SELECT bytes FROM blobs WHERE hash=?", [&hash], |r| {
        r.get(0)
    })?;
    if existing != bytes {
        bail!("storage: content hash collision or corrupted blob");
    }
    Ok(())
}

fn run_last_event(db: &Connection, id: &str) -> Result<String> {
    Ok(
        db.query_row("SELECT last_event_id FROM runs WHERE id=?", [id], |r| {
            r.get(0)
        })?,
    )
}
fn proposal_last_event(db: &Connection, id: &str) -> Result<String> {
    Ok(db.query_row(
        "SELECT last_event_id FROM proposals WHERE id=?",
        [id],
        |r| r.get(0),
    )?)
}
fn ensure_generation(run: &Run, expected: i64) -> Result<()> {
    if parse_generation(&run.generation)? != expected {
        bail!(
            "stale_generation: run {} is now generation {}",
            run.id,
            run.generation
        );
    }
    Ok(())
}
fn ensure_running(run: &Run) -> Result<()> {
    if run.status != "running" {
        bail!("invalid_state: run is {}", run.status);
    }
    Ok(())
}
fn require_cas(changed: usize) -> Result<()> {
    if changed != 1 {
        bail!("stale_generation: state changed before this operation could commit");
    }
    Ok(())
}
fn parse_generation(value: &str) -> Result<i64> {
    validate_decimal(value, "run generation")?;
    value
        .parse::<i64>()
        .map_err(|_| anyhow!("invalid_params: run generation exceeds the supported range"))
}
fn validate_decimal(value: &str, field: &str) -> Result<()> {
    if value.is_empty()
        || value.len() > 20
        || !value.bytes().all(|b| b.is_ascii_digit())
        || (value.len() > 1 && value.starts_with('0'))
        || value.parse::<u64>().is_err()
    {
        bail!("invalid_params: {field} must be a canonical unsigned decimal string");
    }
    Ok(())
}
fn validate_text(value: &str, maximum: usize, field: &str) -> Result<()> {
    if value.len() > maximum || value.contains('\0') {
        bail!("invalid_params: {field} exceeds its limit or contains NUL");
    }
    Ok(())
}
fn validate_result_frame(value: &impl serde::Serialize, field: &str) -> Result<()> {
    // Raw UTF-8 limits are insufficient: JSON can expand control characters
    // sixfold, and a proposal carries both its base and replacement contents.
    if serde_json::to_vec(value)?.len() > MAX_STORED_RESULT_BYTES {
        bail!("invalid_params: serialized {field} exceeds the response frame limit");
    }
    Ok(())
}
fn validate_lines(lines: &[String]) -> Result<()> {
    if lines.is_empty() {
        bail!("invalid_params: buffer lines must be nonempty");
    }
    let mut length = lines.len() - 1;
    for line in lines {
        if line.contains('\n') || line.contains('\0') {
            bail!("invalid_params: a buffer line cannot contain LF or NUL");
        }
        length = length
            .checked_add(line.len())
            .ok_or_else(|| anyhow!("invalid_params: buffer size overflow"))?;
        if length > MAX_BUFFER_BYTES {
            bail!("invalid_params: buffer exceeds the 1 MiB limit");
        }
    }
    Ok(())
}
fn validate_messages(value: &Value) -> Result<()> {
    let Some(messages) = value.as_array() else {
        bail!("invalid_params: completed history must be a structured message array");
    };
    if messages.iter().any(|message| !message.is_object()) {
        bail!("invalid_params: completed history contains a non-structured message");
    }
    Ok(())
}
fn validate_path(root: &Path, path: &ProjectPath) -> Result<()> {
    let value = path.as_str();
    let mut current = root.to_path_buf();
    let parts = value.split('/').collect::<Vec<_>>();
    for (index, part) in parts.iter().enumerate() {
        current.push(part);
        match fs::symlink_metadata(&current) {
            Ok(metadata) => {
                if metadata.file_type().is_symlink() {
                    bail!("invalid_params: symlink paths are not supported");
                }
                if index + 1 == parts.len() && !metadata.is_file() {
                    bail!("invalid_params: capture path must name a regular file");
                }
                if index + 1 < parts.len() && !metadata.is_dir() {
                    bail!("invalid_params: capture path traverses a non-directory");
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                return Err(error).context("invalid_params: capture path is inaccessible");
            }
        }
    }
    Ok(())
}
fn hash_bytes(bytes: &[u8]) -> String {
    protocol::ContentHash::digest(bytes).into_string()
}
fn path_text(path: &Path) -> Result<String> {
    path.to_str()
        .map(str::to_owned)
        .ok_or_else(|| anyhow!("invalid_params: path is not UTF-8"))
}
fn now() -> String {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .to_string()
}

#[cfg(test)]
mod tests {
    use protocol::Frontiers;

    use super::*;

    struct Project {
        directory: PathBuf,
        root: PathBuf,
        db: PathBuf,
    }
    impl Project {
        fn new() -> Self {
            let directory =
                std::env::temp_dir().join(format!("teammates-store-test-{}", RunId::random()));
            let root = directory.join("project");
            fs::create_dir_all(root.join("src")).unwrap();
            fs::write(root.join("src/main.rs"), "original disk contents\n").unwrap();
            let db = directory.join("history.sqlite");
            Self {
                directory,
                root,
                db,
            }
        }

        fn open(&self) -> Store {
            Store::open(&self.db, &self.root).unwrap()
        }
    }
    impl Drop for Project {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.directory);
        }
    }
    fn capture_input() -> Result<CaptureInput> {
        Ok(CaptureInput {
            path: ProjectPath::try_from("src/main.rs".to_owned())?,
            source: Identifier {
                uuid: DocumentId::random(),
                version: Version::new(ThreadId::random(), Frontiers::new()),
            },
            text: "fn main() { println!(\"unsaved\"); }\n".to_owned(),
        })
    }
    fn admit(store: &mut Store, capture: CaptureInput, prompt: &str) -> Result<Run> {
        let context = json!({"document_id":capture.source.uuid, "thread_id":capture.source.version.thread_id,
      "frontiers": protocol::encode_frontiers(&capture.source.version.frontiers), "path":capture.path,
      "content_hash":protocol::ContentHash::digest(capture.text.as_bytes())});
        let tx = store.connection.transaction()?;
        let run = Store::admit_run(
            &tx,
            &store.root,
            task::TaskInput {
                capture,
                context: &context,
                prompt: prompt.to_owned(),
                execution_label: protocol::ExecutionLabel::try_from("fixture".to_owned())?,
            },
        )?;
        tx.commit()?;
        Ok(run)
    }
    fn start(store: &mut Store, prompt: &str) -> Run {
        admit(store, capture_input().unwrap(), prompt).unwrap()
    }
    fn messages() -> Value {
        json!([{"role":"user","content":"request"},{"role":"assistant","content":"answer"}])
    }
    fn proposal(store: &mut Store, run: &Run) -> Proposal {
        store
            .create_proposal(
                &run.id.to_string(),
                &run.generation,
                vec!["fn main() { improved(); }".to_owned()],
                "Improve code",
            )
            .unwrap()
    }

    #[test]
    fn durable_records_preserve_wire_fields_and_capture_identity() -> Result<()> {
        let project = Project::new();
        let mut store = project.open();
        let run = start(&mut store, "review");
        let snapshot = store.captured_document(&run.snapshot_id)?;
        let id = run.id.to_string();

        assert_eq!(
            serde_json::to_value(store.get_run(&run.id)?)?,
            json!({
                "id":run.id,"snapshot_id":snapshot.id(),"prompt":"review",
                "execution_label":"fixture","status":"running","generation":"0","answer":null
            })
        );
        let lines = vec!["replacement".to_owned(), String::new()];
        assert!(
            store
                .create_proposal(&id, "1", lines.clone(), "stale")
                .is_err()
        );
        let proposal = store.create_proposal(&id, &run.generation, lines, "review")?;
        assert_eq!(proposal.replacement_text(), "replacement\n");
        assert_eq!(
            serde_json::to_value(store.get_proposal(&proposal.id.to_string())?)?,
            json!({
                "id":proposal.id,"run_id":run.id,"run_generation":"0",
                "base":{
                  "id":snapshot.id(),"run_id":run.id,"path":snapshot.path(),
                  "document_id":snapshot.source().uuid,"thread_id":snapshot.source().version.thread_id,
                  "frontiers":protocol::encode_frontiers(&snapshot.source().version.frontiers),
                  "content_hash":snapshot.content_hash(),"lines":snapshot.text().split('\n').collect::<Vec<_>>()
                },"replacement_lines":["replacement",""],"reason":"review",
                "status":"proposed"
            })
        );
        let events = store.events(&run.id)?;
        let event = events.last().context("missing proposal event")?;
        assert_eq!(
            serde_json::to_value(event)?,
            json!({
                "sequence":event.sequence,"id":event.id,"run_id":run.id,
                "kind":"proposal.created","payload":event.payload,"created_at":event.created_at
            })
        );
        assert_eq!(event.payload["proposal_id"], proposal.id.to_string());
        Ok(())
    }

    #[test]
    fn historical_runs_require_explicit_agent_attribution() {
        let project = Project::new();
        let mut store = project.open();
        let mut run = start(&mut store, "review");
        assert!(run.agent().is_err());
        run.actor = Some(protocol::Actor::human("fixture", "owner", "Owner"));
        assert!(run.agent().is_err());
        let agent = protocol::Actor::agent("fixture", "review", None);
        run.actor = Some(agent.clone());
        assert_eq!(run.agent().unwrap().id, agent.id);
    }

    #[test]
    fn offer_uses_the_event_id_and_rolls_back_with_its_receipt() -> Result<()> {
        let project = Project::new();
        let mut store = project.open();
        let run = start(&mut store, "review");
        let snapshot = store.captured_document(&run.snapshot_id)?;
        let id = run.id.to_string();
        let command = task::Command {
            thread: snapshot.source().version.thread_id,
            operation: protocol::OperationId::random(),
            fingerprint: "offer".into(),
        };
        let offer = json!({"run_id":run.id,"generation":run.generation,"profile_revision":"one"});
        let previous = run_last_event(&store.connection, &id)?;
        store.connection.execute_batch(
            "CREATE TEMP TRIGGER fail_offer BEFORE INSERT ON task_commands
             BEGIN SELECT RAISE(ABORT,'receipt failed'); END;",
        )?;
        assert!(store.offer_handoff(&command, &run, offer.clone()).is_err());
        assert_eq!(run_last_event(&store.connection, &id)?, previous);
        assert!(store.latest_handoff(&id)?.is_none());
        assert!(store.task_replay(&command)?.is_none());
        store.connection.execute_batch("DROP TRIGGER fail_offer")?;
        let saved = store.offer_handoff(&command, &run, offer)?;
        let events = store.events(&run.id)?;
        let event = events.last().context("missing offer")?;
        assert_eq!(event.kind, "task.offered");
        assert_eq!(event.payload, saved);
        assert_eq!(saved["offer_id"], json!(event.id));
        assert_eq!(store.task_replay(&command)?.as_ref(), Some(&saved));
        for kind in ["task.offered", "task.accepted"] {
            assert!(
                store
                    .record_tool_event(&id, &run.generation, kind, &saved)
                    .is_err()
            );
        }
        let mut changed = saved.clone();
        changed["profile_revision"] = json!("two");
        let input = task::TaskInput {
            capture: capture_input()?,
            execution_label: protocol::ExecutionLabel::try_from("writer".to_owned())?,
            prompt: "review".into(),
            context: &Value::Null,
        };
        let error = store
            .accept_handoff(&command, &run, &changed, input)
            .expect_err("profile revision changed");
        assert!(error.to_string().contains("stale_offer"));
        assert_eq!(store.latest_handoff(&id)?, Some(saved));
        Ok(())
    }

    #[test]
    fn handoff_rejects_an_offer_with_an_independent_uuid() -> Result<()> {
        let project = Project::new();
        let mut store = project.open();
        let run = start(&mut store, "review");
        let tx = store.connection.transaction()?;
        Store::record_tool_event_in(
            &tx,
            &run.id.to_string(),
            &run.generation,
            "task.offered",
            &json!({"offer_id":protocol::EventId::random()}),
        )?;
        tx.commit()?;
        assert!(store.latest_handoff(&run.id.to_string()).is_err());
        Ok(())
    }

    #[test]
    fn owner_commits_one_outcome_even_without_a_worker_receipt() -> Result<()> {
        for status in ["completed", "failed", "timeout", "interrupted"] {
            let project = Project::new();
            let mut store = project.open();
            let capture = capture_input()?;
            let thread = capture.source.version.thread_id;
            let context = json!({"profile_key":"review","path":capture.path,"content_hash":protocol::ContentHash::digest(capture.text.as_bytes()),"document_id":capture.source.uuid,"thread_id":thread,"frontiers":protocol::encode_frontiers(&capture.source.version.frontiers),"actor":protocol::Actor::agent("owner","review",None)});
            let (run, _) = store.start_task(
                &task::Command {
                    thread,
                    operation: protocol::OperationId::random(),
                    fingerprint: "one".into(),
                },
                task::TaskInput {
                    capture,
                    execution_label: protocol::ExecutionLabel::try_from("review".to_owned())?,
                    prompt: "review".into(),
                    context: &context,
                },
            )?;
            let id = run.id.to_string();
            assert!(
                store
                    .record_tool_event(&id, "0", "acp.request_outcome", &json!({}))
                    .is_err()
            );
            let before = store.events(&run.id)?.len();
            let terminal = match status {
                "completed" => {
                    store.connection.execute_batch(
                        "CREATE TEMP TRIGGER reject_completion BEFORE INSERT ON events WHEN \
                         NEW.kind='run.completed' BEGIN SELECT RAISE(ABORT,'rollback'); END;",
                    )?;
                    assert!(store.complete_run(&id, "0", "answer", &messages()).is_err());
                    assert_eq!(store.events(&run.id)?.len(), before);
                    store
                        .connection
                        .execute_batch("DROP TRIGGER reject_completion;")?;
                    for _ in 0..2 {
                        store.complete_run(&id, "0", "answer", &messages())?;
                    }
                    "run.completed"
                }
                "interrupted" => {
                    for _ in 0..2 {
                        drop(store);
                        store = project.open();
                    }
                    assert!(store.complete_run(&id, "0", "answer", &messages()).is_err());
                    "run.interrupted"
                }
                _ => {
                    for _ in 0..2 {
                        store.fail_run(&id, "0", status)?;
                    }
                    "run.failed"
                }
            };
            let events = store.events(&run.id)?;
            assert_eq!(events.len(), before + 2);
            assert_eq!(events[before].kind, "acp.request_outcome");
            assert_eq!(
                events[before].payload,
                json!({"generation":"0","success":status=="completed","status":status})
            );
            assert_eq!(events[before + 1].kind, terminal);
        }
        Ok(())
    }

    #[test]
    fn task_draft_and_receipt_roll_back_together_and_cancellation_fences_retries() -> Result<()> {
        use super::task::{Command, Invocation, Outcome, TaskInput};
        let project = Project::new();
        let mut store = project.open();
        let thread_id = ThreadId::random();
        let command = Command {
            thread: thread_id,
            operation: protocol::OperationId::random(),
            fingerprint: "one".into(),
        };
        let actor = protocol::Actor::agent("owner", "review", Some("Reviewer"));
        let document_id = DocumentId::random();
        let frontiers = Frontiers::new();
        let context = json!({"profile_key":"review","path":"src/main.rs","content_hash":protocol::ContentHash::digest(b"original"),"document_id":document_id,"thread_id":thread_id,"frontiers":protocol::encode_frontiers(&frontiers),"actor":actor});
        let (run, _) = store.start_task(
            &command,
            TaskInput {
                capture: CaptureInput {
                    path: ProjectPath::try_from("src/main.rs".to_owned())?,
                    text: "original".into(),
                    source: Identifier {
                        uuid: document_id,
                        version: Version::new(thread_id, frontiers),
                    },
                },
                execution_label: protocol::ExecutionLabel::try_from("review".to_owned())?,
                prompt: "review".into(),
                context: &context,
            },
        )?;
        assert_eq!(json!(store.get_run(&run.id)?.actor), json!(actor));
        assert_eq!(
            store
                .events(&run.id)?
                .iter()
                .find(|event| event.kind == "run.started")
                .context("missing start")?
                .payload["actor"],
            json!(actor)
        );
        let read = Invocation {
            turn: 1,
            call_id: "r".into(),
            name: "read_file".into(),
            arguments: json!({"document_id":document_id}),
        };
        let result = store.invocation_result(
            &run.id.to_string(),
            "0",
            &read,
            Outcome::Read(json!({"text":"original"})),
        )?;
        let replay =
            store.invocation_result(&run.id.to_string(), "0", &read, Outcome::Denied("changed"))?;
        assert_eq!(result, replay);
        let changed = Invocation {
            arguments: json!({"document_id":"different"}),
            ..read
        };
        assert!(
            store
                .invocation_result(
                    &run.id.to_string(),
                    "0",
                    &changed,
                    Outcome::Denied("changed")
                )
                .is_err()
        );
        let receipt = protocol::InvocationReceiptId::parse(
            result["receipt_id"].as_str().context("read receipt")?,
            "receipt_id",
        )?;
        let call = Invocation {
            turn: 2,
            call_id: "draft".into(),
            name: "propose_patch".into(),
            arguments: json!({"read_receipt":receipt,"text":"new","reason":"clarify"}),
        };
        let draft = || Outcome::Draft {
            read_receipt: receipt,
            text: "new".into(),
            reason: "clarify".into(),
        };
        let count = store.events(&run.id)?.len();
        store.connection.execute_batch(
            "CREATE TEMP TRIGGER reject_receipt BEFORE INSERT ON task_invocations
                BEGIN SELECT RAISE(ABORT,'injected failure'); END;",
        )?;
        let error = store
            .invocation_result(&run.id.to_string(), "0", &call, draft())
            .err()
            .context("expected rollback")?;
        assert!(error.to_string().contains("injected failure"));
        assert_eq!(store.events(&run.id)?.len(), count);
        assert!(store.proposals(&run.id)?.is_empty());
        store
            .connection
            .execute_batch("DROP TRIGGER reject_receipt;")?;
        let cancel = Command {
            thread: thread_id,
            operation: protocol::OperationId::random(),
            fingerprint: "two".into(),
        };
        store.cancel_task(&cancel, &run.id.to_string(), "0", &context)?;
        let late = store
            .invocation_result(&run.id.to_string(), "0", &call, draft())
            .err()
            .context("expected fencing")?;
        assert!(late.to_string().starts_with("stale_generation:"));
        assert!(store.proposals(&run.id)?.is_empty());
        let events = store.events(&run.id)?;
        assert_eq!(events.len(), count + 2);
        assert_eq!(events[count].kind, "acp.request_outcome");
        assert_eq!(
            events[count].payload,
            json!({"status":"cancelled","generation":"0","success":false})
        );
        assert_eq!(events[count + 1].kind, "run.cancelled");
        Ok(())
    }

    #[test]
    fn failed_context_write_rolls_back_run_manifest_and_events() -> Result<()> {
        let project = Project::new();
        let mut store = project.open();
        let input = capture_input()?;
        store.connection.execute_batch(
            "CREATE TEMP TRIGGER reject_context BEFORE INSERT ON events
             WHEN NEW.kind='run.context_pinned'
             BEGIN SELECT RAISE(ABORT,'injected context failure'); END;",
        )?;
        let error = admit(&mut store, input, "explain").expect_err("context trigger must abort");
        assert!(error.to_string().contains("injected context failure"));
        for table in ["snapshots", "events", "blobs"] {
            assert_eq!(
                store.connection.query_row(
                    &format!("SELECT count(*) FROM {table}"),
                    [],
                    |row| row.get::<_, i64>(0)
                )?,
                0
            );
        }
        assert_eq!(
            store
                .connection
                .query_row("SELECT COUNT(*) FROM runs", [], |row| row.get::<_, i64>(0))?,
            0
        );
        store
            .connection
            .execute_batch("DROP TRIGGER reject_context")?;
        let run = admit(&mut store, capture_input()?, "explain")?;
        assert_eq!(store.run_context(&run.id)?["path"], "src/main.rs");
        Ok(())
    }

    #[test]
    fn replay_rejects_a_valid_blob_from_a_different_event() -> Result<()> {
        let project = Project::new();
        let mut store = project.open();
        let run = start(&mut store, "explain");
        store
            .connection
            .execute_batch("DROP TRIGGER events_no_update")?;
        store.connection.execute(
            "UPDATE events SET payload_hash=(SELECT payload_hash FROM events WHERE run_id=?1 AND \
             kind='run.started')
             WHERE run_id=?1 AND kind='run.context_pinned'",
            [&run.id.to_string()],
        )?;
        let error = store
            .run_context(&run.id)
            .expect_err("misdirected evidence must fail");
        assert!(error.to_string().contains("differs from request manifest"));
        Ok(())
    }

    #[test]
    fn acp_conversation_replay_excludes_oversized_nonconversation_manifests() {
        let project = Project::new();
        let mut store = project.open();
        let run = start(&mut store, "explain");
        store
            .record_tool_event(
                &run.id.to_string(),
                &run.generation,
                "acp.request_prepared",
                &json!({"history":"x".repeat(MAX_FRAME_BYTES-2048)}),
            )
            .unwrap();
        store
            .complete_run(&run.id.to_string(), &run.generation, "answer", &messages())
            .unwrap();
        let page = store.event_page(&run.id, "0", 100, true).unwrap();
        assert_eq!(page["events"].as_array().unwrap().len(), 2);
        assert_eq!(page["events"][0]["kind"], "run.started");
        assert_eq!(page["events"][1]["kind"], "run.completed");
        assert_eq!(page["done"], true);
        assert!(store.event_page(&run.id, "0", 100, false).is_err());
    }

    #[test]
    fn equal_checkouts_have_independent_run_captures() -> Result<()> {
        let project = Project::new();
        let mut store = project.open();
        let run = start(&mut store, "first");
        let first = store.captured_document(&run.snapshot_id)?;
        let second_run = admit(
            &mut store,
            CaptureInput {
                source: first.source().clone(),
                path: first.path().clone(),
                text: first.text().to_owned(),
            },
            "second",
        )?;
        let second = store.captured_document(&second_run.snapshot_id)?;
        assert_eq!(first.source(), second.source());
        assert_eq!(first.content_hash(), second.content_hash());
        assert_ne!(first.id(), second.id());
        assert_ne!(first.run_id(), second.run_id());
        drop(store);
        let reopened = project.open();
        assert_eq!(reopened.captured_document(&second.id())?, second);
        assert_eq!(reopened.captured_document(&first.id())?, first);
        Ok(())
    }

    #[test]
    fn capture_rejects_invalid_bodies_corruption_and_mismatched_context() -> Result<()> {
        let run = RunId::random();
        for text in ["bad\0text".to_owned(), "a".repeat(MAX_BUFFER_BYTES + 1)] {
            assert!(
                CaptureInput {
                    text,
                    ..capture_input()?
                }
                .bind(run)
                .is_err()
            );
        }
        let capture = capture_input()?.bind(run)?;
        let tampered = CaptureInput {
            source: capture.source().clone(),
            path: capture.path().clone(),
            text: "changed".into(),
        };
        assert!(
            CapturedDocument::restore(capture.id(), run, tampered, capture.content_hash().clone())
                .is_err()
        );
        let context = snapshot_metadata(&capture, json!({}));
        capture.validate_context(&context)?;
        for field in [
            "document_id",
            "thread_id",
            "frontiers",
            "path",
            "content_hash",
        ] {
            let mut other = context.clone();
            other[field] = json!("other");
            assert!(capture.validate_context(&other).is_err(), "{field}");
        }
        Ok(())
    }

    #[test]
    fn captures_complete_workspace_text_without_touching_disk() -> Result<()> {
        let project = Project::new();
        let mut store = project.open();
        let run = start(&mut store, "first");
        let first = store.captured_document(&run.snapshot_id)?;
        let mut input = capture_input()?;
        input.text.pop();
        let second_run = admit(&mut store, input, "second")?;
        let second = store.captured_document(&second_run.snapshot_id)?;
        assert_ne!(first.content_hash(), second.content_hash());
        for snapshot in [first, second] {
            let restored = store.captured_document(&snapshot.id())?;
            assert_eq!(restored, snapshot);
        }
        assert_eq!(
            fs::read_to_string(project.root.join("src/main.rs")).unwrap(),
            "original disk contents\n"
        );
        assert!(
            store
                .connection
                .execute("UPDATE snapshots SET path='changed'", [])
                .is_err()
        );
        assert!(
            store
                .connection
                .execute("UPDATE events SET kind='changed'", [])
                .is_err()
        );
        Ok(())
    }

    #[test]
    fn rejects_combined_token_schema_without_modifying_snapshots() -> Result<()> {
        let project = Project::new();
        let mut store = project.open();
        let run = start(&mut store, "test");
        let snapshot = store.captured_document(&run.snapshot_id)?;
        store.connection.execute_batch("PRAGMA user_version=8;")?;
        drop(store);
        assert!(Store::open_workspace(&project.db, &project.root).is_err());
        let db = Connection::open(&project.db)?;
        assert_eq!(
            db.pragma_query_value(None, "user_version", |row| row.get::<_, i64>(0))?,
            8
        );
        assert_eq!(load_snapshot(&db, &snapshot.id())?, snapshot);
        Ok(())
    }

    #[test]
    fn rejects_wrong_root_before_recovery() {
        let project = Project::new();
        let mut store = project.open();
        let run = start(&mut store, "test");
        drop(store);
        let other = project.directory.join("other");
        fs::create_dir_all(&other).unwrap();
        let error = Store::open(&project.db, &other).err().unwrap().to_string();
        assert!(error.starts_with("root_mismatch:"));
        let store = project.open();
        assert_eq!(store.get_run(&run.id).unwrap().status, "interrupted");
    }

    #[test]
    fn run_ownership_is_enforced_for_captures_events_and_proposals() -> Result<()> {
        let project = Project::new();
        let mut store = project.open();
        let first = start(&mut store, "first");
        let second = start(&mut store, "second");
        let events = store.events(&first.id)?;
        assert_eq!(events[0].kind, "buffer.captured");
        assert!(events.iter().all(|event| event.run_id == first.id));
        let other = store.events(&second.id)?;
        let proposal = proposal(&mut store, &first);
        let db = &store.connection;
        assert!(
            db.execute(
                "INSERT INTO event_parents(run_id,event_id,parent_event_id) VALUES(?,?,?)",
                params![
                    first.id.to_string(),
                    events[1].id.to_string(),
                    other[0].id.to_string()
                ]
            )
            .is_err()
        );
        assert!(
            db.execute(
                "UPDATE runs SET last_event_id=? WHERE id=?",
                params![other[0].id.to_string(), first.id.to_string()]
            )
            .is_err()
        );
        assert!(
            db.execute(
                "UPDATE runs SET snapshot_id=? WHERE id=?",
                params![second.snapshot_id.to_string(), first.id.to_string()]
            )
            .is_err()
        );
        assert!(
            db.execute(
                "UPDATE proposals SET base_snapshot_id=? WHERE id=?",
                params![second.snapshot_id.to_string(), proposal.id.to_string()]
            )
            .is_err()
        );
        let tx = store.connection.transaction()?;
        Store::capture_in(&tx, &store.root, &capture_input()?.bind(RunId::random())?)?;
        assert!(tx.commit().is_err());
        assert_eq!(store.list_runs()?.len(), 2);
        Ok(())
    }
    #[test]
    fn cancel_fences_late_events() {
        let project = Project::new();
        let mut store = project.open();
        let run = start(&mut store, "first");
        let independent = start(&mut store, "independent");
        let cancelled = store.cancel_run(&run.id.to_string()).unwrap();
        assert_eq!(cancelled.generation, "1");
        let count = store.events(&run.id).unwrap().len();
        assert_eq!(
            store.cancel_run(&run.id.to_string()).unwrap().generation,
            "1"
        );
        assert!(
            store
                .record_tool_event(
                    &run.id.to_string(),
                    "0",
                    "tool.result",
                    &json!({"late":true})
                )
                .unwrap_err()
                .to_string()
                .starts_with("stale_generation:")
        );
        assert!(
            store
                .complete_run(&run.id.to_string(), "0", "late", &messages())
                .is_err()
        );
        assert_eq!(store.events(&run.id).unwrap().len(), count);
        assert_eq!(store.get_run(&independent.id).unwrap().status, "running");
    }

    #[test]
    fn interrupted_generation_recovers_only_matching_owner_receipts() -> Result<()> {
        use super::task::{Invocation, Outcome};
        let project = Project::new();
        let mut store = project.open();
        let run = start(&mut store, "review");
        let id = run.id.to_string();
        let read = Invocation {
            turn: 1,
            call_id: "read".into(),
            name: "read_file".into(),
            arguments: json!({}),
        };
        let missing = Invocation {
            call_id: "pending".into(),
            ..read.clone()
        };
        store.record_tool_event(
            &id,
            "0",
            "model.responded",
            &json!({"turn":1,"calls":[read,missing]}),
        )?;
        let result =
            store.invocation_result(&id, "0", &read, Outcome::Read(json!({"text":"private"})))?;
        let changed = Invocation {
            turn: 2,
            arguments: json!({"changed":true}),
            ..read.clone()
        };
        store.record_tool_event(
            &id,
            "0",
            "model.responded",
            &json!({"turn":2,"calls":[changed]}),
        )?;
        drop(store);
        for _ in 0..2 {
            let mut store = project.open();
            let events = store.events(&run.id)?;
            assert_eq!(events.iter().filter(|e| e.kind == "tool.result").count(), 1);
            let reports: Vec<_> = events
                .iter()
                .filter(|e| e.kind == "run.interrupted")
                .collect();
            assert_eq!(reports.len(), 1);
            let report = &reports[0].payload;
            assert_eq!(report["previous_generation"], "0");
            assert_eq!(report["generation"], "1");
            let effects = &report["invocations"];
            assert_eq!(effects[0]["status"], "unresolved");
            assert_eq!(effects[1]["receipt_id"], result["receipt_id"]);
            assert_eq!(effects[2]["status"], "unresolved");
            assert!(!report.to_string().contains("private"));
            assert!(
                store
                    .invocation_result(&id, "0", &read, Outcome::Denied("stale"))
                    .is_err()
            );
        }
        Ok(())
    }

    #[test]
    fn startup_fences_unfinished_drafts_without_inventing_an_outcome() -> Result<()> {
        let project = Project::new();
        let mut store = project.open();
        let run = start(&mut store, "unfinished");
        let p = proposal(&mut store, &run);
        drop(store);
        let store = project.open();
        assert_eq!(store.get_run(&run.id)?.status, "interrupted");
        assert!(!task::draft_is_reviewable(
            &store.connection,
            &p.id.to_string()
        )?);
        assert_eq!(store.get_proposal(&p.id.to_string())?.status, "proposed");
        let count = store.events(&run.id)?.len();
        drop(store);
        let store = project.open();
        assert_eq!(store.events(&run.id)?.len(), count);
        assert_eq!(store.get_proposal(&p.id.to_string())?.status, "proposed");
        Ok(())
    }

    #[test]
    fn invalid_capture_inputs_cannot_enter_history() {
        for path in [
            "../outside",
            "src/../main.rs",
            "/absolute",
            "src//main.rs",
            "src\\main.rs",
            "src/./main.rs",
        ] {
            assert!(ProjectPath::try_from(path.to_owned()).is_err(), "{path}");
        }
        for lines in [
            vec![],
            vec!["embedded\nline".into()],
            vec!["null\0byte".into()],
            vec!["x".repeat(MAX_BUFFER_BYTES + 1)],
        ] {
            assert!(validate_lines(&lines).is_err());
        }
    }

    #[cfg(unix)]
    #[test]
    fn capture_rejects_symlinked_files_and_parent_directories() {
        use std::os::unix::fs::symlink;
        let project = Project::new();
        let mut store = project.open();

        symlink(
            project.root.join("src/main.rs"),
            project.root.join("link.rs"),
        )
        .unwrap();
        symlink(project.root.join("src"), project.root.join("linked")).unwrap();
        for path in ["link.rs", "linked/main.rs"] {
            let mut p = capture_input().unwrap();
            p.path = ProjectPath::try_from(path.to_owned()).unwrap();
            assert!(admit(&mut store, p, "test").is_err());
        }
    }

    #[test]
    fn request_manifest_pins_only_its_own_capture() {
        let project = Project::new();
        let mut store = project.open();
        let first = start(&mut store, "first");
        store
            .complete_run(&first.id.to_string(), "0", "answer", &messages())
            .unwrap();
        let second = start(&mut store, "second");
        let manifest_bytes: Vec<u8> = store
            .connection
            .query_row(
                "SELECT b.bytes FROM runs r JOIN blobs b ON b.hash=r.request_manifest_hash WHERE \
                 r.id=?",
                [&second.id.to_string()],
                |r| r.get(0),
            )
            .unwrap();
        let manifest: Value = serde_json::from_slice(&manifest_bytes).unwrap();
        assert_eq!(manifest["snapshot_id"], json!(second.snapshot_id));
        assert_eq!(manifest["prompt"], "second");
        assert_eq!(manifest["schema_version"], 3);
        assert!(manifest.get("history_hash").is_none());
        assert_ne!(first.snapshot_id, second.snapshot_id);
        let parent_count: i64 = store
            .connection
            .query_row(
                "SELECT count(*) FROM event_parents WHERE event_id=(SELECT started_event_id FROM \
                 runs WHERE id=?)",
                [&second.id.to_string()],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(parent_count, 1);
    }

    #[test]
    fn search_uses_root_bound_events_and_literal_terms() {
        let project = Project::new();
        let mut store = project.open();
        let run = start(&mut store, "kumquat cache");
        store
            .fail_run(&run.id.to_string(), "0", "unavailable")
            .unwrap();
        start(&mut store, "banana parser");
        let results = store.search("kumquat", 10).unwrap();
        assert!(!results.is_empty());
        assert!(results.iter().all(|e| e.run_id == run.id));
        assert!(store.search("kumquat OR banana", 10).unwrap().is_empty());
        assert!(store.search("", 10).is_err());
        assert!(store.search("cache", 0).is_err());
    }

    #[test]
    fn failed_or_unstructured_completion_cannot_pollute_history() {
        let project = Project::new();
        let mut store = project.open();
        let run = start(&mut store, "test");
        assert!(
            store
                .complete_run(
                    &run.id.to_string(),
                    "0",
                    "answer",
                    &json!(["unstructured text"])
                )
                .is_err()
        );
        assert_eq!(store.get_run(&run.id).unwrap().status, "running");
        let violations: i64 = store
            .connection
            .query_row("SELECT count(*) FROM pragma_foreign_key_check", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(violations, 0);
    }

    #[test]
    fn oversized_encoded_proposal_rolls_back_all_admission_changes() {
        let project = Project::new();
        let mut store = project.open();

        let mut capture = capture_input().unwrap();
        capture.text = "\u{1}".repeat(MAX_BUFFER_BYTES);
        let run = admit(&mut store, capture, "propose a replacement").unwrap();
        let events_before = store.events(&run.id).unwrap().len();
        let head_before = run_last_event(&store.connection, &run.id.to_string()).unwrap();
        let blobs_before: i64 = store
            .connection
            .query_row("SELECT count(*) FROM blobs", [], |r| r.get(0))
            .unwrap();

        // Each buffer respects the raw 1 MiB limit; together their JSON-escaped
        // representation exceeds 12 MiB before the enclosing proposal metadata.
        let error = store
            .create_proposal(
                &run.id.to_string(),
                "0",
                vec!["\u{2}".repeat(MAX_BUFFER_BYTES)],
                "replace control characters",
            )
            .unwrap_err();
        assert!(error.to_string().contains("serialized proposal exceeds"));
        assert!(store.proposals(&run.id).unwrap().is_empty());
        assert_eq!(store.events(&run.id).unwrap().len(), events_before);
        assert_eq!(
            run_last_event(&store.connection, &run.id.to_string()).unwrap(),
            head_before
        );
        let blobs_after: i64 = store
            .connection
            .query_row("SELECT count(*) FROM blobs", [], |r| r.get(0))
            .unwrap();
        assert_eq!(blobs_after, blobs_before);
        assert_eq!(store.get_run(&run.id).unwrap().status, "running");
        assert_eq!(store.get_run(&run.id).unwrap().generation, "0");
    }

    #[test]
    fn oversized_completed_run_rolls_back_history_and_leaves_run_running() {
        let project = Project::new();
        let mut store = project.open();
        let prompt = "p".repeat(MAX_BUFFER_BYTES);
        let run = start(&mut store, &prompt);
        let events_before = store.events(&run.id).unwrap().len();
        let head_before = run_last_event(&store.connection, &run.id.to_string()).unwrap();
        let blobs_before: i64 = store
            .connection
            .query_row("SELECT count(*) FROM blobs", [], |r| r.get(0))
            .unwrap();
        // The completion event alone fits. The returned Run also includes its
        // original prompt, making the complete response too large.
        let answer = "a".repeat(MAX_FRAME_BYTES - MAX_BUFFER_BYTES / 2);
        let error = store
            .complete_run(&run.id.to_string(), "0", &answer, &messages())
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("serialized completed run exceeds")
        );
        let current = store.get_run(&run.id).unwrap();
        assert_eq!(current.status, "running");
        assert_eq!(current.generation, "0");
        assert!(current.answer.is_none());
        assert_eq!(store.events(&run.id).unwrap().len(), events_before);
        assert_eq!(
            run_last_event(&store.connection, &run.id.to_string()).unwrap(),
            head_before
        );
        let blobs_after: i64 = store
            .connection
            .query_row("SELECT count(*) FROM blobs", [], |r| r.get(0))
            .unwrap();
        assert_eq!(blobs_after, blobs_before);
    }
}
