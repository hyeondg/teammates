//! Durable automation records and review evidence.
//! IDs reference the issuing store. Reading a record never grants access.
//! Creating a proposal requires a running generation checked in the write transaction.
use anyhow::Result;
use protocol::{
    Actor, ActorKind, ContentHash, DocumentId, EventId, Identifier, MAX_BUFFER_BYTES, ProjectPath,
    ProposalId, RandomId, RunId, SnapshotId,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Transient workspace input. Only binding it to a run allocates a capture ID.
#[derive(Debug, PartialEq, Eq)]
pub struct CaptureInput {
    pub source: Identifier<DocumentId>,
    pub path: ProjectPath,
    pub text: String,
}

impl CaptureInput {
    pub(super) fn bind(self, run_id: RunId) -> Result<CapturedDocument> {
        CapturedDocument::new(SnapshotId::random(), run_id, self)
    }
}

/// Immutable execution evidence. The pin fixes the checkout, the digest fixes the
/// bytes, and the capture ID identifies this particular run observation.
#[derive(Debug, PartialEq, Eq)]
pub struct CapturedDocument {
    id: SnapshotId,
    run_id: RunId,
    input: CaptureInput,
    content_hash: ContentHash,
}

impl CapturedDocument {
    fn new(id: SnapshotId, run_id: RunId, input: CaptureInput) -> Result<Self> {
        anyhow::ensure!(
            input.text.len() <= MAX_BUFFER_BYTES && !input.text.contains('\0'),
            "invalid_params: invalid capture body"
        );
        let content_hash = ContentHash::digest(input.text.as_bytes());
        Ok(Self {
            id,
            run_id,
            input,
            content_hash,
        })
    }

    pub(super) fn restore(
        id: SnapshotId,
        run_id: RunId,
        input: CaptureInput,
        expected: ContentHash,
    ) -> Result<Self> {
        let capture = Self::new(id, run_id, input)?;
        anyhow::ensure!(
            capture.content_hash == expected,
            "storage: corrupted snapshot blob"
        );
        Ok(capture)
    }

    pub(super) fn validate_context(&self, context: &Value) -> Result<()> {
        let source = self.source();
        anyhow::ensure!(
            context["document_id"] == source.uuid.to_string()
                && context["thread_id"] == source.version.thread_id.to_string()
                && context["frontiers"] == protocol::encode_frontiers(&source.version.frontiers)
                && context["path"] == self.path().as_str()
                && context["content_hash"] == self.content_hash().as_str(),
            "source_mismatch: capture differs from pinned assignment"
        );
        Ok(())
    }

    pub fn id(&self) -> SnapshotId {
        self.id
    }
    pub fn run_id(&self) -> RunId {
        self.run_id
    }
    pub fn source(&self) -> &Identifier<DocumentId> {
        &self.input.source
    }
    pub fn path(&self) -> &ProjectPath {
        &self.input.path
    }
    pub fn text(&self) -> &str {
        &self.input.text
    }
    pub fn content_hash(&self) -> &ContentHash {
        &self.content_hash
    }
}

/// Only the proposal projection expands captured text into lines. Splitting on
/// LF preserves the trailing empty segment, including for an empty document.
#[derive(Serialize)]
struct CaptureView<'a> {
    id: SnapshotId,
    run_id: RunId,
    path: &'a ProjectPath,
    lines: Vec<&'a str>,
    content_hash: &'a ContentHash,
    document_id: DocumentId,
    thread_id: protocol::ThreadId,
    frontiers: String,
}

impl CapturedDocument {
    fn serialize_base<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let source = self.source();
        CaptureView {
            id: self.id,
            run_id: self.run_id,
            path: self.path(),
            lines: self.text().split('\n').collect(),
            content_hash: self.content_hash(),
            document_id: source.uuid,
            thread_id: source.version.thread_id,
            frontiers: protocol::encode_frontiers(&source.version.frontiers),
        }
        .serialize(serializer)
    }
}

/// Listing projection. Discovery excludes private automation runs.
#[derive(Debug, Serialize)]
pub struct RunSummary {
    pub id: RunId,
    pub execution_label: protocol::ExecutionLabel,
    pub status: String,
    pub created_at: String,
}

/// An execution attempt pinned to an immutable capture.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Run {
    pub id: RunId,
    pub snapshot_id: SnapshotId,
    pub prompt: String,
    pub execution_label: protocol::ExecutionLabel,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub actor: Option<Actor>,
    pub status: String,
    pub generation: String,
    pub answer: Option<String>,
}

impl Run {
    /// Missing historical attribution and human identities cannot authorize agent tools.
    pub fn agent(&self) -> Result<&Actor> {
        self.actor
            .as_ref()
            .filter(|actor| matches!(actor.kind, ActorKind::Agent { .. }))
            .ok_or_else(|| anyhow::anyhow!("permission_denied: missing agent identity"))
    }
}

/// A proposed edit remains bound to the issuing run generation and capture.
#[derive(Debug, Serialize)]
pub struct Proposal {
    pub id: ProposalId,
    pub run_id: RunId,
    pub run_generation: String,
    /// Exact capture against which the edit was proposed.
    #[serde(serialize_with = "CapturedDocument::serialize_base")]
    pub base: CapturedDocument,
    /// Complete replacement using the base capture's line representation.
    pub replacement_lines: Vec<String>,
    pub reason: String,
    pub status: String,
}

impl Proposal {
    /// A trailing empty line preserves a final newline.
    pub fn replacement_text(&self) -> String {
        self.replacement_lines.join("\n")
    }
}

/// Every journal entry, including capture, belongs to one execution attempt.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Event {
    pub sequence: String,
    pub id: EventId,
    pub run_id: RunId,
    pub kind: String,
    pub payload: Value,
    pub created_at: String,
}
