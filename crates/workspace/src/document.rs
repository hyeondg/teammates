use std::fmt;
use std::ops::{Deref, Range};
use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{Context, Result, ensure};
use language::BufferSnapshot;
use protocol::{DocumentId, Identifier, MAX_BUFFER_BYTES, Version};
use serde::ser::{SerializeStruct, Serializer};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use text::{Buffer, BufferId, LineEnding, ReplicaId, Rope};

use super::{hash, validate_text};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct DocumentRecord {
    pub(super) document_id: DocumentId,
    pub(super) path: PathBuf,
    pub(super) created_at: String,
}

pub use coordinates::Edit;

/// A shared [`Document`] paired with the thread frontiers at which it was read.
///
/// Dereferences to the document. Cloning the view shares its buffer.
/// A document can be shared by multiple workspace versions.
#[derive(Clone)]
pub struct DocumentView {
    /// Snapshot shared with other readers.
    pub document: Arc<Document>,
    /// Checkout at which selections refer to this document. Serde emits its opaque token.
    pub version: Version,
}

impl DocumentView {
    /// Bind occurrence identities to this view even when another publication
    /// shares the same underlying document.
    pub fn semantic_snapshot(
        &self,
        index: &semantic::SemanticIndex,
    ) -> Result<semantic::SemanticSnapshot> {
        self.document
            .semantic_snapshot_at(index, &protocol::encode_frontiers(&self.version.frontiers))
    }

    /// Retains the exact document checkout without keeping its buffer alive.
    pub fn identifier(&self) -> Identifier<DocumentId> {
        Identifier {
            uuid: self.id,
            version: self.version.clone(),
        }
    }
}

impl Deref for DocumentView {
    type Target = Document;

    fn deref(&self) -> &Document {
        &self.document
    }
}

impl fmt::Debug for DocumentView {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("DocumentView")
            .field("id", &self.id)
            .field("version", &self.version)
            .finish()
    }
}

impl Serialize for DocumentView {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut view = serializer.serialize_struct("DocumentView", 10)?;
        view.serialize_field("document_id", &self.id)?;
        view.serialize_field("path", &self.path)?;
        view.serialize_field("text", &format_args!("{}", self.rope()))?;
        view.serialize_field("thread_id", &self.version.thread_id)?;
        view.serialize_field(
            "frontiers",
            &protocol::encode_frontiers(&self.version.frontiers),
        )?;
        view.serialize_field("content_hash", &self.content_hash)?;
        view.serialize_field("byte_length", &self.byte_length())?;
        view.serialize_field("line_count", &self.line_count())?;
        view.serialize_field("path_candidates", &self.path_candidates)?;
        view.serialize_field("retired", &self.retired)?;
        view.end()
    }
}

/// An immutable text snapshot keyed by document ID across renames.
///
/// Use [`Self::rope`] to avoid copying the entire buffer and [`Self::text_in`]
/// for a validated selection. Use [`DocumentView`] to retain the thread frontiers.
#[derive(Clone)]
pub struct Document {
    /// Stable document identity, independent of the path and text.
    pub id: DocumentId,
    /// Projected project-relative path. Check [`Self::path_candidates`] for conflicts.
    pub path: PathBuf,
    /// Competing path claims for this document. Other documents can claim the same path.
    pub path_candidates: Vec<PathBuf>,
    /// Whether the document has been withdrawn from the active file set.
    pub retired: bool,
    /// Lowercase hexadecimal SHA-256 digest of the text bytes.
    pub content_hash: String,
    buffer: BufferSnapshot,
}

impl Document {
    pub(super) fn new(
        id: DocumentId,
        path: PathBuf,
        paths: Vec<PathBuf>,
        retired: bool,
        text: &str,
    ) -> Result<Self> {
        validate_text(text, MAX_BUFFER_BYTES, "document text")?;
        // Zed needs a local nonzero u64. Loro keys use the full stable document UUID.
        let local_id = BufferId::new(id.buffer_number())?;
        let buffer = Buffer::new_normalized(
            ReplicaId::LOCAL,
            local_id,
            LineEnding::Unix,
            Rope::from(text),
        );
        Ok(Self {
            id,
            path,
            path_candidates: paths,
            retired,
            content_hash: hash(text.as_bytes()),
            buffer: BufferSnapshot::plain(buffer.into_snapshot()),
        })
    }

    /// Borrows the immutable text used for edits, syntax and LSP coordinates.
    pub fn snapshot(&self) -> &BufferSnapshot {
        &self.buffer
    }

    /// For hosts such as LSP mirrors which pin the checkout separately.
    /// The supplied frontier must belong to the same checkout as this document.
    pub fn semantic_snapshot_at(
        &self,
        index: &semantic::SemanticIndex,
        frontiers: &str,
    ) -> Result<semantic::SemanticSnapshot> {
        index.snapshot(
            &self.id.to_string(),
            self.path_str()?,
            frontiers,
            self.snapshot(),
        )
    }

    /// Borrows the projected path as UTF-8.
    ///
    /// # Errors
    ///
    /// Fails if the path cannot be represented as UTF-8.
    pub fn path_str(&self) -> Result<&str> {
        self.path
            .to_str()
            .context("invalid_params: document path must be UTF-8")
    }

    /// Borrows the underlying rope without allocating a contiguous string.
    pub fn rope(&self) -> &Rope {
        self.buffer.text().as_rope()
    }

    /// Returns the UTF-8 byte length, also the largest valid selection endpoint.
    pub fn byte_length(&self) -> usize {
        self.buffer.text().len()
    }

    /// Counts lines, including the empty line after a final newline. Empty text has one line.
    pub fn line_count(&self) -> usize {
        coordinates::line_count(self.rope())
    }

    /// Copies the entire snapshot into a contiguous string.
    pub fn text(&self) -> String {
        self.buffer.text().text()
    }

    pub(super) fn validate_range(&self, range: &Range<usize>) -> Result<()> {
        coordinates::validate(self.rope(), range)
    }

    /// Copies a half-open UTF-8 byte range. An empty range returns an empty string.
    ///
    /// # Errors
    ///
    /// Fails if the range is reversed, exceeds the buffer, or splits a UTF-8 code point.
    pub fn text_in(&self, range: Range<usize>) -> Result<String> {
        coordinates::text_in(self.rope(), range)
    }

    pub(super) fn edited(&self, batch: &coordinates::EditBatch<'_, '_>) -> Result<Arc<Self>> {
        // The owner stages text only. A reader selects the grammar after publication.
        let buffer = self.buffer.edited(batch, std::time::Duration::ZERO)?;
        let mut digest = Sha256::new();
        let mut carriage_return = false;
        for chunk in buffer.text().as_rope().chunks() {
            ensure!(
                !(carriage_return && chunk.starts_with('\n')) && !chunk.contains("\r\n"),
                "postimage: invalid normalized result"
            );
            carriage_return = chunk.ends_with('\r');
            digest.update(chunk.as_bytes());
        }
        Ok(Arc::new(Self {
            buffer,
            content_hash: protocol::ContentHash::finish(digest).into_string(),
            ..self.clone()
        }))
    }

    pub(super) fn view(self: &Arc<Self>, version: Version) -> DocumentView {
        DocumentView {
            document: Arc::clone(self),
            version,
        }
    }
}

#[cfg(test)]
mod tests {
    use protocol::{Method, RandomId};
    use serde_json::json;
    use text::{Point, PointUtf16};

    use super::*;
    use crate::string;
    use crate::test_support::TestWorkspace;

    #[test]
    fn annotation_syntax_and_server_ranges_share_one_revision_through_undo() -> Result<()> {
        use coordinates::lsp::Encoding;
        use language::{LspMirror, SyncKind};
        use protocol::ServerGenerationId;

        let mut owner = TestWorkspace::new();
        let file = owner.create("demo.rs", "/*🙂*/ fn café() {}\nfn keep() {}\n");
        let id = string(&file, "document_id")?;
        let index = semantic::SemanticIndex::fixture(
            "rust",
            tree_sitter_rust::LANGUAGE.into(),
            Some("(function_item name: (identifier) @name) @definition.function"),
        )?;
        let initial = owner.read(id);
        let syntax = initial.semantic_snapshot(&index)?;
        let generation = ServerGenerationId::random();
        let uri = "file:///project/demo.rs";
        let mirror = LspMirror::open(
            generation,
            uri,
            initial.id,
            Encoding::Utf16,
            1,
            syntax.buffer(),
        )?;
        let selection = json!({"start":{"line":0,"character":10},"end":{"line":0,"character":14}});
        let range = mirror
            .range_from_lsp(&selection)
            .context("initial selection")?;
        assert_eq!(initial.text_in(range.clone())?, "café");
        owner.request(
            Method::AnnotationCreate,
            json!({
                "document_id":id,"frontiers":file["frontiers"],"start":range.start,"end":range.end,
                "body":"Track the original name",
            }),
        );
        let annotated = owner.read(id);
        let tagged = annotated.semantic_snapshot(&index)?;
        assert_ne!(tagged.evidence().frontiers, syntax.evidence().frontiers);
        assert!(
            mirror
                .change(tagged.buffer(), SyncKind::Incremental)?
                .is_none()
        );

        owner.request(Method::DocumentEdit, json!({
            "document_id":id,"base_frontiers":tagged.evidence().frontiers,
            "edits":[{"start":0,"end":0,"text":"// 한\n"},{"start":range.end,"end":range.end,"text":"_new"}]
        }));
        let after = owner.read(id);
        let parsed = after.semantic_snapshot(&index)?;
        let (mut next, params) = mirror
            .change(parsed.buffer(), SyncKind::Incremental)?
            .context("missing change")?;
        assert_eq!(
            params["contentChanges"]
                .as_array()
                .context("changes")?
                .len(),
            2
        );
        assert_eq!(
            params["contentChanges"][0]["range"]["start"],
            selection["end"]
        );
        let name = parsed
            .evidence()
            .occurrences
            .first()
            .and_then(|item| item.name_range.clone())
            .context("missing name")?;
        assert_eq!(after.text_in(name.clone())?, "café_new");
        let spans =
            owner
                .workspace
                .primary()
                .annotations_in(id, &after.version.frontiers, name.clone())?;
        let [span] = spans.as_slice() else {
            anyhow::bail!("expected the original annotation");
        };
        assert_eq!(span.range, 19..24);
        assert_eq!(after.text_in(span.range.clone())?, "café");
        let diagnostic = json!({"uri":uri,"version":2,"diagnostics":[{
            "range":{"start":{"line":1,"character":10},"end":{"line":1,"character":18}},
            "message":"renamed"
        }]});
        assert!(next.publish_diagnostics(generation, &diagnostic)?);
        let pinned = next.snapshot().clone();
        let diagnostics = pinned.diagnostics().context("missing diagnostics")?;
        assert_eq!(
            diagnostics
                .in_range(span.range.clone())
                .next()
                .context("missing overlap")?
                .range,
            name
        );
        assert!(parsed.buffer().diagnostics().is_none());
        assert!(std::ptr::eq(pinned.text(), after.snapshot().text()));
        let cached =
            index.snapshot(id, after.path_str()?, &parsed.evidence().frontiers, &pinned)?;
        assert!(cached.buffer().diagnostics().is_none());
        assert!(std::ptr::eq(cached.evidence(), parsed.evidence()));

        owner.request(Method::DocumentUndo, json!({"document_id":id}));
        let undone = owner.read(id);
        assert_eq!(undone.text(), initial.text());
        let (mut restored, _) = next
            .change(undone.snapshot(), SyncKind::Incremental)?
            .context("undo change")?;
        assert_eq!(restored.version(), 3);
        assert!(!restored.publish_diagnostics(generation, &diagnostic)?);
        assert!(restored.snapshot().diagnostics().is_none());
        assert_eq!(restored.range_from_lsp(&selection), Some(range));
        assert_eq!(diagnostics.iter().count(), 1);
        let history = owner.workspace.primary().document_at(&after.identifier())?;
        assert_eq!(
            history.semantic_snapshot(&index)?.evidence().content_hash,
            after.content_hash
        );
        assert!(history.snapshot().diagnostics().is_none());
        Ok(())
    }

    #[test]
    fn syntax_follows_published_edits_and_survives_history_and_restart() -> Result<()> {
        let mut replica = TestWorkspace::new();
        let source = "fn a() {}\nfn b() {}\nfn c() {}\nfn d() {}\n";
        let file = replica.create("demo.rs", source);
        let id = string(&file, "document_id")?;
        let index = semantic::SemanticIndex::fixture(
            "rust",
            tree_sitter_rust::LANGUAGE.into(),
            Some("(function_item name: (identifier) @name) @definition.function"),
        )?;
        let before = replica.read(id);
        let original = before.semantic_snapshot(&index)?;
        assert_eq!(
            original.evidence().frontiers,
            protocol::encode_frontiers(&before.version.frontiers)
        );
        assert!(before.snapshot().syntax().is_none());
        assert!(std::ptr::eq(
            before.snapshot().text(),
            original.buffer().text()
        ));
        let old = original
            .buffer()
            .syntax()
            .context("original map")?
            .node()
            .named_child(2)
            .context("third function")?;
        replica.edit(id, 3..4, "café");
        let after = replica.read(id);
        let parsed = after.semantic_snapshot(&index)?;
        let moved = parsed
            .buffer()
            .syntax()
            .context("updated map")?
            .node()
            .named_child(2)
            .context("third function")?;
        // Both trees are live. A shared node verifies actual incremental reuse.
        assert_eq!(old.id(), moved.id());
        assert_eq!(old.start_byte() + 4, moved.start_byte());
        assert_eq!(parsed.evidence().content_hash, after.content_hash);
        assert_eq!(
            parsed
                .evidence()
                .occurrences
                .first()
                .context("renamed")?
                .name,
            "café"
        );
        let history = replica
            .workspace
            .primary()
            .document_at(&before.identifier())?;
        let earlier = history.semantic_snapshot(&index)?;
        assert_eq!(earlier.evidence().text, source);
        assert_eq!(
            earlier
                .evidence()
                .occurrences
                .first()
                .context("previous")?
                .name,
            "a"
        );
        replica.restart();
        let restored = replica.read(id);
        let fresh = restored.semantic_snapshot(&index)?;
        assert!(std::ptr::eq(
            fresh.buffer().text(),
            restored.snapshot().text()
        ));
        assert_eq!(
            serde_json::to_value(fresh.evidence())?,
            serde_json::to_value(parsed.evidence())?
        );
        assert_eq!(original.evidence().text, source);
        Ok(())
    }

    #[test]
    fn views_share_the_pinned_document_and_serialize_the_original_version() -> Result<()> {
        let mut replica = TestWorkspace::new();
        let file = replica.create("demo.txt", "a한🙂\n");
        let id = string(&file, "document_id")?;
        let view = replica.workspace.primary().document(id, None)?;
        let original = replica.workspace.primary().document(id, None)?.document;
        assert!(Arc::ptr_eq(&view.document, &original));
        assert!(Arc::ptr_eq(&view.clone().document, &original));

        replica.edit(id, 1..8, "");
        let head = replica.workspace.primary().document(id, None)?;
        assert!(!Arc::ptr_eq(&view.document, &head.document));
        let pin = view.identifier();
        assert_eq!(pin.uuid, head.id);
        assert_ne!(pin.version.frontiers, head.version.frontiers);
        assert_eq!(
            replica.workspace.primary().document_at(&pin)?.text(),
            view.text()
        );
        let other = TestWorkspace::new();
        assert!(other.workspace.primary().document_at(&pin).is_err());
        assert_eq!(head.text(), "a\n");
        assert_eq!(
            serde_json::to_value(&view)?,
            json!({
                "document_id":id, "path":"demo.txt", "path_candidates":["demo.txt"], "retired":false,
                "text":"a한🙂\n", "thread_id":view.version.thread_id,"frontiers":file["frontiers"], "content_hash":file["content_hash"],
                "byte_length":9, "line_count":2
            })
        );
        Ok(())
    }

    #[test]
    fn staged_edits_keep_the_preimage_and_round_trip_through_loro() -> Result<()> {
        let mut replica = TestWorkspace::new();
        let prefix = "a한🙂".repeat(1000);
        let input = format!("{prefix}\nlast");
        let file = replica.create("demo.txt", &input);
        let id = string(&file, "document_id")?;
        let initial = replica.workspace.primary().document(id, None)?.document;
        assert_eq!(initial.id, DocumentId::parse(id, "document_id")?);
        assert!(initial.rope().chunks().count() > 1);
        assert_eq!(
            initial.rope().offset_to_point(prefix.len()),
            Point::new(0, 8000)
        );
        assert_eq!(
            initial.rope().offset_to_point_utf16(prefix.len()),
            PointUtf16::new(0, 4000)
        );
        let result = replica.workspace.request(
            Method::DocumentEdit,
            json!({
                "op_id":protocol::OperationId::random(),"document_id":id,"base_frontiers":file["frontiers"],
                "edits":[{"start":8001,"end":8005,"text":"마지막"},{"start":1,"end":8,"text":"🙂\n"}]
            }),
        )?;
        let expected = format!("a🙂\n{}\n마지막", "a한🙂".repeat(999));
        let head = replica.workspace.primary().document(id, None)?.document;
        assert_eq!(result["text"], expected);
        assert_eq!(result["line_count"], 3);
        assert_eq!(head.content_hash, hash(expected.as_bytes()));
        assert_eq!(head.id, initial.id);
        assert_eq!(initial.text(), input);
        replica.restart();
        let restored = replica.workspace.primary().document(id, None)?.document;
        assert_eq!(restored.id, head.id);
        assert_eq!(restored.text(), expected);
        assert_eq!(restored.rope().max_point(), head.rope().max_point());
        Ok(())
    }

    #[test]
    fn standalone_carriage_return_is_preserved_and_crlf_splices_are_atomic() -> Result<()> {
        let mut replica = TestWorkspace::new();
        let file = replica.create("demo.txt", "hello");
        let id = string(&file, "document_id")?;
        replica.edit(id, 5..5, "\r");
        let before = replica.read(id);
        assert_eq!(before.text(), "hello\r");
        let result = replica.workspace.request(
            Method::DocumentEdit,
            json!({
                "op_id":protocol::OperationId::random(), "document_id":id,"base_frontiers":protocol::encode_frontiers(&before.version.frontiers),
                "edits":[{"start":6,"end":6,"text":"\n"}]
            }),
        );
        assert!(result.is_err());
        assert_eq!(replica.read(id).version.frontiers, before.version.frontiers);
        assert_eq!(replica.read(id).text(), before.text());
        Ok(())
    }
}
