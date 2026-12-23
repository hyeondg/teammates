// Adapted from Zed crates/project/src/lsp_store.rs. See ../README.md.
// SPDX-License-Identifier: GPL-3.0-or-later

use std::sync::Arc;

use anyhow::{Context, Result, ensure};
use coordinates::lsp::Encoding;
use coordinates::{ByteRange, text_in};
use protocol::{DocumentId, ServerGenerationId};
use serde_json::{Value, json};

use crate::{BufferSnapshot, DiagnosticSet};

#[derive(Clone, Copy)]
pub enum SyncKind {
    Full,
    Incremental,
}

impl SyncKind {
    pub fn negotiate(sync: &Value) -> Result<Self> {
        ensure!(
            !sync.is_object() || sync["openClose"] == true,
            "server cannot open documents"
        );
        match sync.as_u64().or_else(|| sync["change"].as_u64()) {
            Some(1) => Ok(Self::Full),
            Some(2) => Ok(Self::Incremental),
            _ => anyhow::bail!("server cannot synchronize changes"),
        }
    }
}

/// A single open document in one server process. Only the owner assigns URI
/// and document identity. A version is local to the generation and URI.
#[derive(Clone)]
pub struct LspMirror {
    generation: ServerGenerationId,
    uri: Arc<str>,
    document_id: DocumentId,
    encoding: Encoding,
    version: i32,
    snapshot: BufferSnapshot,
}

impl LspMirror {
    pub fn open(
        generation: ServerGenerationId,
        uri: &str,
        document_id: DocumentId,
        encoding: Encoding,
        version: i32,
        input: &BufferSnapshot,
    ) -> Result<Self> {
        ensure!(version > 0, "invalid LSP version");
        Ok(Self {
            generation,
            uri: uri.into(),
            document_id,
            encoding,
            version,
            snapshot: input.without_diagnostics(),
        })
    }

    pub fn document_id(&self) -> DocumentId {
        self.document_id
    }

    pub fn generation(&self) -> ServerGenerationId {
        self.generation
    }

    pub fn version(&self) -> i32 {
        self.version
    }

    pub fn encoding(&self) -> Encoding {
        self.encoding
    }

    pub fn snapshot(&self) -> &BufferSnapshot {
        &self.snapshot
    }

    /// Use the encoding and the exact text of the same open document.
    pub fn range_from_lsp(&self, range: &Value) -> Option<ByteRange> {
        self.encoding.range_from_lsp(self.snapshot.text(), range)
    }

    pub fn point_to_lsp(&self, offset: usize) -> Result<Value> {
        self.encoding.point_to_lsp(self.snapshot.text(), offset)
    }

    /// Prepare a didChange without mutating any retained reader. If the
    /// transport fails while sending it the owner must discard the generation.
    pub fn change(&self, next: &BufferSnapshot, kind: SyncKind) -> Result<Option<(Self, Value)>> {
        let old = self.snapshot.text();
        let new = next.text();
        if std::ptr::eq(old, new) {
            return Ok(None);
        }
        let edits = next.edits_since(&self.snapshot);
        if old.len() == new.len() {
            // A matching batch proves the prefix and suffix are unchanged.
            // Compare the entire affected interval because several splices
            // with different lengths may jointly reproduce the original bytes.
            let range = match edits {
                Some([last, .., first]) => first.start_byte..last.old_end_byte,
                Some([only]) => only.start_byte..only.old_end_byte,
                _ => 0..old.len(),
            };
            if old
                .as_rope()
                .bytes_in_range(range.clone())
                .flatten()
                .eq(new.as_rope().bytes_in_range(range).flatten())
            {
                return Ok(None);
            }
        }
        let version = self
            .version
            .checked_add(1)
            .context("LSP version exhausted")?;
        let changes = match kind {
            SyncKind::Full => vec![json!({"text":new.text()})],
            SyncKind::Incremental => match edits {
                Some(edits) => {
                    // Walk unchanged suffixes backwards. Earlier replacements
                    // shift the inserted bytes in the postimage by their net lengths.
                    let (mut before, mut after) = (old.len(), new.len());
                    let mut changes = Vec::with_capacity(edits.len());
                    for edit in edits {
                        let end = after - (before - edit.old_end_byte);
                        let start = end - (edit.new_end_byte - edit.start_byte);
                        let range = self
                            .encoding
                            .range_to_lsp(old, edit.start_byte..edit.old_end_byte)?;
                        let replacement = text_in(new.as_rope(), start..end)?;
                        changes.push(json!({"range":range,"text":replacement}));
                        (before, after) = (edit.start_byte, start);
                    }
                    changes
                }
                None => vec![
                    json!({"range":self.encoding.range_to_lsp(old, 0..old.len())?,"text":new.text()}),
                ],
            },
        };
        let params =
            json!({"textDocument":{"uri":&*self.uri,"version":version},"contentChanges":changes});
        Ok(Some((
            Self {
                version,
                snapshot: next.without_diagnostics(),
                ..self.clone()
            },
            params,
        )))
    }

    /// Ignore unpinned or mismatched notifications, including delayed clears.
    /// Conversion is atomic so a malformed item cannot publish a partial set.
    pub fn publish_diagnostics(
        &mut self,
        generation: ServerGenerationId,
        params: &Value,
    ) -> Result<bool> {
        if generation != self.generation
            || params["uri"].as_str() != Some(self.uri.as_ref())
            || params["version"] != self.version
        {
            return Ok(false);
        }
        let set = DiagnosticSet::from_lsp(
            generation,
            self.document_id,
            self.version,
            self.encoding,
            self.snapshot.text(),
            &params["diagnostics"],
        )?;
        self.snapshot.diagnostics = Some(Arc::new(set));
        Ok(true)
    }
}
