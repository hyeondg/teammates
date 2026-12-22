// Adapted from Zed crates/language/src/diagnostic_set.rs. See ../README.md.
// SPDX-License-Identifier: GPL-3.0-or-later

use anyhow::{Context, Result, ensure};
use coordinates::lsp::Encoding;
use coordinates::{ByteRange, overlaps, search_end};
use protocol::{DocumentId, ServerGenerationId};
use serde::Serialize;
use serde_json::Value;
use sum_tree::{ContextLessSummary, Item, SumTree};

/// One immutable publication. Byte offsets are valid only on its paired snapshot.
/// An edit discards the entire set instead of moving diagnostics with the text.
#[derive(Clone, Debug)]
pub struct DiagnosticSet {
    pub generation: ServerGenerationId,
    pub document_id: DocumentId,
    pub version: i32,
    entries: SumTree<DiagnosticEntry>,
}

/// Only inert, bounded fields can leave the provider. In particular, related
/// URIs, opaque data and commands never become workspace evidence.
#[derive(Clone, Debug, Serialize)]
pub struct DiagnosticEntry {
    pub range: ByteRange,
    pub message: String,
    pub severity: Option<u8>,
    pub source: Option<String>,
    pub code: Option<Value>,
}

#[derive(Clone, Debug)]
pub struct Bounds(ByteRange);

impl ContextLessSummary for Bounds {
    fn zero() -> Self {
        Self(ByteRange {
            start: usize::MAX,
            end: 0,
        })
    }

    fn add_summary(&mut self, other: &Self) {
        self.0.start = self.0.start.min(other.0.start);
        self.0.end = self.0.end.max(other.0.end);
    }
}

impl Item for DiagnosticEntry {
    type Summary = Bounds;
    fn summary(&self, (): ()) -> Bounds {
        Bounds(self.range.start..search_end(&self.range))
    }
}

impl DiagnosticSet {
    pub(crate) fn from_lsp(
        generation: ServerGenerationId,
        document_id: DocumentId,
        version: i32,
        encoding: Encoding,
        snapshot: &text::BufferSnapshot,
        diagnostics: &Value,
    ) -> Result<Self> {
        let items = diagnostics
            .as_array()
            .context("expected a diagnostic array")?;
        ensure!(items.len() <= 512, "too many diagnostics");
        let mut entries = Vec::with_capacity(items.len());
        let mut bytes = 0;
        for item in items {
            let range = encoding
                .range_from_lsp(snapshot, &item["range"])
                .context("invalid diagnostic range")?;
            let message = item["message"]
                .as_str()
                .context("missing diagnostic message")?;
            let severity = match &item["severity"] {
                Value::Null => None,
                value => Some(
                    value
                        .as_u64()
                        .filter(|n| (1..=4).contains(n))
                        .context("invalid diagnostic severity")? as u8,
                ),
            };
            let source = item["source"].as_str();
            let code = item
                .get("code")
                .filter(|value| value.is_string() || value.as_i64().is_some());
            bytes += message.len()
                + source.map_or(0, str::len)
                + code.and_then(Value::as_str).map_or(0, str::len);
            ensure!(bytes <= 64 * 1024, "oversized diagnostic text");
            entries.push(DiagnosticEntry {
                range,
                message: message.to_owned(),
                severity,
                source: source.map(str::to_owned),
                code: code.cloned(),
            });
        }
        entries.sort_by_key(|entry| (entry.range.start, entry.range.end));
        Ok(Self {
            generation,
            document_id,
            version,
            entries: SumTree::from_iter(entries, ()),
        })
    }

    pub fn iter(&self) -> impl Iterator<Item = &DiagnosticEntry> {
        self.entries.iter()
    }

    /// Point selections and zero-width diagnostics share the workspace caret
    /// convention. Use `iter` for whole-document reads including EOF.
    pub fn in_range(&self, range: ByteRange) -> impl Iterator<Item = &DiagnosticEntry> {
        let start = range.start;
        let end = search_end(&range);
        self.entries
            .filter::<_, ()>((), move |bounds| {
                bounds.0.start < end && bounds.0.end > start
            })
            .filter(move |entry| overlaps(&entry.range, &range))
    }
}
