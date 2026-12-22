// Adapted from Zed crates/language/src/buffer.rs. See ../README.md.
// SPDX-License-Identifier: GPL-3.0-or-later

use std::sync::{Arc, Weak};
use std::time::Duration;

use anyhow::{Result, ensure};
use coordinates::EditBatch;

use crate::{DiagnosticSet, Language, SyntaxMap};

/// A mutable projection. Loro owns publication, history and undo.
pub struct Buffer {
    current: BufferSnapshot,
}

/// Sharing either variant preserves the exact identity of the text preimage.
#[derive(Clone)]
pub struct BufferSnapshot {
    projection: Projection,
    change: Option<Arc<Change>>,
    pub(crate) diagnostics: Option<Arc<DiagnosticSet>>,
}

#[derive(Clone)]
enum Projection {
    Plain(Arc<text::BufferSnapshot>),
    Parsed(Arc<SyntaxMap>),
}

// Only the immediately preceding projection can supply an incremental tree.
// This hint retains neither the previous rope nor a chain of snapshots.
struct Change {
    base: Weak<text::BufferSnapshot>,
    edits: Box<[tree_sitter::InputEdit]>,
}

impl Buffer {
    /// A new checkout or unrelated projection starts with a fresh tree.
    pub fn new(
        text: text::BufferSnapshot,
        language: Option<Arc<Language>>,
        budget: Duration,
    ) -> Result<Self> {
        Ok(Self {
            current: BufferSnapshot::plain(text).with_language(language, budget)?,
        })
    }

    pub fn snapshot(&self) -> BufferSnapshot {
        self.current.clone()
    }

    /// Switching languages never edits the text. Only the same immutable
    /// language instance can skip the full parse, even for equal names.
    pub fn set_language(
        &mut self,
        language: Option<Arc<Language>>,
        budget: Duration,
    ) -> Result<()> {
        match (self.current.language(), &language) {
            (None, None) => return Ok(()),
            (Some(old), Some(new)) if Arc::ptr_eq(old, new) => return Ok(()),
            _ => {}
        }
        self.current = self.current.with_language(language, budget)?;
        Ok(())
    }

    /// Prepare the full postimage before replacing either text or syntax.
    /// Build the batch from a retained snapshot of this buffer.
    pub fn apply_edits(&mut self, batch: &EditBatch<'_, '_>, budget: Duration) -> Result<()> {
        self.current = self.current.edited(batch, budget)?;
        Ok(())
    }
}

impl BufferSnapshot {
    /// Build a projection without requiring a grammar or starting a parser.
    pub fn plain(text: text::BufferSnapshot) -> Self {
        Self {
            projection: Projection::Plain(Arc::new(text)),
            change: None,
            diagnostics: None,
        }
    }

    /// Derive a revision without mutating the source. Plain projections defer
    /// parsing until a reader selects a language, so optional syntax can never
    /// prevent the workspace from accepting a valid edit.
    pub fn edited(&self, batch: &EditBatch<'_, '_>, budget: Duration) -> Result<Self> {
        ensure!(
            std::ptr::eq(self.text(), batch.preimage()),
            "edit batch belongs to a different text projection"
        );
        let text = Arc::new(batch.snapshot()?);
        let edits: Box<[_]> = batch.syntax_edits().collect();
        let projection = match &self.projection {
            Projection::Parsed(map) => Projection::Parsed(Arc::new(map.reparse(
                edits.iter().copied(),
                text,
                budget,
            )?)),
            Projection::Plain(_) => Projection::Plain(text),
        };
        Ok(Self {
            projection,
            change: Some(Arc::new(Change {
                base: Arc::downgrade(self.shared_text()),
                edits,
            })),
            diagnostics: None,
        })
    }

    pub(crate) fn edits_since(&self, base: &Self) -> Option<&[tree_sitter::InputEdit]> {
        let change = self.change.as_ref()?;
        change
            .base
            .ptr_eq(&Arc::downgrade(base.shared_text()))
            .then_some(&change.edits)
    }

    /// Only an accepted publication on this exact mirror can supply this set.
    /// None means no versioned result yet. An empty set is an explicit clear.
    pub fn diagnostics(&self) -> Option<&DiagnosticSet> {
        self.diagnostics.as_deref()
    }

    /// Semantic caches are independent of server lifetime and generation.
    pub fn without_diagnostics(&self) -> Self {
        Self {
            diagnostics: None,
            ..self.clone()
        }
    }

    /// Select syntax on this exact text allocation. A prior result is a hint,
    /// never authority to substitute another document or grammar.
    pub fn parsed(
        &self,
        language: Arc<Language>,
        previous: Option<&Self>,
        budget: Duration,
    ) -> Result<Self> {
        for candidate in std::iter::once(self).chain(previous) {
            if let Projection::Parsed(map) = &candidate.projection
                && Arc::ptr_eq(map.language(), &language)
            {
                if Arc::ptr_eq(self.shared_text(), &map.text) {
                    return Ok(Self {
                        projection: candidate.projection.clone(),
                        ..self.clone()
                    });
                }
                if let Some(edits) = self.edits_since(candidate) {
                    let next =
                        map.reparse(edits.iter().copied(), self.shared_text().clone(), budget)?;
                    return Ok(Self {
                        projection: Projection::Parsed(Arc::new(next)),
                        ..self.clone()
                    });
                }
            }
        }
        self.with_language(Some(language), budget)
    }

    /// A failed or unavailable binding cannot expose another grammar’s tree.
    pub fn without_syntax(&self) -> Self {
        Self {
            projection: Projection::Plain(self.shared_text().clone()),
            ..self.clone()
        }
    }

    fn with_language(&self, language: Option<Arc<Language>>, budget: Duration) -> Result<Self> {
        let Some(language) = language else {
            return Ok(self.without_syntax());
        };
        let map = SyntaxMap::new(self.shared_text().clone(), language, budget)?;
        Ok(Self {
            projection: Projection::Parsed(Arc::new(map)),
            ..self.clone()
        })
    }

    fn shared_text(&self) -> &Arc<text::BufferSnapshot> {
        match &self.projection {
            Projection::Plain(text) => text,
            Projection::Parsed(map) => &map.text,
        }
    }

    pub fn text(&self) -> &text::BufferSnapshot {
        self.shared_text()
    }

    pub fn syntax(&self) -> Option<&SyntaxMap> {
        match &self.projection {
            Projection::Plain(_) => None,
            Projection::Parsed(map) => Some(map),
        }
    }

    pub fn language(&self) -> Option<&Arc<Language>> {
        self.syntax().map(SyntaxMap::language)
    }
}
