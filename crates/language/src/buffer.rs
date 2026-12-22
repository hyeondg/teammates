// Adapted from Zed crates/language/src/buffer.rs. See ../README.md.
// SPDX-License-Identifier: GPL-3.0-or-later

use std::sync::{Arc, Weak};
use std::time::Duration;

use anyhow::{Result, ensure};
use coordinates::EditBatch;

use crate::{Language, SyntaxMap};

/// A mutable projection. Loro owns publication, history and undo.
pub struct Buffer {
    current: BufferSnapshot,
}

/// Sharing either variant preserves the exact identity of the text preimage.
#[derive(Clone)]
pub struct BufferSnapshot(Projection);

#[derive(Clone)]
enum Projection {
    Plain {
        text: Arc<text::BufferSnapshot>,
        change: Option<Arc<Change>>,
    },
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
            current: BufferSnapshot::build(Arc::new(text), language, budget)?,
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
        self.current =
            BufferSnapshot::build(Arc::clone(self.current.shared_text()), language, budget)?;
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
        Self(Projection::Plain {
            text: Arc::new(text),
            change: None,
        })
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
        Ok(Self(match &self.0 {
            Projection::Parsed(map) => {
                Projection::Parsed(Arc::new(map.reparse(batch.syntax_edits(), text, budget)?))
            }
            Projection::Plain { text: base, .. } => Projection::Plain {
                text,
                change: Some(Arc::new(Change {
                    base: Arc::downgrade(base),
                    edits: batch.syntax_edits().collect(),
                })),
            },
        }))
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
            if let Projection::Parsed(map) = &candidate.0
                && Arc::ptr_eq(map.language(), &language)
            {
                if Arc::ptr_eq(self.shared_text(), &map.text) {
                    return Ok(candidate.clone());
                }
                if let Projection::Plain {
                    text,
                    change: Some(change),
                } = &self.0
                    && change.base.ptr_eq(&Arc::downgrade(&map.text))
                {
                    let next =
                        map.reparse(change.edits.iter().copied(), Arc::clone(text), budget)?;
                    return Ok(Self(Projection::Parsed(Arc::new(next))));
                }
            }
        }
        Self::build(Arc::clone(self.shared_text()), Some(language), budget)
    }

    /// A failed or unavailable binding cannot expose another grammar’s tree.
    pub fn without_syntax(&self) -> Self {
        match &self.0 {
            Projection::Plain { .. } => self.clone(),
            Projection::Parsed(map) => Self(Projection::Plain {
                text: Arc::clone(&map.text),
                change: None,
            }),
        }
    }

    fn build(
        text: Arc<text::BufferSnapshot>,
        language: Option<Arc<Language>>,
        budget: Duration,
    ) -> Result<Self> {
        Ok(Self(match language {
            Some(language) => Projection::Parsed(Arc::new(SyntaxMap::new(text, language, budget)?)),
            None => Projection::Plain { text, change: None },
        }))
    }

    fn shared_text(&self) -> &Arc<text::BufferSnapshot> {
        match &self.0 {
            Projection::Plain { text, .. } => text,
            Projection::Parsed(map) => &map.text,
        }
    }

    pub fn text(&self) -> &text::BufferSnapshot {
        self.shared_text()
    }

    pub fn syntax(&self) -> Option<&SyntaxMap> {
        match &self.0 {
            Projection::Plain { .. } => None,
            Projection::Parsed(map) => Some(map),
        }
    }

    pub fn language(&self) -> Option<&Arc<Language>> {
        self.syntax().map(SyntaxMap::language)
    }
}
