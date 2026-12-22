// Adapted from Zed crates/language/src/buffer.rs. See ../README.md.
// SPDX-License-Identifier: GPL-3.0-or-later

use std::sync::Arc;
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
    Plain(Arc<text::BufferSnapshot>),
    Parsed(Arc<SyntaxMap>),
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
        ensure!(
            std::ptr::eq(self.current.text(), batch.preimage()),
            "edit batch belongs to a different text projection"
        );
        let text = Arc::new(batch.snapshot()?);
        self.current = BufferSnapshot(match self.current.syntax() {
            Some(map) => Projection::Parsed(Arc::new(map.reparse(batch, text, budget)?)),
            None => Projection::Plain(text),
        });
        Ok(())
    }
}

impl BufferSnapshot {
    fn build(
        text: Arc<text::BufferSnapshot>,
        language: Option<Arc<Language>>,
        budget: Duration,
    ) -> Result<Self> {
        Ok(Self(match language {
            Some(language) => Projection::Parsed(Arc::new(SyntaxMap::new(text, language, budget)?)),
            None => Projection::Plain(text),
        }))
    }

    fn shared_text(&self) -> &Arc<text::BufferSnapshot> {
        match &self.0 {
            Projection::Plain(text) => text,
            Projection::Parsed(map) => &map.text,
        }
    }

    pub fn text(&self) -> &text::BufferSnapshot {
        self.shared_text()
    }

    pub fn syntax(&self) -> Option<&SyntaxMap> {
        match &self.0 {
            Projection::Plain(_) => None,
            Projection::Parsed(map) => Some(map),
        }
    }

    pub fn language(&self) -> Option<&Arc<Language>> {
        self.syntax().map(SyntaxMap::language)
    }
}
