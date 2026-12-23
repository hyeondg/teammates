//! Bounded extraction results per profile. The paired language snapshot
//! is the only source of syntax for a subsequent edit.

use std::collections::VecDeque;

use super::SemanticSnapshot;

const MAX_DOCUMENTS: usize = 16;
const MAX_TEXT_BYTES: usize = 4 * 1024 * 1024;
const MAX_OCCURRENCES: usize = 50_000;

#[derive(Default)]
pub(super) struct EvidenceCache {
    entries: VecDeque<SemanticSnapshot>,
}

impl EvidenceCache {
    pub fn lookup(&mut self, id: &str, path: &str) -> Option<&mut SemanticSnapshot> {
        let position = self
            .entries
            .iter()
            .position(|entry| entry.evidence.document_id == id && entry.evidence.path == path)?;
        let entry = self.entries.remove(position)?;
        self.entries.push_front(entry);
        self.entries.front_mut()
    }

    pub fn insert(&mut self, entry: SemanticSnapshot) {
        // An entry that cannot fit by itself must not evict every live
        // document and force subsequent readers to cold-parse them all.
        let doc = &entry.evidence;
        if doc.text.len() > MAX_TEXT_BYTES
            || doc.occurrences.len() + doc.references.len() > MAX_OCCURRENCES
        {
            return;
        }
        self.entries
            .retain(|old| old.evidence.document_id != entry.evidence.document_id);
        self.entries.push_front(entry);
        let mut bytes = 0;
        let mut occurrences = 0;
        self.entries.truncate(MAX_DOCUMENTS);
        let keep = self
            .entries
            .iter()
            .take_while(|entry| {
                let doc = &entry.evidence;
                bytes += doc.text.len();
                occurrences += doc.occurrences.len() + doc.references.len();
                bytes <= MAX_TEXT_BYTES && occurrences <= MAX_OCCURRENCES
            })
            .count();
        self.entries.truncate(keep);
    }
}

#[cfg(test)]
mod tests {
    use anyhow::{Context, Result};

    use super::*;
    use crate::{SemanticIndex, projection};

    #[test]
    fn eviction_preserves_pinned_readers_and_skips_oversized_entries() -> Result<()> {
        let index = SemanticIndex::fixture("rust", tree_sitter_rust::LANGUAGE.into(), None)?;
        let mut cache = EvidenceCache::default();
        let source = projection("fn original() {}");
        let retained = index.snapshot("first", "first.rs", "v", &source)?;
        cache.insert(retained.clone());
        for number in 1..MAX_DOCUMENTS {
            cache.insert(index.snapshot(&number.to_string(), "other.rs", "v", &source)?);
        }
        // Touch the oldest entry before admitting one more document.
        assert!(cache.lookup("first", "first.rs").is_some());
        cache.insert(index.snapshot("next", "next.rs", "v", &source)?);
        assert!(cache.lookup("1", "other.rs").is_none());
        let oversized = projection(&" ".repeat(MAX_TEXT_BYTES + 1));
        cache.insert(index.snapshot("large", "large.txt", "v", &oversized)?);
        assert_eq!(cache.entries.len(), MAX_DOCUMENTS);
        assert!(cache.lookup("large", "large.txt").is_none());
        assert!(cache.lookup("first", "first.rs").is_some());
        drop(cache);
        drop(index);
        let syntax = retained
            .buffer()
            .syntax()
            .context("missing retained syntax")?;
        assert_eq!(syntax.node().end_byte(), source.text().len());
        assert_eq!(retained.evidence().text, "fn original() {}");
        Ok(())
    }
}
