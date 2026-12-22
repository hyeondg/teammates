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
