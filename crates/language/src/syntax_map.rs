// Adapted from Zed crates/language/src/syntax_map.rs. See ../README.md.
// SPDX-License-Identifier: GPL-3.0-or-later

use std::ops::ControlFlow;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};
use coordinates::{ByteRange, EditBatch};
use text::{BufferSnapshot, Rope};
use tree_sitter::{Node, Parser, Query, QueryCursor, StreamingIterator, Tree};

use crate::Language;

/// A frozen root tree and its exact projection. Only the buffer can pair
/// a postimage with an edited tree, keeping partially reparsed state private.
pub struct SyntaxMap {
    // Field order keeps the native grammar alive through tree destruction.
    tree: Tree,
    language: Arc<Language>,
    pub(crate) text: Arc<BufferSnapshot>,
}

/// The name survives the local query. The node cannot outlive its syntax layer.
#[derive(Debug, Clone)]
pub struct SyntaxMapCapture<'tree> {
    pub node: Node<'tree>,
    pub name: Arc<str>,
}

impl SyntaxMap {
    pub(crate) fn new(
        text: Arc<BufferSnapshot>,
        language: Arc<Language>,
        budget: Duration,
    ) -> Result<Self> {
        let tree = parse_text(&language.grammar, text.as_rope(), None, budget)?;
        Ok(Self {
            tree,
            language,
            text,
        })
    }

    pub(crate) fn reparse(
        &self,
        batch: &EditBatch<'_, '_>,
        text: Arc<BufferSnapshot>,
        budget: Duration,
    ) -> Result<Self> {
        // Apply every edit to a private copy. A failed parse cannot mutate
        // either the current buffer or a snapshot still held by a reader.
        let mut previous = self.tree.clone();
        for edit in batch.syntax_edits() {
            previous.edit(&edit);
        }
        let tree = parse_text(
            &self.language.grammar,
            text.as_rope(),
            Some(&previous),
            budget,
        )?;
        Ok(Self {
            tree,
            language: Arc::clone(&self.language),
            text,
        })
    }

    pub fn language(&self) -> &Arc<Language> {
        &self.language
    }

    pub fn text(&self) -> &BufferSnapshot {
        &self.text
    }

    /// Root of the whole document, with zero byte and point offsets.
    pub fn node(&self) -> Node<'_> {
        self.tree.root_node()
    }

    /// Return complete captures intersecting a half-open byte range, in source order.
    /// An empty range selects nothing. Limit exhaustion never returns a partial result.
    pub fn captures(
        &self,
        source: &str,
        range: ByteRange,
        budget: Duration,
        limit: usize,
    ) -> Result<Vec<SyntaxMapCapture<'_>>> {
        coordinates::validate(self.text.as_rope(), &range)?;
        if range.is_empty() {
            return Ok(Vec::new());
        }
        let started = Instant::now();
        ensure!(!budget.is_zero(), "query timeout");
        let query = Query::new(&self.language.grammar, source)?;
        let names = query
            .capture_names()
            .iter()
            .copied()
            .map(Arc::<str>::from)
            .collect::<Vec<_>>();
        let mut cursor = QueryCursor::new();
        cursor.set_match_limit(64);
        cursor.set_byte_range(range);
        let mut results = Vec::new();
        {
            let mut progress = |_: &tree_sitter::QueryCursorState| {
                if started.elapsed() >= budget {
                    ControlFlow::Break(())
                } else {
                    ControlFlow::Continue(())
                }
            };
            let mut captures = cursor.captures_with_options(
                &query,
                self.node(),
                TextProvider(self.text.as_rope()),
                tree_sitter::QueryCursorOptions::new().progress_callback(&mut progress),
            );
            while let Some((matched, index)) = captures.next() {
                ensure!(results.len() < limit, "capture limit exceeded");
                let capture = matched
                    .captures()
                    .get(*index)
                    .context("missing query capture")?;
                let name = names
                    .get(capture.index as usize)
                    .context("missing capture name")?;
                results.push(SyntaxMapCapture {
                    node: capture.node,
                    name: Arc::clone(name),
                });
            }
        }
        ensure!(started.elapsed() < budget, "query timeout");
        ensure!(
            !cursor.did_exceed_match_limit(),
            "query match limit exceeded"
        );
        Ok(results)
    }
}

/// The layer was discarded because parsing exhausted the caller’s time budget.
#[derive(Copy, Clone, Debug)]
pub struct ParseTimeout;

impl std::error::Error for ParseTimeout {}

impl std::fmt::Display for ParseTimeout {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "parse timeout")
    }
}

fn parse_text(
    grammar: &tree_sitter::Language,
    text: &Rope,
    previous: Option<&Tree>,
    budget: Duration,
) -> Result<Tree> {
    ensure!(!budget.is_zero(), ParseTimeout);
    // A cancelled parser may otherwise resume the previous input. A local
    // parser cannot retain a native grammar beyond the host’s borrow.
    let now = Instant::now();
    let mut parser = Parser::new();
    parser.set_language(grammar)?;
    let mut progress_callback = |_: &tree_sitter::ParseState| {
        if now.elapsed() >= budget {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    };
    let mut chunks = text.chunks_in_range(0..text.len());
    let tree = parser.parse_with_options(
        &mut move |offset, _| {
            chunks.seek(offset);
            // Tree-sitter can request bytes inside a UTF-8 character.
            chunks.peek_bytes().unwrap_or_default()
        },
        previous,
        Some(tree_sitter::ParseOptions::new().progress_callback(&mut progress_callback)),
    );
    ensure!(now.elapsed() < budget, ParseTimeout);
    tree.ok_or_else(|| anyhow::anyhow!("parsing failed"))
}

struct TextProvider<'a>(&'a Rope);

impl<'a> tree_sitter::TextProvider<&'a [u8]> for TextProvider<'a> {
    type I = text::Bytes<'a>;

    fn text(&mut self, node: tree_sitter::Node) -> Self::I {
        self.0.bytes_in_range(node.byte_range())
    }
}
