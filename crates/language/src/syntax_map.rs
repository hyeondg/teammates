// Adapted from Zed crates/language/src/syntax_map.rs. See ../README.md.
// SPDX-License-Identifier: GPL-3.0-or-later

use std::ops::ControlFlow;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};
use coordinates::ByteRange;
use text::{BufferSnapshot, Rope};
use tree_sitter::{Language, Node, Parser, Query, QueryCursor, StreamingIterator, Tree};

/// One root syntax tree over an immutable text projection. Borrowing both inputs
/// keeps queries tied to the grammar and text used by the parser.
pub struct SyntaxLayer<'a> {
    text: &'a BufferSnapshot,
    grammar: &'a Language,
    tree: Tree,
}

/// The name survives the local query. The node cannot outlive its syntax layer.
#[derive(Debug, Clone)]
pub struct SyntaxMapCapture<'tree> {
    pub node: Node<'tree>,
    pub name: Arc<str>,
}

impl<'a> SyntaxLayer<'a> {
    /// Parse one native grammar. A zero budget always fails, including on empty input.
    pub fn parse(
        text: &'a BufferSnapshot,
        grammar: &'a Language,
        budget: Duration,
    ) -> Result<Self> {
        let tree = parse_text(grammar, text.as_rope(), budget)?;
        Ok(Self {
            text,
            grammar,
            tree,
        })
    }

    /// The exact snapshot for resolving byte ranges and LSP positions.
    pub fn text(&self) -> &'a BufferSnapshot {
        self.text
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
        let query = Query::new(self.grammar, source)?;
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

fn parse_text(grammar: &Language, text: &Rope, budget: Duration) -> Result<Tree> {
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
        None,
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
