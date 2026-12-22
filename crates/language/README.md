# language

This headless port of Zed's language crate parses an immutable
`text::BufferSnapshot` with a caller-supplied native Tree-sitter grammar.
A `SyntaxLayer` owns one tree and borrows the original snapshot and grammar.
It can query the rope and translate the resulting byte ranges to LSP positions
without an editor, a language server or a second copy of the document.

## Public API

The emoji occupies four bytes and two UTF-16 code units. The identifier
`café` starts at byte 12 and UTF-16 column 10. Convert its range using the
same snapshot that produced the capture.

```rust
use std::time::Duration;

use anyhow::{Context, Result};
use coordinates::{lsp::Encoding, syntax, text_in};
use language::{SyntaxLayer, range_to_lsp};
use serde_json::json;
use text::{Buffer, BufferId, ReplicaId};

fn main() -> Result<()> {
    let text = Buffer::new(ReplicaId::LOCAL, BufferId::new(1)?, "/*🙂*/ fn café() {}")
        .into_snapshot();
    let rust = tree_sitter_rust::LANGUAGE.into();
    let budget = Duration::from_secs(2);
    let layer = SyntaxLayer::parse(&text, &rust, budget)?;
    let names = layer.captures(
        "(function_item name: (identifier) @name)",
        0..text.len(),
        budget,
        16,
    )?;
    let capture = names.first().context("expected a function name")?;
    let bytes = syntax::range(capture.node);
    assert_eq!(bytes, 12..17);
    assert_eq!(text_in(layer.text().as_rope(), bytes.clone())?, "café");

    let encoding = Encoding::Utf16;
    let wire = range_to_lsp(layer.text(), encoding, bytes.clone())?;
    assert_eq!(wire, json!({
        "start": {"line": 0, "character": 10},
        "end": {"line": 0, "character": 14}
    }));
    assert_eq!(encoding.range_from_lsp(layer.text(), &wire), Some(bytes));
    Ok(())
}
```

## Ownership and invariants

```mermaid
classDiagram
    direction TB
    class SyntaxLayer {
        parse()
        node()
        text()
        captures()
    }
    class SyntaxMapCapture {
        Node node
        String name
    }
    class BufferSnapshot {
        as_rope()
    }
    class Encoding {
        point_to_lsp()
        range_from_lsp()
    }
    SyntaxLayer --> BufferSnapshot : borrows
    SyntaxLayer --> Language : borrows native grammar
    SyntaxLayer *-- Tree : owns
    SyntaxLayer ..> SyntaxMapCapture : returns
    SyntaxMapCapture --> Tree : borrows node
    BufferSnapshot *-- Rope
    TextProvider --> Rope : reads predicate bytes
    SyntaxLayer ..> TextProvider : queries
    Encoding ..> BufferSnapshot : converts positions
```

- **Revision identity.** Loro owns history. The caller chooses the checkout
  and supplies its text projection. This crate records no edits, creates no
  replica and assigns no document or version IDs. A later projection must
  obtain its own layer. Nodes cannot outlive their tree.
- **Grammar lifetime.** Queries compile against the grammar borrowed by the
  layer. Hosts using dynamically loaded grammars must retain the native
  library for the lifetime of every grammar and derived tree. This crate
  performs no library loading.
- **Coordinates.** Parser input uses raw rope bytes because Tree-sitter may
  resume inside a code point. Public ranges require ordered UTF-8 boundaries.
  Empty query ranges return no captures. A matching node retains its full
  range even when it crosses the requested boundary. LSP conversion uses
  `coordinates::lsp::Encoding` for UTF-8, UTF-16 and UTF-32, including plain text.
- **Failure isolation.** Parsing and querying use local parsers and cursors.
  A cancelled parse cannot resume on another document. Budgets are cooperative
  and checked again before returning. A timeout, invalid query or exhausted
  match or capture limit cannot publish a partial capture list. Syntax errors
  in the document remain inspectable through `layer.node().has_error()`.

A capture cannot escape a temporary layer. Rust checks this example during
the documentation tests.

```compile_fail,E0515
use std::time::Duration;
use language::SyntaxLayer;

fn escaped<'a>(
    text: &'a text::BufferSnapshot,
    grammar: &'a tree_sitter::Language,
) -> anyhow::Result<tree_sitter::Node<'a>> {
    let layer = SyntaxLayer::parse(text, grammar, Duration::from_secs(1))?;
    Ok(layer.node())
}
```

## Integration boundary

P0 adds a standalone workspace member. Its only Teammates dependency is
[coordinates](../coordinates/README.md). It uses the same vendored Zed
[text](../../vendor/zed/text) and Tree-sitter version as the existing parser.
The Rust grammar is a development dependency. No GPUI event loop, editor
settings, RPC runtime, database or background task is required.

The live [semantic index](../semantic/README.md) still owns grammar discovery,
incremental parsing and evidence extraction. The [service](../service/README.md)
retains its existing LSP mirrors and transport. P1 will add language-aware
buffers, registry and incremental syntax maps. P2 will migrate document and
semantic callers. P3 will integrate LSP synchronization and diagnostics.

## Source provenance

Adapted from Zed revision [7de85334f17d1260bd7b1ab88657028a2973f9d9](https://github.com/zed-industries/zed/tree/7de85334f17d1260bd7b1ab88657028a2973f9d9/crates/language),
the revision used by the [vendored text crates](../../vendor/zed/README.md).
Copyright Zed Industries, Inc. and contributors.
Licensed under [GPL-3.0-or-later](../../vendor/zed/LICENSE-GPL).

| Upstream source | Local adaptation |
| --- | --- |
| [language.rs](https://github.com/zed-industries/zed/blob/7de85334f17d1260bd7b1ab88657028a2973f9d9/crates/language/src/language.rs) | [Crate boundary and range conversion](src/language.rs) delegate negotiated positions to Teammates. The rope parser runs without the editor's Wasm engine or global parser pool. |
| [syntax_map.rs](https://github.com/zed-industries/zed/blob/7de85334f17d1260bd7b1ab88657028a2973f9d9/crates/language/src/syntax_map.rs) | [Syntax layer](src/syntax_map.rs) adapts root-node access, rope input, parse cancellation, byte providers and ordered captures for a single root grammar. |

Run `cargo test --locked -p language` to exercise the examples and the
[headless integration tests](tests/headless.rs).
