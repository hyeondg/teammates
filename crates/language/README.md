# language

The headless `Buffer` pairs a Zed text projection with an optional Tree-sitter
syntax map. A `BufferSnapshot` cheaply retains a complete revision. Readers
can keep querying it while the buffer advances. Plain text requires neither
a grammar nor a language server.

## Following a name across revisions

Register a native grammar, select it by path and capture `café`. One batch
adds a line and extends the identifier. The original capture remains usable
after the edit. The byte offsets and the negotiated UTF-16 positions below
refer to the respective snapshots.

```rust
use std::time::Duration;

use anyhow::{Context, Result};
use coordinates::{Edit, EditBatch, lsp::Encoding, syntax, text_in};
use language::{Buffer, Language, LanguageRegistry, range_to_lsp};
use serde_json::json;
use text::{BufferId, ReplicaId};

fn main() -> Result<()> {
    let mut registry = LanguageRegistry::default();
    let rust = Language::new("rust", tree_sitter_rust::LANGUAGE.into())?;
    registry.register(rust, &[], &["rs"])?;
    let text = text::Buffer::new(ReplicaId::LOCAL, BufferId::new(1)?, "/*🙂*/ fn café() {}")
        .into_snapshot();
    let budget = Duration::from_secs(2);
    let mut buffer = Buffer::new(text, registry.language_for_path("src/main.rs")?, budget)?;
    let before = buffer.snapshot();
    let query = "(function_item name: (identifier) @name)";
    let old = before.syntax().context("missing grammar")?
        .captures(query, 0..before.text().len(), budget, 16)?;
    let original = old.first().context("missing name")?;

    let mut edits = [
        Edit { range: original.node.end_byte()..original.node.end_byte(), replacement: "_new" },
        Edit { range: 0..0, replacement: "// 한\n" },
    ];
    let batch = EditBatch::new(before.text(), &mut edits, 1024)?;
    buffer.apply_edits(&batch, budget)?;
    let after = buffer.snapshot();
    let new = after.syntax().context("missing syntax")?
        .captures(query, 0..after.text().len(), budget, 16)?;
    let name = syntax::range(new.first().context("missing updated name")?.node);

    let old_name = syntax::range(original.node);
    assert_eq!(old_name, 12..17);
    assert_eq!(text_in(before.text().as_rope(), old_name)?, "café");
    assert_eq!(name, 19..28);
    assert_eq!(text_in(after.text().as_rope(), name.clone())?, "café_new");
    let encoding = Encoding::Utf16;
    let wire = range_to_lsp(after.text(), encoding, name.clone())?;
    assert_eq!(wire, json!({
        "start": {"line": 1, "character": 10},
        "end": {"line": 1, "character": 18}
    }));
    assert_eq!(encoding.range_from_lsp(after.text(), &wire), Some(name));
    Ok(())
}
```

## Ownership and invariants

```mermaid
classDiagram
    direction TB
    class Buffer {
        snapshot()
        apply_edits()
        set_language()
    }
    class BufferSnapshot {
        text()
        syntax()
        language()
        edited()
        parsed()
    }
    class LanguageRegistry {
        declare()
        install()
        register()
        bind_path()
        language_for_path()
    }
    class EditBatch {
        preimage()
        snapshot()
        syntax_edits()
    }
    class SyntaxMap {
        node()
        captures()
        reparse()
    }
    Buffer *-- BufferSnapshot : current
    Buffer ..> EditBatch : validates preimage
    BufferSnapshot o-- "0..1" SyntaxMap : parsed
    BufferSnapshot o-- "0..1" TextSnapshot : plain
    SyntaxMap o-- TextSnapshot : exact input
    SyntaxMap *-- Tree
    SyntaxMap o-- Language : pins
    LanguageRegistry o-- Language : selects
    EditBatch --> TextSnapshot : borrows
    SyntaxMap ..> SyntaxMapCapture : returns
    SyntaxMapCapture --> Tree : borrows node
```

`TextSnapshot` in the diagram denotes `text::BufferSnapshot`. Each language
snapshot shares either that text directly or a syntax map that owns it.

1. **Loro owns history.** The host supplies the initial checkout. The buffer
   holds a projection and never publishes, records undo, or assigns document
   or revision IDs. For a merge, undo or unrelated checkout without a matching
   batch, construct a fresh buffer from the resulting text.
2. **One preimage per batch.** Build an [EditBatch](../coordinates/src/edit.rs)
   from `snapshot.text()`. Its borrow keeps that allocation alive. The buffer
   checks pointer identity before projection, even when the document ID, text,
   length or local version happen to match. A cloned language snapshot shares
   the preimage. A separately constructed text snapshot cannot authorize an edit.
3. **One input edit per replacement.** Coordinates emits edits from right to
   left. Each start and old end comes from the original rope. The new end
   counts replacement bytes, LF rows and the final byte column. A private
   copy of the previous tree receives those edits before incremental parsing
   reads the new rope. No Zed operation log is needed between projections.
4. **Publish the pair together.** A successful parse installs the new text
   and tree in one assignment. An invalid batch or timeout preserves both.
   Recoverable syntax errors remain inspectable through `node().has_error()`.
   Query limits and cooperative timeouts return errors without partial results.
5. **Keep the grammar alive.** `Language::new` accepts a linked grammar.
   A host loading a native library supplies its matching lifetime guard to
   `Language::with_owner`. Each map drops its tree before releasing its
   language. A language change preserves the text allocation. A different
   language instance always requires a full parse, even under the same name.
   Clearing the language restores plain text.
6. **Resolve deterministically.** A host may choose a language by name for
   an explicit document binding. Otherwise the registry checks a bound
   project path, exact filename and extension in that order. Matching is
   case sensitive. Ties at the winning level require an explicit choice.
   Unknown paths give plain text. Registry changes affect future lookups only.
7. **Keep positions local.** Query ranges are half-open UTF-8 byte ranges.
   Empty ranges yield no captures. Intersecting nodes retain their complete
   spans. Use the same snapshot and `coordinates::lsp::Encoding` for UTF-8,
   UTF-16 or UTF-32 conversions. A parser may read inside a code point, but
   public selections must respect character boundaries.

The compiler rejects a node that would outlive its snapshot.

```compile_fail,E0515
use anyhow::{Context, Result};
use language::Buffer;

fn escaped(buffer: &Buffer) -> Result<tree_sitter::Node<'_>> {
    let snapshot = buffer.snapshot();
    Ok(snapshot.syntax().context("plain text")?.node())
}
```

## Integration boundary

The buffer parses one grammar synchronously. It uses
[coordinates](../coordinates/README.md) for conversions and
[protocol](../protocol/README.md) for document and server identities. The Rust grammar
is a development dependency. No GPUI event loop, settings service, database
or server process is required.

### Deferred parsing in the workspace

A [Document](../workspace/src/document.rs) starts with a plain snapshot.
`BufferSnapshot::edited` stages the new text and keeps the descending
`InputEdit` values with a weak reference to the exact preimage. This hint
retains no earlier rope and cannot grow into a chain. Loro and the workspace
still validate and publish the edit even when no grammar is available.

On a read, the [semantic index](../semantic/README.md) selects a grammar
and calls `parsed` with the previous result, if available. For the same
grammar instance, an identical text allocation shares the map. A matching
preimage allows an incremental parse. A skipped revision, reconstructed
checkout or different grammar requires a full parse. Failure leaves the
workspace snapshot unchanged. The service owns the LSP process and transport.

## LSP mirrors and diagnostics

```mermaid
classDiagram
    direction TB
    Server *-- Mirrors : one generation
    Mirrors *-- LspMirror : by URI
    class LspMirror {
        ServerGenerationId generation
        DocumentId document_id
        i32 version
        Encoding encoding
        change()
        publish_diagnostics()
        snapshot()
    }
    LspMirror *-- BufferSnapshot : pinned
    BufferSnapshot o-- Change : last batch
    BufferSnapshot o-- "0..1" DiagnosticSet : accepted publication
    DiagnosticSet *-- SumTree : byte intervals
    SumTree *-- DiagnosticEntry
    Change ..> TextSnapshot : weak preimage
    BufferSnapshot o-- TextSnapshot : exact text
```

1. **Keep clocks separate.** Loro frontiers identify a checkout. A server
   generation, URI and positive document version identify one LSP text.
   The [service](../service/src/lsp_transport.rs) maps each URI to a trusted
   document ID. A close removes the mapping. New opens start above all
   versions previously used by that process. A restart creates a new generation.
2. **Derive changes from the previous mirror.** For an exact
   predecessor, `LspMirror::change` emits one replacement per edit in
   descending order. Ranges use the old rope and negotiated encoding.
   Replacement bytes come from the new rope. Skipped revisions use a single
   ranged replacement of the old document. Full-sync servers receive the
   complete text without a range. Identical bytes leave the version unchanged.
3. **Publish atomically.** The reader validates the generation, URI and
   version before decoding ranges and checks the live mapping again before
   installing the set. An unversioned or stale notification cannot clear
   evidence. A malformed range or an over-budget publication rejects the
   entire update. No partial set is exposed.
4. **Keep evidence local.** `BufferSnapshot::diagnostics()` is `None` before
   an accepted publication. An empty set records an explicit clear. An edit
   starts without diagnostics. Older snapshots retain their sets. Semantic
   caches, durable history and other servers never inherit those results.

The [diagnostic index](src/diagnostic_set.rs) orders entries by UTF-8 byte
range. Its SumTree skips disjoint subtrees and treats a zero-width range as
a caret. Use `iter()` for a whole document, including diagnostics at EOF.
This example converts a UTF-16 diagnostic over an emoji to a byte range.

```rust
use anyhow::{Context, Result};
use coordinates::lsp::Encoding;
use language::{BufferSnapshot, LspMirror};
use protocol::{DocumentId, RandomId, ServerGenerationId};
use serde_json::json;
use text::{Buffer, BufferId, ReplicaId};

fn main() -> Result<()> {
    let input = BufferSnapshot::plain(
        Buffer::new(ReplicaId::LOCAL, BufferId::new(1)?, "a🙂b").into_snapshot(),
    );
    let generation = ServerGenerationId::random();
    let uri = "file:///project/demo.rs";
    let mut mirror = LspMirror::open(
        generation, uri, DocumentId::random(), Encoding::Utf16, 1, &input,
    )?;
    let params = json!({"uri":uri, "version":1, "diagnostics":[{
        "range":{"start":{"line":0,"character":1},"end":{"line":0,"character":3}},
        "message":"unexpected character", "severity":1
    }]});
    assert!(mirror.publish_diagnostics(generation, &params)?);
    let set = mirror.snapshot().diagnostics().context("pending")?;
    assert_eq!(set.in_range(1..1).next().context("missing")?.range, 1..5);
    assert!(input.diagnostics().is_none());
    Ok(())
}
```

## Source provenance

Adapted from Zed revision [7de85334f17d1260bd7b1ab88657028a2973f9d9](https://github.com/zed-industries/zed/tree/7de85334f17d1260bd7b1ab88657028a2973f9d9/crates/language),
the revision used by the [vendored text crates](../../vendor/zed/README.md).
Copyright Zed Industries, Inc. and contributors.
Licensed under [GPL-3.0-or-later](../../vendor/zed/LICENSE-GPL).

| Upstream source | Local adaptation |
| --- | --- |
| [language.rs](https://github.com/zed-industries/zed/blob/7de85334f17d1260bd7b1ab88657028a2973f9d9/crates/language/src/language.rs) | [Crate boundary and range conversion](src/language.rs) delegate negotiated positions to Teammates. The rope parser runs without the editor's Wasm engine or global parser pool. |
| [buffer.rs](https://github.com/zed-industries/zed/blob/7de85334f17d1260bd7b1ab88657028a2973f9d9/crates/language/src/buffer.rs) | [Buffer and snapshot](src/buffer.rs) share immutable projections and publish completed edits synchronously. |
| [language_registry.rs](https://github.com/zed-industries/zed/blob/7de85334f17d1260bd7b1ab88657028a2973f9d9/crates/language/src/language_registry.rs) | [Registry](src/language_registry.rs) resolves trusted native registrations without editor services or downloads. |
| [syntax_map.rs](https://github.com/zed-industries/zed/blob/7de85334f17d1260bd7b1ab88657028a2973f9d9/crates/language/src/syntax_map.rs) | [Syntax map](src/syntax_map.rs) adapts root-node access, rope input, parse cancellation and ordered captures. Validated edit batches replace interpolation through Zed’s local version history. |
| [diagnostic_set.rs](https://github.com/zed-industries/zed/blob/7de85334f17d1260bd7b1ab88657028a2973f9d9/crates/language/src/diagnostic_set.rs) | [DiagnosticSet](src/diagnostic_set.rs) indexes immutable byte ranges for a single version. |
| [lsp_store.rs](https://github.com/zed-industries/zed/blob/7de85334f17d1260bd7b1ab88657028a2973f9d9/crates/project/src/lsp_store.rs) | [LspMirror](src/lsp_mirror.rs) adapts per-server snapshots and version checks. Process management stays in the service. |

Run `cargo test --locked -p language` to exercise the examples and the
[headless integration tests](tests/headless.rs) and [LSP tests](tests/lsp.rs).
