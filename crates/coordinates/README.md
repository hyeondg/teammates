# coordinates

Use this crate whenever a selection crosses between Loro history, a Zed
rope, a Tree-sitter tree or a language server. Its common representation
is `ByteRange`, a zero-based, half-open UTF-8 byte range in **one specific
revision**. The caller supplies the document and revision. A byte range
alone cannot identify either.

## Translating a selection

Consider the emoji in `a🙂b` on the first line. The following coordinates
all select the same text.

| Consumer | Start | Exclusive end |
| --- | --- | --- |
| Rope, UTF-8 LSP and Tree-sitter byte column | 1 | 5 |
| UTF-16 LSP character | 1 | 3 |
| UTF-32 LSP character and Loro scalar index | 1 | 2 |

[coordinates.rs](src/coordinates.rs) separates decoding from validation.
`selection` checks that `start` and `end` are ordered nonnegative offsets.
`validate` checks the rope bounds and both UTF-8 boundaries. `text_in`
performs that check before collecting the selected chunks.

### From an LSP selection to a syntax node and back

In `/*🙂*/ fn café() {}`, the emoji shifts the start of `café` and the
accented letter changes its length in bytes. The name occupies UTF-16
columns `10..14` and UTF-8 bytes `12..17`. Both conversions below use the
same [text snapshot](../../vendor/zed/text). The parser reads that snapshot
too, so its node offsets can be compared directly with the decoded range.

```rust
use anyhow::{Context, Result};
use coordinates::{ByteRange, lsp::Encoding, syntax, text_in};
use serde_json::{Value, json};
use text::{Buffer, BufferId, BufferSnapshot, ReplicaId};
use tree_sitter::Parser;

fn identifier(snapshot: &BufferSnapshot, encoding: Encoding, wire: &Value) -> Result<ByteRange> {
    let selected = encoding.range_from_lsp(snapshot, wire)
        .context("invalid LSP selection")?;

    let source = snapshot.text();
    let mut parser = Parser::new();
    parser.set_language(&tree_sitter_rust::LANGUAGE.into())?;
    let tree = parser.parse_with_options(
        &mut |offset, _| syntax::input(&source, offset),
        None,
        None,
    ).context("parse cancelled")?;
    let node = tree.root_node()
        .named_descendant_for_byte_range(selected.start, selected.end)
        .context("no syntax node at selection")?;
    let bytes = syntax::range(node);
    anyhow::ensure!(node.kind() == "identifier" && bytes == selected,
                    "select one complete identifier");
    Ok(bytes)
}

fn main() -> Result<()> {
    let snapshot = Buffer::new(ReplicaId::LOCAL, BufferId::new(1)?, "/*🙂*/ fn café() {}")
        .into_snapshot();
    let encoding = Encoding::Utf16;
    let wire = json!({
        "start": {"line": 0, "character": 10},
        "end": {"line": 0, "character": 14}
    });

    let bytes = identifier(&snapshot, encoding, &wire)?;
    assert_eq!(bytes, 12..17);
    assert_eq!(text_in(snapshot.as_rope(), bytes.clone())?, "café");

    let reply = json!({
        "start": encoding.point_to_lsp(&snapshot, bytes.start)?,
        "end": encoding.point_to_lsp(&snapshot, bytes.end)?,
    });
    assert_eq!(reply, wire);
    Ok(())
}
```

The example uses the crate's `tree-sitter-rust` development dependency.
[coordinates::lsp](src/lsp.rs) converts positions using the negotiated
encoding. It rejects positions inside surrogate pairs and CRLF terminators.
[coordinates::syntax](src/syntax.rs) supplies bytes to Tree-sitter, which
counts LF rows and byte columns. The parser can resume inside a UTF-8 code
point. For an incremental parse, pass a copy prepared by `syntax::edited`
as the second argument to `parse_with_options`. Keep the original tree
until parsing succeeds.

### Passing the selection to the language service

In a workspace, call `identifier(view.snapshot(), encoding, &wire)` on the
same `DocumentView` used below. The [service](../service/src/lsp.rs) needs
the document ID, Thread and frontiers to interpret the byte range. Its
[query adapter](../service/src/lsp_query.rs) converts positions using the
server's own negotiated encoding, which can differ from the editor's.

```rust
use coordinates::ByteRange;
use protocol::{Method, Request, PROTOCOL_VERSION, encode_frontiers};
use semantic::SemanticIndex;
use serde_json::{Value, json};
use service::{Preparation, evidence, lsp::Manager};
use workspace::{DocumentView, Workspace};

async fn references(
    workspace: &mut Workspace,
    semantics: &SemanticIndex,
    languages: &Manager,
    view: &DocumentView,
    bytes: ByteRange,
) -> anyhow::Result<Option<Value>> {
    let request = Request {
        v: PROTOCOL_VERSION,
        id: "references-1".into(),
        method: Method::LspReferences,
        params: json!({
            "document_id": view.id,
            "thread_id": view.version.thread_id,
            "frontiers": encode_frontiers(&view.version.frontiers),
            "start": bytes.start,
            "end": bytes.end,
        }),
    };
    match evidence::prepare(workspace, semantics, languages, &request)? {
        Preparation::Ready(page) => Ok(page),
        Preparation::Waiting(job, page) => {
            let completion = job.run(page).await;
            Ok(Some(completion.finish(workspace, semantics)))
        }
    }
}
```

This second snippet belongs in a service caller. The coordinates crate
has no dependency on the workspace or service. [Preparation](../service/src/evidence.rs)
can return immediately, for example when no server is configured. Otherwise
the job owns immutable document mirrors. The [owner loop](../service/src/standalone.rs)
runs the job separately so it can process edits while waiting. On completion,
`finish` checks the workspace frontiers again and marks stale results.

## Tracking the same selection after an edit

[anchor.rs](src/anchor.rs) stores a fallback cursor and compressed spans
of original Loro insertion identities. Local Zed timestamps can change
when the projection is rebuilt. To track a selection across revisions,
call `Anchors::capture` on the source text and `resolve` on the requested
Loro checkout with the same text container key.

| Observation | Interpretation |
| --- | --- |
| `Resolution::Unavailable` | Required history is missing. Keep the evidence unresolved. |
| `Located` with zero original scalars | The original selection was a caret. |
| `is_partially_deleted()` | Some original identities survived. Inspect the projected span. |
| `is_deleted()` | All selected identities disappeared. The fallback locates the collapsed selection. |

Inserting text just outside the original selection leaves it outside the
projected span. Inserting between surviving characters can enlarge the
span without increasing `surviving_count`. Deleting and retyping the same
quote creates new identities. Counts refer to Unicode scalars.

A caret at `5..5` is enclosed by `1..5` but does not overlap it. Use
`encloses` for containment and `overlaps` for interval lookup.
`search_end` gives carets a searchable extent, even at EOF. Never slice
text with that synthetic upper bound.

## Applying a batch

1. Build `Edit` values relative to one immutable preimage.
   [EditBatch::new](src/edit.rs) sorts 1–1024 edits in place and checks
   boundaries, overlap, equal starts, NULs and the caller's byte limit.
2. Use `snapshot()` to preview the new rope. The carriage-return path
   preserves bytes that would otherwise be normalized by the buffer.
3. Verify the target document and checkout before `apply()`. It checks
   byte length only and applies edits from right to left. Equal lengths
   cannot prove equal content. The caller owns commit and rollback.

Use `initialize` to seed an empty Loro text and `replace` for a full-text
update that should retain unchanged insertion identities.

## Verification

From the repository root, run the unit tests and the focused integration
test in [round_trip.rs](tests/round_trip.rs).

```sh
cargo test --locked -p coordinates
cargo test --locked -p coordinates --test round_trip
```

The integration test follows `café` through a prefix insertion, a suffix
at the selection boundary, two Loro checkouts, three LSP encodings and
an incremental parse. See [workspace](../workspace/README.md) for evidence
ownership and [semantic](../semantic/README.md) for syntax caching.
