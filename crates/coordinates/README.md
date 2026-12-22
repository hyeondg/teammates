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

### Following an identifier across revisions

Start with `/*🙂*/ fn café() {}`. Select `café` in the editor, insert
`// 한` and a newline at the top, and append `_new` at the selection's
exclusive end. The original four characters survive. Tree-sitter now
recognizes a longer identifier, while the Loro anchors still select `café`.

| Revision and selection | UTF-8 byte range | LSP line (zero-based) | UTF-16 columns |
| --- | --- | --- | --- |
| Original identifier `café` | `12..17` | 0 | `10..14` |
| Updated anchored text `café` | `19..24` | 1 | `10..14` |
| Updated identifier `café_new` | `19..28` | 1 | `10..18` |

The prefix adds seven UTF-8 bytes and one line. The emoji before the
identifier occupies four bytes and two UTF-16 code units. Resolve the
anchors on the desired Loro checkout, then use its matching [text
snapshot](../../vendor/zed/text) for every position conversion.

```rust
use anyhow::{Context, Result, ensure};
use coordinates::{
    Anchors, ByteRange, Edit, EditBatch, Resolution, initialize, lsp::Encoding, syntax, text_in,
};
use loro::LoroDoc;
use serde_json::{Value, json};
use text::{Buffer, BufferId, BufferSnapshot, ReplicaId};
use tree_sitter::{Parser, Tree};

fn identifier(tree: &Tree, selection: &ByteRange) -> Result<ByteRange> {
    let node = tree.root_node()
        .named_descendant_for_byte_range(selection.start, selection.end)
        .context("no syntax node at selection")?;
    ensure!(node.kind() == "identifier", "expected an identifier");
    Ok(syntax::range(node))
}

fn lsp_range(snapshot: &BufferSnapshot, encoding: Encoding, bytes: &ByteRange) -> Result<Value> {
    Ok(json!({
        "start": encoding.point_to_lsp(snapshot, bytes.start)?,
        "end": encoding.point_to_lsp(snapshot, bytes.end)?,
    }))
}

fn main() -> Result<()> {
    let doc = LoroDoc::new();
    let text = doc.get_text("file");
    initialize(&text, "/*🙂*/ fn café() {}")?;
    doc.commit();
    let original = doc.fork();
    let before = Buffer::new(ReplicaId::LOCAL, BufferId::new(1)?, text.to_string())
        .into_snapshot();

    let encoding = Encoding::Utf16;
    let wire = json!({
        "start": {"line": 0, "character": 10},
        "end": {"line": 0, "character": 14}
    });
    let selected = encoding.range_from_lsp(&before, &wire)
        .context("invalid LSP selection")?;
    assert_eq!(selected, 12..17);
    let source = before.text();
    let mut parser = Parser::new();
    parser.set_language(&tree_sitter_rust::LANGUAGE.into())?;
    let tree = parser.parse_with_options(
        &mut |offset, _| syntax::input(&source, offset), None, None,
    ).context("initial parse cancelled")?;
    assert_eq!(identifier(&tree, &selected)?, selected);
    let anchors = Anchors::capture(&text, selected.clone())?;

    // Both insertion points belong to the original snapshot.
    let mut edits = [
        Edit { range: 0..0, replacement: "// 한\n" },
        Edit { range: selected.end..selected.end, replacement: "_new" },
    ];
    let batch = EditBatch::new(&before, &mut edits, 1024)?;
    let after = batch.snapshot()?;
    ensure!(doc.state_frontiers() == original.state_frontiers(), "stale batch");
    batch.apply(&text)?;
    doc.commit();
    let updated = after.text();
    assert_eq!(text.to_string(), updated);

    // Keep the old tree usable for queries against the original checkout.
    let mut edited = tree.clone();
    for edit in batch.syntax_edits() {
        edited.edit(&edit);
    }
    let next = parser.parse(&updated, Some(&edited))
        .context("incremental parse cancelled")?;
    let Resolution::Located(span) = anchors.resolve(&doc, "file")? else {
        anyhow::bail!("anchor history unavailable");
    };
    assert_eq!((span.original_count, span.surviving_count), (4, 4));
    assert_eq!(span.bytes, 19..24);
    assert_eq!(text_in(after.as_rope(), span.bytes.clone())?, "café");
    let name = identifier(&next, &span.bytes)?;
    assert_eq!(name, 19..28);
    assert_eq!(text_in(after.as_rope(), name.clone())?, "café_new");

    let moved = lsp_range(&after, encoding, &span.bytes)?;
    assert_eq!(moved, json!({
        "start": {"line": 1, "character": 10},
        "end": {"line": 1, "character": 14}
    }));
    assert_eq!(encoding.range_from_lsp(&after, &moved), Some(span.bytes.clone()));
    assert_eq!(lsp_range(&after, encoding, &name)?["end"]["character"], 18);

    let Resolution::Located(old) = anchors.resolve(&original, "file")? else {
        anyhow::bail!("original history unavailable");
    };
    assert_eq!(identifier(&tree, &old.bytes)?, selected);
    assert_eq!(lsp_range(&before, encoding, &old.bytes)?, wire);
    Ok(())
}
```

The example uses the crate's `tree-sitter-rust` development dependency.
[coordinates::lsp](src/lsp.rs) rejects positions inside surrogate pairs
and CRLF terminators. [coordinates::syntax](src/syntax.rs) supplies bytes
to Tree-sitter, which counts LF rows and byte columns. `batch.syntax_edits()`
yields one input edit per replacement in descending byte order. All offsets
therefore refer to `batch.preimage()`. The [language buffer](../language/README.md)
checks that exact snapshot and performs this incremental parse for callers.
When only the before and after strings are available, `syntax::edited` can
still compute one covering splice for the semantic cache.

The example owns the only writer. In a shared workspace, serialize the
checkout check and batch application with other writes. If the checkout
has advanced, rebuild the edits against the new snapshot before applying them.

### Passing the selection to the language service

Use `span.bytes` to retain the original selection or `name` to select the
entire updated identifier. Pass the `DocumentView` for that same revision
to `references`. The [service](../service/src/lsp.rs) needs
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
