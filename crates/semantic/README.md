# semantic

This crate uses trusted Tree-sitter grammars to extract declarations and
references from registered documents. It supplies local selection context
and helps locate annotations after code moves. The owner chooses which
documents to supply. A successful query describes that set and the
configured captures, with no guarantee of repository-wide coverage.

## Configuring a language

`SemanticIndex::from_config(None)` produces an empty registry. Positional
annotations still work. To enable Rust function extraction, adapt this
manifest to a locally installed grammar and pass its path to
`teammates serve --treesitter-config` alongside the normal owner options.

```json
{
  "schema_version": 1,
  "languages": [
    {
      "name": "rust",
      "parser": "parsers/rust.so",
      "extensions": ["rs"],
      "query": "(function_item name: (identifier) @name body: (block) @body) @definition.function"
    }
  ],
  "documents": {"src/generated.inc": "rust"}
}
```

[registry.rs](src/registry.rs) resolves relative parser and query paths
against the manifest directory. Use either `query` or `query_path`.
The default export is `tree_sitter_<name>`. Override `symbol` when needed.
Native libraries execute in the owner process. Load only trusted builds.

Language selection checks an explicit document binding, a configured path,
an exact filename and finally an extension, in that order. Resolve ties
with a manifest path mapping. In standalone mode, `semantic.bind` calls
`bind_document`. The shared owner treats the language as a hint and
returns `hint_accepted` alongside the effective profile.

Invalid manifest structure fails startup. A missing grammar can leave
one language unavailable. Inspect `SemanticIndex::status` or `semantic.status` before
debugging an empty result.

The [ACP v2 syntax methods](../../docs/acp-provider.md#pinned-evidence)
use the same snapshot cache. Start with `treesitter.status` for a pinned
document. Compare the parser fingerprint on every subsequent page.
`treesitter.references` requires `@reference.*` captures. An inferred target
identifies a same-file declaration with a matching name.

## Snapshot ownership and invariants

```mermaid
classDiagram
    direction TB
    Document *-- BufferSnapshot : plain
    Document ..> SemanticIndex : requests evidence
    SemanticIndex *-- LanguageRegistry : selectors
    SemanticIndex *-- LoadedGrammar : profiles
    LoadedGrammar *-- EvidenceCache
    EvidenceCache o-- SemanticSnapshot : bounded
    SemanticSnapshot *-- BufferSnapshot : same text
    SemanticSnapshot o-- ParsedDocument : checkout
    ParsedDocument o-- SymbolIndex
    BufferSnapshot o-- "0..1" SyntaxMap
    SyntaxMap o-- Language : pins native library
    LanguageRegistry o-- Language
```

`BufferSnapshot` denotes the [language projection](../language/README.md).
The workspace and a semantic reader can share one text allocation while
only the reader holds syntax. Each `SyntaxMap` owns its tree. The grammar
and its library remain alive through the last reader, even after eviction.

| API | Result | Typical use |
| --- | --- | --- |
| `SemanticIndex::snapshot(document_id, path, frontiers, input)` | Owned `SemanticSnapshot` | Pair a language snapshot with evidence for a checkout. |
| `buffer()` | Borrowed language snapshot | Inspect the exact text and optional syntax. |
| `evidence()` or `into_evidence()` | Borrowed or owned `ParsedDocument` | Inspect occurrences, parse quality, references and coverage. |
| `selector` | Optional serializable `SemanticSelector` | Save the original quote, enclosing occurrence and parser fingerprint. |
| `resolve` | JSON projection | Present current candidates, confidence and native evidence to a caller. |

The caller supplies the frontier of the view being read. The index computes
the digest from that projection on a miss. Selection results borrow the
snapshot. A selector can outlive it. Serialization omits the source and
symbol index, so live queries require a snapshot of the selected checkout.

## Parsing and lookup

1. Declare selectors before loading native code. A missing parser keeps its
   priority and diagnostic. An ambiguous or unavailable binding yields plain
   text without stale syntax from an earlier binding.
2. [EvidenceCache](src/cache.rs) holds up to 16 documents, 4 MiB of source
   and 50,000 occurrences and references per loaded grammar. Entries that
   exceed a limit on their own bypass insertion, preserving other documents.
   A hit requires
   the document ID, path and exact text allocation. A metadata change shares
   the syntax and recomputes occurrence IDs for the requested frontier.
   Previously returned evidence remains immutable.
3. Changed text can reuse the prior tree only through a validated edit batch
   for its exact preimage. The language crate reparses a private copy.
   Reconstructed or skipped revisions parse from scratch. Queries run again
   over the resulting tree. Timeouts and limited results cannot replace a
   complete cache entry.

[index.rs](src/index.rs) stores spans in a SumTree with byte bounds.
`selection` prunes disjoint spans, finds enclosing declarations and
collects reference candidates. Check `truncated` when results reach the
48-region or 24-reference limits. `declaration_at` expands a name to its
smallest enclosing declaration. `symbols` returns `None` for incomplete
coverage. Add `@reference.*` captures for call-site queries. A same-name
candidate may need [LSP resolution](../service/src/lsp_query.rs).

## Interpreting an attachment

[semantic.rs](src/semantic.rs) derives a logical symbol ID from the
introduction operation. It chooses the smallest enclosing occurrence
and requires complete parse quality. A `historical` request creates no
selector. `fragment` follows the quote, while `symbol` can select a
declaration, signature or body.

For example, consider a function copied to a second file and then removed
from the first. While native anchors and compatible syntax identify the
original, the projection can remain `confirmed`. After removal a unique
structural match may be `inferred`. Multiple matches can be `ambiguous`.
Changed parser fingerprints, incomplete evidence or a query that filters
out the function can leave the result `pending`. Absence alone cannot prove
deletion. Keep the native resolution available and explicitly rebind an
inferred target before a direct edit.

## Verification

Run from the repository root with a C compiler available.

```sh
cargo test --locked -p semantic
cargo test --locked -p semantic incremental_and_cold_evidence_agree_across_edits_and_history
cargo build --locked
python3 tests/treesitter.py
```

The [process suite](../../tests/treesitter.py) uses
[locally cached parser sources](../../tests/parser_fixtures.py). Unit tests
also cover duplicate moves, query predicates and incomplete syntax.
