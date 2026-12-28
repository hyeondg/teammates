# Collaborative documents and conversation memory

**Proposal for review · 28 December 2026 · Baseline `92e86bf4`**

A conversation is a durable, shared document. An agent saves memory by appending a
message and retrieves memory by finding a passage and reading its surrounding
blocks. Several people and ACP sessions can contribute to the same conversation.
Source text and conversations have independent replication histories.

## Example

A reviewer publishes a message containing a question, a reference to a function,
and a URL. A second agent cites the question and function together. The agent
selects the question as the head and the URL as the exclusive end. Reading the
passage returns two blocks. Opening the function requires a separate authorized
read. Neither action downloads the URL.

Pinning the passage preserves the two blocks, including the reference as written.
To reproduce the exact source code, the function reference also needs its own
source pin. A conversation version alone cannot identify a source revision.

## Ownership and identity

The existing [workspace Thread](../../crates/workspace/src/thread.rs) represents
a branch. The [ACP thread](../../crates/acp_thread/README.md) tracks execution.
Introduce `ConversationId` for the durable conversation and `BlockId` for a
stable block. Register both with the existing
[identifier macro](../../crates/protocol/src/identity.rs). Retain `DocumentId`
for source files and `MessageId` for authored contributions.

Following Zed's [buffer and snapshot model](https://github.com/zed-industries/zed/blob/7de85334f17d1260bd7b1ab88657028a2973f9d9/crates/language/src/buffer.rs),
expose concrete Rust types and immutable read views. Keep the replication
engine private. Each document owns a separate replica.

```mermaid
classDiagram
    class Workspace {
        +document()
        +conversation()
        +resolve()
    }
    class TextDocument {
        +DocumentId id
        +edit()
        +anchor_block()
        +snapshot()
    }
    class ConversationDocument {
        +ConversationId id
        +append()
        +reply()
        +snapshot()
    }
    class Message {
        +MessageId id
        +ActorId author
    }
    class ContentBlock {
        +BlockId id
        +BlockContent content
    }
    class Reference {
        +DocumentRef target
        +BlockSelection selection
        +ReferenceMode mode
    }
    class ResolvedPassage {
        +version()
        +iter()
    }
    Workspace --> TextDocument
    Workspace --> ConversationDocument
    Workspace ..> ResolvedPassage : resolves a reference
    TextDocument *-- Replica
    ConversationDocument *-- Replica
    ConversationDocument *-- "0..*" Message
    Message *-- "1..*" ContentBlock
    ContentBlock --> "0..1" Reference
    ResolvedPassage --> "1" Snapshot
```

## Public API contracts

The names below describe proposed Rust operations. They do not imply an existing
API or wire format.

| Operation | Contract |
| --- | --- |
| `TextDocument::anchor_block(range)` | Assign a stable block ID to a CRDT-anchored source range. Preserve ordinary text editing. |
| `ConversationDocument::append(blocks)` | Publish one nonempty, ordered message atomically and return its message ID and block IDs. |
| `ConversationDocument::reply(parent, blocks)` | Append a message with a validated parent message ID. Preserve flat traversal order. |
| `snapshot()` | Read a consistent document revision with its derived indexes. |
| `Workspace::resolve(reference)` | Check access and return a passage bound to one target snapshot. |
| `ResolvedPassage::iter()` | Visit selected blocks in order with their originating message or source location. |

A content block carries text, code, an image, a file locator, a URL, a tool call,
a tool result, or a document reference. Blocks have no children. Prefer a managed
document reference when a file must survive renames. Interpret file paths relative
to an authorized workspace root. Store external locators without fetching them.
Capturing external bytes remains a separate design decision.

## Selecting a passage

A reference combines a source or conversation identity, a selection, and a
version mode. Resolve the target within the authorized workspace and branch.
The head identifies the first included block. The snapshot supplies successors.

| Selection | Result for A, B, C, D, E |
| --- | --- |
| `Single(B)` | B |
| `Range { start: B, end: E }` | B, C, D |
| `From(C)` | C, D, E |
| `All` | A, B, C, D, E |

Conversation order follows message order and then block order within each
message. A passage can cross message boundaries. For source documents, order
registered ranges by start, end, then block ID within the snapshot. Source
traversal visits registered blocks only.

- **Live** resolves the latest admitted revision once per read. Inserting X
  between B and C changes the next live read of the bounded passage to B, X, C, D.
- **Pinned** resolves the recorded target revision. Its result remains B, C, D
  while that revision is retained and readable.
- **Invalid boundaries** produce an error for missing, deleted, reversed, or
  foreign endpoints. A missing end must never silently expand a bounded read.
  Equal valid endpoints select an empty passage.
- **Unavailable history** produces an explicit error. Never substitute current
  content for a missing pin.

Bind every pin to its target document and replication history. The existing
thread-scoped version alone cannot disambiguate independent document histories.
Validate membership before resolving a pin. Recheck access when following each
reference. Iteration leaves embedded references unexpanded, even for cycles.

## Replication and indexing

Loro owns replicated order and block content. Derive the next block from that
order so concurrent insertions do not compete for one mutable successor field.
Maintain a private lookup from stable block IDs to positions in each snapshot.
Use Rope for source text and SumTree for conversation summaries and traversal.
Publish a snapshot only when its index and replicated state describe the same
revision. Rebuilding indexes must reproduce the same passage.

Keep text undo local to the text API. Represent corrections to published
conversation messages as additional authored contributions. Preserve the
original message identity and attribution. An ACP session ending leaves
published messages intact.

## Agent access

Extend the [ACP provider](../acp-provider.md) with proposed `memory.query` and
`memory.append` operations. The current provider exposes file, thread, and
related evidence reads. Conversation search and append require additional work.

Workspace policy configures default and allowed scopes. A query may combine
permitted scopes and returns passage references with provenance. An append
targets one conversation. The owner derives authorship from the authenticated
caller and uses an operation ID to deduplicate retries. Reusing an operation ID
with a different payload must fail. A reference grants no additional authority.

## Proposed implementation and verification

| Phase | Scope | Acceptance check |
| --- | --- | --- |
| P0 | Typed identities, blocks, selectors, and pins | Round-trip each variant and reject malformed wire values. |
| P1 | Independent conversation replicas | Merge concurrent offline appends in either order and verify identical visible sequences. |
| P2 | Snapshot indexes and cursors | Compare indexed traversal with a full scan before and after rebuilding indexes. |
| P3 | Cross-document resolution | Exercise deleted endpoints, foreign pins, denied access, and concurrent edits during traversal. |
| P4 | Persistence and recovery | Reopen after a crash and verify committed messages, retained pins, and retry receipts. |
| P5 | ACP tools and configurable scopes | Verify cross-session recall, scope isolation, and exactly one publication after retry. |

Implementation requires separate approval. This proposal leaves historical
retention duration, external capture policy, and migration of existing
thread-scoped data open for review.
