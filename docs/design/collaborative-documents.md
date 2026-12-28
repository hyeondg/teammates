# Collaborative documents and conversation memory

**Proposal for review · 28 December 2026 · Baseline `92e86bf4`**

**Each source file and each message is an independent document.** A conversation
is a view of related message revisions in the workspace ThreadGraph. People and
ACP sessions contribute to the same discussion without sharing a session or a
single conversation-wide Loro document.

Loro tracks edits inside each document. The [ThreadGraph](#threadgraph-and-the-rust-data-model)
records which revisions informed an action. The [write path](#atomic-write-path)
publishes document state and graph dependencies together.

## Workspace storage

Each workspace has one SQLite database for all its conversations. Each human
or agent message is represented by exactly one Markdown document identified
by its `MessageId`. The Markdown file is a logical view of the message
document. SQLite holds the durable Loro state and the ThreadGraph records.
A conversation groups message documents and their revisions within that database.

The workspace writer commits message updates, revision nodes, reply and
dependency edges, and operation receipts in the same SQLite transaction.
Each message retains its own Loro history within the shared database.

## Example

A reviewer publishes a message containing a question, a reference to a function,
and a URL. A second agent cites the question and function together. The agent
selects the question as the head and the URL as the exclusive end. Reading the
passage returns two blocks. Opening the function requires a separate authorized
read. Neither action downloads the URL.

Pinning the passage preserves the two blocks, including the reference as written.
To reproduce the exact source code, the function reference also needs its own
source pin. A message pin alone cannot identify a source revision.

## Ownership and identity

The existing [workspace Thread](../../crates/workspace/src/thread.rs) represents
a branch. The [ACP thread](../../crates/acp_thread/README.md) tracks execution.
Use `ThreadId` for a workspace branch, `DocumentId` for a source file, and
`MessageId` for a message document. A proposed `ConversationId` groups messages
for discovery and policy. It owns no text or causal clock. A stable `BlockId`
addresses a block within one document. Register new identifiers with the existing
[identifier macro](../../crates/protocol/src/identity.rs).

Following Zed's [buffer and snapshot model](https://github.com/zed-industries/zed/blob/7de85334f17d1260bd7b1ab88657028a2973f9d9/crates/language/src/buffer.rs),
share a document implementation and expose immutable snapshots. Every message
can be edited, parsed, forked, and synchronized independently.

```mermaid
classDiagram
    Workspace *-- ThreadGraph
    ThreadGraph *-- Thread
    ThreadGraph *-- RelationshipIndex
    Thread *-- RevisionNode : local publications
    RevisionNode *-- RevisionRef
    RevisionNode *-- Dependency
    Dependency --> RevisionNode : earlier target by ID
    RevisionRef --> Document : identifies a checkout
    Document *-- LoroDoc
    Document *-- Rope
    Rope *-- SumTree : chunks
    Document *-- ContentBlock : flat sequence
    LanguageService ..> Snapshot : analyzes
    Document ..> Snapshot : produces
```

## Public API contracts

| Operation | Contract |
| --- | --- |
| `publish_message` | Create a message document with ordered blocks and return its revision node and block IDs. |
| `reply` | Publish a new document with one or more exact parent revisions. |
| `edit` | Check the expected revision and publish a successor for the same document. |
| `anchor_block` | Associate a stable source block with a CRDT-anchored range. |
| `snapshot` | Load a consistent revision and its derived indexes. |
| `resolve` | Check access and return an immutable passage within one target document. |
| `ResolvedPassage::iter()` | Visit selected blocks in order with their originating message or source location. |

A content block carries text, code, an image, a file locator, a URL, a tool call,
a tool result, or a document reference. Blocks have no children. Prefer a managed
document reference when a file must survive renames. Interpret file paths relative
to an authorized workspace root. Store external locators without fetching them.
Capturing external bytes remains a separate design decision.

## Selecting a passage

A reference combines a source or message identity, a selection, and a
version mode. Resolve the target within the authorized workspace and branch.
The head identifies the first included block. The snapshot supplies successors.

| Selection | Result for A, B, C, D, E |
| --- | --- |
| `Single(B)` | B |
| `Range { start: B, end: E }` | B, C, D |
| `From(C)` | C, D, E |
| `All` | A, B, C, D, E |

A range stays within one message or source file. To cross message boundaries,
select additional nodes through the graph. Sibling replies may be concurrent.
A deterministic display order must never introduce a causal dependency.
Order registered source ranges by start, end, then block ID within the snapshot.

- **Live** resolves one current revision per read. Inserting X between B and C
  changes the next live read of the bounded passage to B, X, C, D.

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

## ThreadGraph and the Rust data model

At the baseline, [Workspace](../../crates/workspace/src/workspace.rs) holds a
primary thread and a branch map. Each [Thread](../../crates/workspace/src/thread.rs)
owns a Loro document. The following Rust sketches propose moving replication
into individual documents. They omit imports and supporting types.

### Revision identity and causality

Each revision node reuses a typed `DeltaId`. Its publication supplies the actor.
The node's revision reference selects a document, its originating branch, and
the Loro frontiers required for that checkout. The node ID distinguishes
publications even when their document contents coincide.

```rust
pub struct ThreadGraph {
    workspace_id: WorkspaceId,
    primary: ThreadId,
    threads: BTreeMap<ThreadId, Thread>,
    index: RelationshipIndex,
}

pub struct Thread {
    id: ThreadId,
    parent: Option<Identifier<PublicationId>>,
    local: Vec<RevisionNode>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub enum DocumentRef {
    Text(DocumentId),
    Message(MessageId),
}

pub struct RevisionRef {
    document: DocumentRef,
    thread: ThreadId,
    frontiers: Frontiers,
}

pub struct RevisionNode {
    id: DeltaId,
    publication: Publication,
    operation: OperationId,
    revision: RevisionRef,
    mutation: Mutation,
    dependencies: Vec<Dependency>,
}

pub enum Mutation {
    CreateSource,
    PublishMessage { conversation: ConversationId },
    Edit { base: DeltaId },
    Integrate { inputs: BTreeSet<DeltaId> },
}

pub struct Dependency {
    target: DeltaId,
    kind: RelationshipKind,
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub enum RelationshipKind {
    RepliesTo, References, Implements, Reviews, Supersedes, DerivedFrom,
}
```

A fork retains its parent's exact publication and records only local nodes.
Branch log order supports replay. Causality comes from edit bases, integration
inputs, and explicit dependencies on observed revisions. Validate each target
and reject cycles. Require edit bases and integration inputs to belong to the
same document as the result. An integration spanning several documents publishes
one result node per document as an atomic batch. A live content link can move
over time. A historical dependency always names the observed node.

Suppose B and C independently reply to A, then D summarizes both answers.
Arrows point from each new message to the revisions it used.

```mermaid
flowchart TD
    D["D · Synthesis"] --> B["B · First reply"]
    D --> C["C · Second reply"]
    B --> A["A · Original question"]
    C --> A
    A2["A2 · Edited question"] --> A
```

B and C remain siblings even if the owner commits B first. Neither reply moves
to A2. The same rule preserves the exact code revision reviewed by a message.

### Document replicas and derived views

```rust
pub struct Document {
    id: DocumentRef,
    replica: LoroDoc,
    text: Rope,
    blocks: SumTree<ContentBlock>,
}

pub struct ContentBlock {
    id: BlockId,
    content: BlockContent,
}

pub enum BlockContent {
    Text(AnchoredRange),
    Code { language: Option<String>, body: AnchoredRange },
    File(PathBuf),
    Url(Url),
    Image(Url),
    ToolCall { name: String, input: serde_json::Value },
    ToolResult { call: BlockId, output: serde_json::Value },
    Reference(Reference),
}
```

Keep text, block identities, ordering, and anchors in each document's Loro
state. Generalize the current [source anchors](../../crates/workspace/src/anchor.rs)
to handle either document kind. The Rope projects text into a SumTree of chunks.
A separate block tree aggregates block counts and lengths. Both projections
must describe the same revision. A conversation-wide index may summarize
messages for context selection and can be rebuilt from the graph.

### Storage and language boundaries

```rust
pub trait DocumentStore {
    fn create(&self, id: DocumentRef, initial: InitialContent) -> Result<StagedRevision>;
    fn snapshot(&self, at: &RevisionRef) -> Result<Snapshot>;
    fn edit(&self, expected: &RevisionRef, edits: &[Edit]) -> Result<StagedRevision>;
}

trait ReplicatedDocument: Sized {
    fn id(&self) -> DocumentRef;
    fn frontiers(&self) -> Frontiers;
    fn snapshot(&self) -> Result<Snapshot>;
    fn fork_at(&self, at: &Frontiers) -> Result<Self>;
    fn integrate(&mut self, update: ValidatedUpdate) -> Result<Frontiers>;
}

pub trait ThreadGraphStore {
    fn append(&mut self, write: StagedWrite) -> Result<Receipt>;
    fn fork(&mut self, at: Identifier<PublicationId>) -> Result<ThreadId>;
    fn integrate(&mut self, batch: IntegrationBatch) -> Result<Receipt>;
    fn parents(&self, id: DeltaId) -> Result<Vec<DeltaId>>;
    fn dependents(&self, id: DeltaId) -> Result<Vec<DeltaId>>;
    fn discussions_for(&self, file: DocumentId, block: BlockId) -> Result<Vec<DeltaId>>;
}

pub trait LanguageService {
    fn analyze(&self, snapshot: &Snapshot) -> Result<Analysis>;
}
```

Creation and edits stage isolated updates. Only the workspace writer publishes
them. A staged write binds the candidate revision and bytes to its expected
base, branch, operation ID, and dependencies. The writer derives authorship
from the caller. The language service can parse Markdown and embedded code
with Tree-sitter. When a suitable language server and project context exist,
map virtual code ranges back to the originating message snapshot. Tag results
with that revision and discard stale diagnostics.

### Navigating between documents

```rust
pub struct Reference {
    target: DocumentRef,
    selection: BlockSelection,
    mode: ReferenceMode,
}

pub enum BlockSelection {
    Single(BlockId),
    Range { start: BlockId, end: BlockId },
    From(BlockId),
    All,
}

pub enum ReferenceMode {
    Live,
    Pinned { publication: Identifier<PublicationId>, at: Frontiers },
}

pub trait ResolveReference {
    fn resolve(&self, reference: &Reference) -> Result<ResolvedPassage>;
}
```

Implement resolution on an authorized workspace view bound to a branch and
caller. For a pin, check that the publication maps the target to the recorded
frontiers. For a live reference, use the view's current publication. Return an
immutable passage holding the snapshot for the duration of iteration.

### Finding the discussion behind a change

```rust
#[derive(Default)]
struct RelationshipIndex {
    incoming: HashMap<DeltaId, Vec<(RelationshipKind, DeltaId)>>,
    mentions: HashMap<(DocumentRef, BlockId), BTreeSet<DeltaId>>,
}

impl RelationshipIndex {
    fn discussions_for(&self, file: DocumentId, block: BlockId)
        -> impl Iterator<Item = DeltaId> + '_
    {
        self.mentions.get(&(DocumentRef::Text(file), block))
            .into_iter().flatten().copied()
    }

    fn implementations_of(&self, proposal: DeltaId)
        -> impl Iterator<Item = DeltaId> + '_
    {
        self.incoming.get(&proposal).into_iter().flatten()
            .filter(|(kind, _)| *kind == RelationshipKind::Implements)
            .map(|(_, change)| *change)
    }
}
```

If message D2 cites source block B and edit D3 implements D2, index the citation
under the source document and B. D3 stores the outgoing link to D2. From B,
`discussions_for` finds D2 and `implementations_of` finds D3. From D3, follow
the stored link to D2. Rebuild these indexes from authorized graph snapshots.
Filter by access before returning IDs, counts, or content. Invalidate live range
memberships on target edits and preserve pinned memberships at their revisions.

## Atomic write path

1. Authenticate the caller and check branch, document, and dependency access.
   Look up the operation ID in the caller's workspace scope. Return the previous
   receipt for an identical retry and reject reuse with different input.
2. Capture the exact parent nodes the author observed. For a reply, allocate
   a new message document. For a source edit, stage against the expected base.
3. Apply the change to an isolated replica. Capture its resulting frontiers
   and the Loro bytes required to reconstruct it. Keep the published view intact.
4. Under the workspace writer, recheck authorization, operation uniqueness,
   target membership, and the expected document base. Reject a stale edit
   explicitly. A concurrent sibling reply alone does not invalidate a reply.
5. Commit the Loro update bytes, revision nodes, dependencies, branch
   checkpoint, and operation receipt in one transaction in the workspace
   SQLite database.
6. After commit, publish the new snapshot, refresh derived indexes, notify
   subscribers, and schedule parsing. Readers must wait for matching projections
   or rebuild them. A crash after commit is recoverable from the stored bytes
   and receipt.

### Consistency checks

- Publish B and C offline in opposite delivery orders. Both retain A as their
  only reply parent. D retains both parents after A is edited.
- Fork a workspace and integrate only the source edit. Confirm the destination
  cannot read an unshared discussion through reverse lookup.
- Interrupt the writer before and after commit. Verify that no node points to
  missing bytes and a retry publishes exactly once.
- Rebuild the indexes and compare lookups against the authoritative graph.
  Check that delayed language results cannot overwrite a newer revision.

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
| P1 | Independent message and source replicas | Deliver concurrent replies in either order and verify the same dependency graph. |
| P2 | Snapshot indexes and cursors | Compare indexed traversal with a full scan before and after rebuilding indexes. |
| P3 | Cross-document resolution | Exercise deleted endpoints, foreign pins, denied access, and concurrent edits during traversal. |
| P4 | Persistence and recovery | Reopen after a crash and verify committed messages, retained pins, and retry receipts. |
| P5 | ACP tools and configurable scopes | Verify cross-session recall, scope isolation, and exactly one publication after retry. |

Implementation requires separate approval. This proposal leaves historical
retention duration, external capture policy, and migration of existing
thread-scoped data open for review.
