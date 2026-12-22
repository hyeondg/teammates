# store

`Store` persists immutable captures, event history, agent runs and
integration receipts in SQLite. It also records agent coordination, scheduled
work and GitHub sharing grants. The [workspace](../workspace/README.md)
manages Loro history in the same database.

[Archive](src/archive.rs) exposes root-bound, read-only historical queries.
The [local CLI](../teammates/README.md#historical-runs) opens a read
transaction without running any migrations. The normal socket owner uses
`Store::open_workspace` to retain access control without job recovery.
The automation client acquires its own lock and calls `Store::open_automation` to reconcile jobs after verifying workspace identity.

`Store::initialize_workspace` performs the schema and root checks without
reconciling interrupted jobs. The workspace-only owner uses this migration
entry point and drops the connection. It never opens a Rig transcript.
`Store::reviewable_draft` validates historical task eligibility before exposing
a bounded source and provenance to [integration](../workspace/src/integration.rs).

## Durable automation records

The [record definitions](src/records.rs) are available as
`store::{Run, Proposal, Event, CaptureInput, CapturedDocument}`.
The [protocol](../protocol/README.md#preserving-a-capture) defines shared values.
The store owns the full capture and the proposal projection.

```mermaid
classDiagram
    class Run {
        RunId id
        SnapshotId snapshot_id
        String generation
        agent()
    }
    class Proposal {
        ProposalId id
        String run_generation
        replacement_text()
    }
    class Event {
        EventId id
        String sequence
        String kind
    }
    Run "1" <-- "1..*" Event : run_id
    Run "1" <-- "0..1" Proposal : run_id
    Run --> "0..1" Actor : attribution
    Run "1" --> "1" CapturedDocument : snapshot_id
    Proposal --> CapturedDocument : base
```

- Allocate `RunId` before capture. One transaction writes `buffer.captured`,
  `run.started` and `run.context_pinned` in order, the capture and its source,
  the run and the command receipt. Any failure rolls back all of them.
  Deferred foreign keys permit the first event and capture to precede
  the run row. The commit requires one capture for exactly that run.
- Event parents, run pointers and proposal references use composite foreign
  keys with `run_id`. A valid ID from another run cannot satisfy them.
  Manifest version 3 pins the prompt and context independently of previous
  completions. `messages_hash` preserves completion evidence for its own run.
- A private execution event advances the workspace publication sequence with
  `workspace.checkpoint` at unchanged frontiers. The public entry omits the
  event kind, payload and subject. The private archive retains the original.
- Archive listing and search exclude rows in `task_runs`. A local owner may
  fetch events or pinned context by exact run ID. Guests require an explicit
  run grant and receive only the conversation projection.
  Reading an event or a historical run grants no permission. `Run::agent`
  rejects missing and human attribution. The automation owner checks the
  attributed agent's grants for each requested operation.
- A proposal retains the exact snapshot and run generation used to produce
  it. Creation checks the running generation in the same transaction as the
  proposal and its event. Joining replacement lines with LF preserves a
  trailing empty line and therefore a final newline.

## Document captures

```mermaid
classDiagram
    direction TB
    class CaptureInput {
        DocumentPin source
        ProjectPath path
        String text
    }
    class CapturedDocument {
        -SnapshotId id
        -RunId run_id
        -CaptureInput input
        -ContentHash content_hash
    }
    class DocumentPin {
        DocumentId uuid
        Version version
    }
    class TaskSource {
        DocumentPin pin
        ProjectPath path
        ContentHash content_hash
    }
    class Task {
        RunId run_id
    }
    CapturedDocument *-- CaptureInput : binds once
    CaptureInput *-- DocumentPin
    CapturedDocument ..> TaskSource : automation projects
    TaskSource *-- DocumentPin
    Task *-- TaskSource
    AgentInput *-- Task
```

`DocumentPin` abbreviates `Identifier<DocumentId>`. The diagram spans store
and agent types. Automation performs the projection between independent crates.

1. Automation takes the complete editor text and validated path from one
   retained document view. A staged fork uses the child's origin pin even
   when its bytes equal the parent's.
2. The store consumes `CaptureInput` during run admission. It rejects NUL
   and bodies over 1 MiB, computes the digest and checks the pinned task
   context before committing. Equal captures may share a blob. They have
   distinct capture IDs. No setter can change the resulting record.
3. `snapshots` binds the run, path and digest. `snapshot_sources` stores
   the document pin. `blobs` stores the exact UTF-8 bytes. Restoring a capture
   revalidates the input and compares the computed digest with the stored
   value. Restoration reads neither the current buffer nor the working file.
4. `Store::task_capture` checks the run, pin, path and hash before
   dispatch and again for authorized reads. A metadata match alone conveys
   no authority. The task contains no captured text.
5. A proposal retains its original capture and run generation. Only its
   base serializer projects the eight JSON fields `id`, `run_id`,
   `path`, `lines`, `content_hash`, `document_id`, `thread_id` and `frontiers`.
   Splitting on LF preserves the final empty segment.

## Opening a database

The [CLI](../teammates/src/main.rs) acquires an exclusive owner lock before
calling [Store::open_workspace](src/store.rs). Supply an absolute database path and
an existing project directory. The store canonicalizes the root and checks
the stored project binding before startup recovery. Opening a second owner
can interrupt active runs, so use the existing socket for another client.

The connection uses foreign keys, recursive triggers, WAL, full synchronous
writes and a three-second busy timeout. On a new file the store installs
[018_store.sql](../../migrations/018_store.sql) at SQLite `user_version` 13.
[019_workspace.sql](../../migrations/019_workspace.sql) and
[021_thread_publications.sql](../../migrations/021_thread_publications.sql)
initialize workspace schema 14. The owner rejects previous layouts. Finish pending work on the
old installation and preserve the original database, WAL and journals with
the matching binary. Start with a new database and fresh editor journals.

`workspace_state.origin` and `thread_forks.origin` contain the initial
frontiers. Publications change `workspace_state.frontiers` or
`thread_heads.frontiers`. Each row inherits its scope from the owner or
the Thread key. The primary ID derives from `workspace_id`. A retained
view uses the composite key `(thread_id, frontiers)`. Separate uniqueness
indexes cover primary and child publications because SQLite treats null
branch keys as distinct.

`thread_publications` stores each immutable vertex exactly once. The
publication UUID is unique. Within a Thread both the revision and the
canonical Loro frontiers are unique. Every origin has revision zero.
A Delta at position `n` references publication `n` and starts at `n − 1`
on the same Thread. The `thread_transitions` view joins the change to
both pins. Each must match the linked change's
`before_frontiers` and `after_frontiers`. Restoration recomputes each
UUID, checks contiguous positions and verifies the final checkpoint.
`thread_deltas.metadata.authored` retains two scoped author checkouts.
For positive revisions, `thread_deltas.metadata.actor` supplies the
mandatory actor snapshot for `after`. Restoration checks it against the
Loro operation. The actor is stored alongside the operation because the
resulting checkout becomes known only after Loro commits it. Revision zero
has no Delta and always uses the reserved origin actor. The fork receipt
distinguishes `origin.actor` from its initiating `actor`.

This is a breaking change to persisted JSON.
Older fork receipts and service records with null actors cannot be restored.
Use a fresh workspace for this format and keep the previous database with
its matching binary.

Only published endpoints have local revisions. The publication transaction
commits its new vertex, Delta, change, snapshot, receipt and any private
offline dependency together.

The owner derives the in-memory content positions from the Loro operations
between consecutive checkouts, starting at the Thread origin. SQLite stores
the publication order and the checkpoint used to rebuild that index.

An offline edit can start before the previous publication. Its receipt in
`shared_operations` preserves the authored result for the next queued edit.

`snapshot_sources` saves the Thread ID alongside the document ID and
frontiers so an agent capture can be verified outside its original run.

## Current SQLite schema

[master.sql](../../migrations/master.sql) is an executable snapshot for an
empty SQLite database with FTS5. The owner tables, indexes, views and triggers
live in `main`. The script attaches two in-memory databases so the private
Rig transcript (`rig`) and per-checkout search index (`search`) remain
isolated. Both attachments disappear when the connection closes. At runtime
Rig opens its own persistent file and Memory builds a temporary index.

For each migration, update the appropriate startup code, run `just schema`
and commit the generated file in the same change. The generator opens a
clean database through Store and Workspace. It records both
version markers and a digest of the numbered files so data-only migrations
also require a refresh. The [schema test](../teammates/tests/schema.rs)
replays the script, compares the database objects, opens the workspace,
edits a document and checks database integrity and foreign keys.

Run `just schema-check` for a read-only comparison. Without Just, use these
commands to regenerate and verify the snapshot respectively.

```sh
TEAMMATES_WRITE_SCHEMA=1 cargo test --locked -p teammates --test schema
cargo test --locked -p teammates --test schema
```

## Following a job through storage

1. `start_scoped_task` checks the durable operation receipt and commits the
   source snapshot, job record, context and any staged fork together. A retry
   must match the ACP method name and parameters in the original fingerprint.
2. Automation records ACP prompt preparation and acceptance before processing
   the result. The store keeps the pinned document and version alongside the
   complete LF text. The content digest includes any final newline.
3. A tool invocation must belong to the active generation. Only a successful
   earlier read can authorize a draft. The invocation receipt and draft commit
   atomically. A repeated call ID with changed arguments fails.
4. A completed child draft enters human review through
   [workspace integration](../workspace/src/integration.rs). Verification
   and commit recheck the source, target and generation. The receipt and
   canonical edit commit together. No job authorizes an editor write.
5. Recovery interrupts unfinished runs and advances their generations.
   An interrupted run's draft stays `proposed` and cannot pass review.
   Restart never creates a proposal outcome or repeats an edit.

## Proposal and integration invariants

```mermaid
classDiagram
    class Proposal {
        ProposalId id
        RunId run_id
        string status
    }
    class Integration {
        OperationId op_id
        IntegrationCandidateId candidate_id
        VerificationId verification_id
        ProposalId proposal_id
        DeltaId delta_id
        JSON receipt
    }
    Run "1" <-- "0..1" Proposal : authored by
    Proposal "0..1" -- "0..1" Integration : proposal_id
    IntegrationCandidate "1" <-- "0..1" Verification : checks
    Verification "1" <-- "0..1" Integration : requires
    Integration "0..1" --> "1" Delta : publishes
```

- Every proposal starts as `proposed`. Rejection and application are terminal.
  A proposed draft is eligible only for a completed task at its captured
  generation. A delegated draft also requires a completed spawning parent at
  the recorded generation. The writer checks this again on receipt insertion.
- `integrations.proposal_id` is a unique, nullable foreign key. A branch-only
  integration leaves it null. A draft-backed integration must match the
  verified candidate's source, proposal, run and generation. The integration
  row owns the receipt. The proposal stores its status and last event.
- One SQLite transaction publishes the target Delta, saves the qualified
  operation and integration receipt, appends `proposal.integrated` with
  `proposal_id` and `candidate_id`, and changes exactly one pending proposal
  to `applied`. Failure rolls back every step. Rejection creates no integration.
- Replay looks up the qualified operation before testing current eligibility.
  Only the original candidate and verification recover the receipt. A fresh
  operation cannot consume a closed source or an applied proposal again.

## Other transaction boundaries

- [task.rs](src/task.rs) records task command fingerprints, invocation
  results, dependent runs and task handoffs. A draft requires a successful
  read receipt from an earlier turn of the same run and generation.
- The store allocates one `EventId` for `task.offered` and embeds it as
  `offer_id` before hashing the payload. Event insertion, run head update
  and command receipt commit together. A retry returns the saved receipt.
  An independent offer UUID fails validation. Acceptance checks the latest
  transfer for that run and compares the complete offer, then commits the
  successor, predecessor cancellation and receipt together. Generic tool
  events cannot create or consume offers.
- [fork.rs](src/fork.rs) persists a `StagedFork` inside the caller's
  transaction. It inserts the fork point, checkpoint and metadata. The
  pair `(parent_id, parent_publication_id)` identifies the inherited prefix.
  The composite foreign key binds the publication to its owning Thread.
  The new origin receives a separate UUID after the native marker commits.
  A dependent run and its fork can commit together.
- [append_delta](../workspace/src/history.rs) appends one row per admitted
  Delta to `thread_deltas`. The unique `(thread_id, position)` key orders
  each Thread from 1. The global `sequence` drives the scheduler, and
  the unique `change_sequence` links a Delta to its publication.
  A fork starts with a single origin publication and zero Delta rows.
  The first Delta starts at that origin regardless of inherited history.
- [schedule.rs](src/schedule.rs) stores versioned responsibility plans and
  occurrence slots. Each immutable `responsibility_occurrences` row reserves
  the unique `task_id` derived from its `id`. Admission checks the task and
  occurrence in the run context before persisting a fork. Denials reserve
  the same key without a run. Notifications and retries read stored IDs.
  Weekly schedules use IANA zones and ISO weekdays.
  A missing local time is skipped and a repeated time uses its first instant.
- [github.rs](src/github.rs) associates access with a numeric account ID.
  A changed login updates the display name without transferring grants.

## Verification

Run from the repository root.

```sh
cargo test --locked -p store
cargo test --locked -p teammates --test schema
cargo test --locked -p store startup_fences_unfinished_drafts_without_inventing_an_outcome
```

The focused tests cover database version checks, snapshot integrity and interrupted work.
