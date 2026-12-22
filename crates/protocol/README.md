# protocol

This crate defines the Rust types shared by the Teammates owner, storage
layers and agent adapters. Start with [protocol.rs](src/protocol.rs) for the
wire envelope and [the protocol reference](../../docs/protocol.md) for
endpoint parameters. The [service](../service/README.md) decides which
requests each connection may execute.

The [store](../store/README.md#durable-automation-records) owns persisted sessions, runs, proposals and events.
Historical decoding does not authorize a method. `project_workspace_changes` preserves the sequence and version of old execution publications as `workspace.checkpoint` entries.
Job commands use the [automation endpoint](../automation/src/jobs.rs) and have no workspace request variants. The
[baseline](../../tests/v1-methods.txt) freezes the original 92 wire names.
The additional review and language messages are routed through a separate
[ACP extension registry](../acp/src/provider.rs). Adding a private method
never publishes it over ACP.

## Reading a request

A local shared client starts with a JSON line such as this one.

```json
{"v":1,"id":"hello-1","method":"hello","params":{"client_instance_id":"f63d46ef-301a-4ff8-a243-9429db16ccf9"}}
```

`Request` deserializes the version, string correlation ID, `Method` and
JSON parameters. Omitted parameters default to JSON null. The helpers
`response` and `error` echo the request ID. A `notification` carries an
event name and data, so a client must be able to receive events while it
waits for a response. The frame limit is 8 MiB. The buffer body limit is
1 MiB. The transport and capture code enforce these limits separately.

[method.rs](src/method.rs) generates the enum, exact wire spellings and
group predicates from one list. Unknown names map to `Method::Unknown`.
A spelling change can affect persisted fingerprints and Thread history.
When adding a method, check dispatch, transport access, replay behavior and
the protocol reference together.

## Choosing an identifier

| Question | Representation | Example |
| --- | --- | --- |
| Which object? | Typed UUID | `DocumentId` survives a rename. |
| Which observation? | `Identifier<DocumentId>` | A document UUID with its Thread ID and causal frontiers. |
| Which logical write? | `OperationId` | Reuse it with the same input after a lost reply. |
| Which request on this connection? | `Request.id` | A string such as `hello-1`. |

[identity.rs](src/identity.rs) accepts canonical lowercase, hyphenated,
non-nil UUID strings. The sealed `EntityId` trait covers parsing and typed
keys. Only types implementing `Pinnable` can be paired with a checkout.
`DocumentId` selects `Version` and `PublicationId` selects `PublishedVersion`.
Adding a new UUID type never grants it a checkout or a revision.

A document pin contains `uuid: DocumentId` and `version: Version`. The
version holds `thread_id` and `frontiers`. Detached checkouts can carry
this pair without appearing in the publication log.

`Identifier<PublicationId>` carries a UUID and a `PublishedVersion`. This
wraps the checkout with a `u64` revision, flattened into one `version`
object on the wire. The UUID derives from the domain `publication` and
the UTF-8 key `<thread UUID>/<canonical base64 frontiers>`. The ordinal
is verified against the log independently. Deserialization validates shape
and encoding. Only the workspace can establish that a pin was admitted.

`encode_frontiers` produces standard base64 of Loro's canonical encoding.
`decode_frontiers` rejects malformed and noncanonical data. Decoding cannot
establish Thread membership. The [workspace](../workspace/README.md)
checks the selected Thread's origin, fork markers and retained history.
Only published frontiers can select a fork point or a Memory view.

Each `thread.ancestry` item identifies the child origin and its parent
publication. History entries carry a `before` pin and an `after` publication.
Each `Publication` pairs an `id` pin with exactly one `Actor` snapshot.
`Actor::origin()` owns revision zero. `Actor::system()` records internal
service events. Both have reserved deterministic IDs. The publication
decoder accepts these identities only in their canonical form. The
ordinary actor decoder rejects both kinds and reserved IDs, including
delegation through a reserved parent. Historical grants convey no authority.

A child's first local transition starts at its own origin. Follow
the parent pin to cross a fork, including one at revision zero.
Lexical ordering of base64 strings cannot establish causal order.

## Identity boundaries

```mermaid
classDiagram
    direction TB
    class ProfileKey {
        String key
    }
    class ExecutionLabel {
        Profile(ProfileKey)
        Delegated(ActorId)
    }
    class Actor {
        ActorId id
        ActorKind kind
        Grants grants
    }
    class Run {
        RunId id
        ExecutionLabel execution_label
    }
    class Publication {
        Identifier~PublicationId~ id
        Actor actor
    }
    ProfileKey --> Actor : owner resolves
    ExecutionLabel --> ProfileKey : configured
    Run *-- ExecutionLabel
    Run --> Actor : captured
    Publication *-- Actor : attributed to
```

A profile key contains 1–64 ASCII letters, digits, underscores or hyphens.
It can resemble a UUID. Registry lookup remains mandatory for configured
jobs. Agent IDs derive exclusively from `teammates:actor:agent` and
`<replica>:agent:<profile_key>`. This is an intentional identity reset.
Never alias historical principals or transfer grants. A delegated actor
gets a fresh ID and its immediate parent's ID. A delegated label cannot
stand in for the parent or accept a profile handoff. The store maps the
typed execution label to `runs.agent_id`. Profile lookup uses the pinned
context's `profile_key`. Author attribution always uses the captured Actor.

```mermaid
classDiagram
    direction TB
    OperationId --> OperationId : scope shared issuer
    OperationId --> QualifiedOperationId : select branch
    QualifiedOperationId --> ReplyId : same UUID
    QualifiedOperationId --> ClaimId : ordinary claim
    QualifiedOperationId --> DeltaId : include ThreadId
    IntegrationCandidateId --> ClaimId : preview only
    DeltaId --> PublicationId : resulting checkout
```

Shared editors qualify the caller UUID once with UID and ClientId using the
JSON tuple under `shared-operation`. A local request already belongs to
the owner. Primary admission preserves that key. A child derives
`branch-operation` from `<child>/<key>`. Only a qualified key can create
an ordinary claim, reply or Delta. Replay verifies the stored qualified
key against the Thread and Delta without scoping it again. An identical
retry returns the stored receipt. A changed request under that key fails.

The SQL expression index and private Loro operation record use `file_id`.
The history decoder maps this field exactly once to `document_id` and
rejects duplicate representations. The Memory index keeps internal column
names. Its public evidence uses `document_id`, `annotation_id` and `actor`.
The public request decoder rejects the retired names. No SQL column change
or UUID allocation accompanies these projections.

## Identifier registry

Register each shared record identity once in [identity.rs](src/identity.rs)
and document it here in declaration order. Registration provides canonical
parsing, serialization and a distinct Rust type. Fresh allocation requires
an explicit `RandomId` implementation. Import `protocol::RandomId` to call
`random()`. Deterministic constructors derive an ID from existing records or
encoded inputs. A type can support both operations, as `OperationId` does.

The flat registry names each type once. `ExecutionSessionId(random)` allows fresh
allocation. `OperationId(random, derive)` also allows domain-separated
derivation. A bare entry such as `DeltaId` uses its named constructor
`DeltaId::from_operation`. A bare entry has no generic allocation or derivation method.
Only the two explicit `Pinnable` implementations can select checkouts.

```mermaid
classDiagram
    class EntityId {
        <<interface>>
        parse()
    }
    class RandomId {
        <<interface>>
        random()
    }
    class Pinnable {
        <<interface>>
        Version
    }
    EntityId <|-- RandomId
    EntityId <|-- Pinnable
    RandomId <|.. ExecutionSessionId
    RandomId <|.. NativeSessionId
    RandomId <|.. DocumentId
    Pinnable <|.. DocumentId
    Pinnable <|.. PublicationId
    EntityId <|.. DeltaId
    DeltaId ..> OperationId : from_operation
    ThreadStore ..> NativeSessionId : scoped lookup
```

Use the registered type for the owning struct, references, and map keys.
Reuse the same type when a field refers to an existing entity. For example,
`Approval.id` refers to the candidate and therefore uses `ReviewCandidateId`.
Review and integration each publish a field named `candidate_id`, but they
identify different records.

Only this module handles raw UUIDs. Use `DocumentId::random()` for a new
document and `DocumentId::parse(value, "document_id")` for external text.
Prefer a named constructor for a derived key. Keep
canonical strings at the wire and SQLite boundaries. A string carries no
type tag, so the receiving endpoint must check the record, its scope and
the caller's authority. External identifiers such as model profile names,
provider call IDs and request correlation strings follow their own protocols.

| Rust type | Identity or reference |
| --- | --- |
| `ExecutionSessionId` | Project execution history shared by captures, runs, proposals and events |
| `NativeSessionId` | Native agent conversation, ephemeral for a task or resumable in its private transcript store |
| `SnapshotId` | Immutable source capture for a run or proposal |
| `WorkspaceId` | Project workspace shared across replicas |
| `ThreadId` | Primary or forked Thread, including the owner of a pinned observation |
| `DocumentId` | Document across renames, exposed as `document_id` |
| `AnnotationId` | Anchored annotation across Delta history and Memory (`annotation_id`) |
| `ActorId` | Human or agent identity, including an agent's parent |
| `RunId` | Agent execution, including parent and child execution references |
| `TaskId` | Assignment spanning attempts, derived for a scheduled root and random for ordinary submissions and spawns |
| `ClientId` | Enrolled editor or automation client instance |
| `OperationId` | Logical mutation, including scoped and retry identities |
| `ReplicaId` | Local replica that owns independent change streams |
| `ReviewSourceId` | Pinned source issued for delegated review |
| `ReviewCandidateId` | Single candidate derived from a delegated source and referenced by its approval |
| `ReadReceiptId` | Successful delegated read required to stage that replacement |
| `ProposalId` | Durable edit proposed by an automation run, linked to at most one integration receipt |
| `EventId` | Stored execution event, also referenced by permission requests and handoff `offer_id` |
| `InvocationReceiptId` | Task tool result, including the read required by a task draft |
| `ResponsibilityId` | Recurring responsibility across plan revisions |
| `OccurrenceId` | One scheduled or manual occurrence of a responsibility |
| `ConnectionId` | Live transport connection used to fence stale clients |
| `ServerGenerationId` | Running language server instance associated with evidence |
| `MessageId` | Persisted native user or agent message |
| `DeltaId` | Edge derived from the Thread and admitted operation |
| `PublicationId` | A single admitted Thread checkout, including revision zero. |
| `ClaimId` | Binding, workflow or rename claim, including staged rename previews |
| `ReplyId` | Discussion reply and its reference in observed replies |
| `ContextId` | Deterministic selection or discussion context |
| `RootId` | Workspace root derived from the workspace identity |
| `IntegrationCandidateId` | Prepared or resolved Thread comparison |
| `VerificationId` | Round-trip verification evidence for an integration candidate |
| `StreamId` | Primary or child change stream scoped to a replica |
| `LanguageModelId` | Identity of a language model independent of its display name |
| `LanguageModelProviderId` | Identity of the provider associated with a language model |

Model identities use separate `language-model-provider/v1` and
`language-model/v1` domains. Each field starts with its byte length as a
big-endian unsigned 64-bit integer. The provider fields are the profile key,
canonical Rig selection, preset route and normalized endpoint. The model
fields are the 16 provider UUID bytes and the exact upstream key. A delimiter
inside a field cannot alter the field boundaries. Credential values and
display names never enter these keys. A model UUID confers no access.

The protocol tests compare this table with the registry and verify canonical
serialization. The workspace dependency test restricts direct use of the
`uuid` crate to `protocol`. Clippy flags raw UUIDs outside the identity module.

## Session namespaces

```mermaid
classDiagram
    Store ..> ExecutionSessionId : issues
    Archive ..> ExecutionSessionId : queries
    ExecutionSessionId "1" <-- "*" Run : session_id
    Run "0..1" <-- "*" Event : run_id
    Event --> ExecutionSessionId : session_id
```

```mermaid
classDiagram
    NativeAgent ..> NativeSessionId : issues
    ThreadStore ..> NativeSessionId : scoped lookup
    NativeAgent --> ThreadStore : standalone resume
    NativeSessionId ..> AcpSessionId : encode at boundary
    ExternalAgent --> AcpSessionId : provider handle
```

The two local types allocate canonical UUIDs independently. There is no
shared session type or conversion between them. Equal UUID text can occur
in separate databases. Select the issuer from the endpoint and field before
parsing. Never join stores by UUID equality.

- `ExecutionSessionId` identifies `sessions.id` in the project database.
  Run handles, event envelopes, archive queries and sharing grants use this
  namespace. The project root and access grants still govern visibility.
- `NativeSessionId` identifies a native conversation. Only the standalone
  endpoint persists it in `rig_sessions.id`. Resume requires the same
  profile scope, configuration revision and working directory. Messages,
  checkpoints and submission receipts remain profile-scoped.
- `AcpSessionId` in the diagram denotes the SDK's `schema::SessionId`.
  External providers own these opaque strings, even when they resemble
  UUIDs. The native endpoint encodes its own IDs as ACP strings at dispatch.
  A prompt receipt's nested `payload.session_id` identifies that conversation.
  Its enclosing event's `session_id` identifies execution history.

## Scheduled tasks and delegated candidates

| Constructor | UTF-8 domain | Parent |
| --- | --- | --- |
| `TaskId::for_occurrence` | `teammates:task:occurrence:v1` | `OccurrenceId` |
| `ReviewCandidateId::for_source` | `teammates:review:candidate:v1` | `ReviewSourceId` |

Each constructor hashes the domain, one zero byte and the parent's 16 UUID
bytes in network order with SHA-256. It takes the first 16 digest bytes and
sets the UUID version to 8 and the RFC variant. The domains, framing and
byte order are durable contracts tested by `durable_identity_vectors`.

```mermaid
classDiagram
    Responsibility "1" --> "*" Occurrence : admits
    Occurrence "0..1" --> "1" TaskId : reserves
    Occurrence "0..1" --> "0..1" Run : starts
    Run "*" --> "1" TaskId : uses
    ReviewSource "1" --> "0..1" ReadReceipt : issues
    ReviewSource "1" --> "0..1" ReviewCandidate : stages
    ReviewCandidate "0..1" --> "1" ReadReceipt : requires
    ReviewCandidate "1" --> "0..1" Approval : identifies
```

- Each admitted occurrence, including a manual trigger or denial, reserves
  one root task ID. Ordinary submissions and spawned tasks allocate random
  IDs. A handoff retains the existing task. Replay returns the saved result.
- A source may expire without a candidate. Only a successful conditional
  stage publishes its candidate ID. The ID is predictable and grants no
  authority. The random grant and read receipt retain separate lifetimes.
  Rejection, revocation and commit never reopen the source.
- Supporting multiple independent root tasks per occurrence or successive
  drafts per source would require new identity rules before changing these
  cardinalities.

## Values outside the registry

- `ReviewGrant` is a single-use bearer credential. Issue it at capture,
  store only `token_hash()` and consume it with `into_wire()` for the private
  response. Parsing a presented grant checks UUID syntax. The atomic database
  update checks its owner, Thread, expiry and connection. Debug output is
  redacted. The type implements neither `Display` nor `Serialize`.
- A permission prompt gets a fresh ACP `ToolCallId` at the adapter boundary.
  A provider call ID still belongs to the provider.
- `DocumentId::semantic_key` supplies the syntax index with a scoped string.
  This cache key must never replace a document ID in a response.
- A handoff uses the issuing `task.offered` event’s `EventId`. Its wire
  field remains `offer_id`. The store validates both event and payload.

## Preserving a capture

The protocol defines three values shared by the owner, automation and agents.

| Value | Invariant |
| --- | --- |
| `Identifier<DocumentId>` | The document UUID selects an incarnation. Its version selects one Thread and exact causal frontiers. |
| [ProjectPath](src/path.rs) | A nonempty UTF-8 path of at most 4096 bytes uses forward slashes. Empty components, dot components, parent traversal, absolute paths, backslashes and NUL are rejected. Filesystem containment is checked separately by the store. |
| [ContentHash](src/content.rs) | The lowercase 64-digit SHA-256 digest covers every byte, including the final LF. Streamed rope chunks and contiguous bytes produce the same value. No normalization occurs during hashing. |

[CapturedDocument](../store/README.md#document-captures) owns the session binding
and the text. `SnapshotId` identifies one durable capture. Equal hashes establish
neither checkout identity nor permission to read. An agent receives only the
[task source](../agent/README.md#authorization-invariants) and authorized context.

## Resolving authority

[actor.rs](src/actor.rs) represents humans and agents with one `Actor`.
A delegated agent receives a new ID, its immediate parent's ID and the
parent's restrictions. `store::Run::agent` rejects missing or human attribution.
The ACP endpoint receives only the negotiated access metadata.

[permission.rs](src/permission.rs) first checks capability flags. Drafting
requires file access. Within a tool policy, matching deny rules precede
confirmation rules, then allow rules, then the tool or global default.
Across inherited policies the most restrictive decision wins. Call
`decision` with the actual path or destination profile. The service still
checks resource scope, destination restrictions and execution budgets.

## Verification

Run from the repository root.

```sh
cargo test --locked -p protocol
cargo test --locked -p protocol delegation_never_expands_either_set_of_grants
```

The unit tests cover independent Thread identity and frontier encoding, wire spellings, actor decoding
and policy composition. For a client change, also build the binary with
`cargo build --workspace --locked` and run [tests/protocol.py](../../tests/protocol.py)
with Python 3.
