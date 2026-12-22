# Refactoring the native agent around Rig

**Implementation plan · P0 through P11 implemented · 20 December 2026**

Use one native execution path for interactive ACP sessions and automation tasks.
Let Teammates own conversation state, authorization and durable effects. Let
vendored Rig construct provider requests, decode streams and assemble responses.
A user should be able to cancel a turn, reopen a session and retry a submission
without accidentally repeating a tool effect.

The [agent guide](../../crates/agent/README.md)
describes current behavior. The [ACP ownership plan](acp-v2-provider.md) governs
the boundary between the workspace, automation and editor processes.

## Baseline and scope

| Source | Revision and evidence |
| --- | --- |
| Teammates | [cab2f2a](https://github.com/hyeondg/teammates/tree/cab2f2a5877e78b1db83b43c80c3c245ba7f871c/crates/agent/src) including the new model UUIDs and shared string crate |
| Zed | [ea378e1](https://github.com/zed-industries/zed/tree/ea378e1a69fad0984c8507b5dfa1f3e126348d6c/crates/agent/src) for session ownership, thread execution, tools and persistence |
| Rig | [Vendored source](../../vendor/rig/README.md) from [23ceeb4](https://github.com/0xPlaygrounds/rig/tree/23ceeb4d6368b5269715150a2ac63fdce639a097/crates/rig-core), version `0.48.0-rc.2` |

At this baseline, `cargo test --locked -p agent` stops during dependency
resolution. The agent package in `Cargo.lock` lacks its `shared_string` edge.
With that edge regenerated in an isolated checkout, 32 agent tests passed.
Clippy with warnings denied reported that `LanguageModel` was never constructed.
P0 restored the lockfile edge and bound native descriptors during registry loading.

Keep the existing `agents.json` native and stdio profiles, the workspace
server boundary and the ACP v2 contract. Replace superseded internal types
directly. No new `language_model` crate, `rig-agent` dependency, GPUI runtime,
general shell capability or implicit widening of workspace access is required.
External ACP agents continue to own their model calls.

## What to adopt from Zed

| Area | Zed implementation | Teammates baseline and decision |
| --- | --- | --- |
| Agent runtime | [NativeAgent and LanguageModels](https://github.com/zed-industries/zed/blob/ea378e1a69fad0984c8507b5dfa1f3e126348d6c/crates/agent/src/agent.rs#L417-L568) manage a session directory, project resources and model availability. | [NativeAgent](../../crates/agent/src/native_agent.rs) owns the directory and profile. Standalone and task submissions use the same scheduler with separate host commit operations. |
| Submission | [Session and NativeExecution](https://github.com/zed-industries/zed/blob/ea378e1a69fad0984c8507b5dfa1f3e126348d6c/crates/agent/src/agent.rs#L230-L280) track the active driver, cancellation and completion. | [Session](../../crates/agent/src/session.rs) owns the active execution. [NativeAgentConnection](../../crates/agent/src/native_agent_connection.rs) owns and polls the futures. |
| Turn driver | [Thread.run_turn_internal](https://github.com/zed-industries/zed/blob/ea378e1a69fad0984c8507b5dfa1f3e126348d6c/crates/agent/src/thread.rs#L3095-L3498) performs compaction, retries, streaming and tool rounds. | The [driver](../../crates/agent/src/model_execution_loop.rs) pins the model, evidence and maximum grants at admission. The owner rechecks revocations before effects. |
| Streaming | [ThreadEvent](https://github.com/zed-industries/zed/blob/ea378e1a69fad0984c8507b5dfa1f3e126348d6c/crates/agent/src/thread.rs#L915-L932) carries semantic progress. Some [tools can start on partial input](https://github.com/zed-industries/zed/blob/ea378e1a69fad0984c8507b5dfa1f3e126348d6c/crates/agent/src/thread.rs#L3938-L4051). | Expose provisional progress. Always wait for the terminal response, validation and applicable host acknowledgement before dispatch. |
| Tools | [Built-in tools](https://github.com/zed-industries/zed/blob/ea378e1a69fad0984c8507b5dfa1f3e126348d6c/crates/agent/src/tools.rs) and [ThreadEnvironment](https://github.com/zed-industries/zed/blob/ea378e1a69fad0984c8507b5dfa1f3e126348d6c/crates/agent/src/thread.rs#L793-L846) bind typed implementations to host capabilities. | Keep [AgentTool](../../crates/acp_tool/src/registry.rs), ordered schemas and owner receipts. Bind narrowly scoped readers, draft stores and coordination capabilities once per turn. |
| Storage | [DbThread](https://github.com/zed-industries/zed/blob/ea378e1a69fad0984c8507b5dfa1f3e126348d6c/crates/agent/src/db.rs#L57-L100) stores rich state. A [save worker](https://github.com/zed-industries/zed/blob/ea378e1a69fad0984c8507b5dfa1f3e126348d6c/crates/agent/src/agent.rs#L1970-L2060) coalesces snapshots. | [ThreadStore](../../crates/agent/src/thread_store.rs) persists accepted user text, keys, turn records and final answers transactionally. Each session retains its latest committed checkpoint. |
| Transport | [NativeAgentServer](https://github.com/zed-industries/zed/blob/ea378e1a69fad0984c8507b5dfa1f3e126348d6c/crates/agent/src/native_agent_server.rs) exposes a connection to a native agent. | Separate the inbound ACP server, outbound [external connection](../../crates/agent/src/external_agent.rs) and native scheduler. Keep [AcpThread](../../crates/acp_thread/src/acp_thread.rs) responsible for protocol aggregation. |

### Two entry points, one driver

Both native hosts use a typed queue and one connection-owned scheduler.
Each host commits through its own authority before the connection starts
`Thread::start_turn`. The [agent guide](../../crates/agent/README.md#admission-and-cancellation-invariants)
defines the current ordering and limits.

| Entry point | Acceptance and durable authority | Lifetime |
| --- | --- | --- |
| Standalone native ACP | Private SQLite transaction inserts user message and submission key before the receipt. Negotiated ACP callbacks govern delegated effects. | Multiple prompts per session, scoped by profile revision and working directory |
| Native automation | Automation owner acknowledges the prepared request and insertion. Its run log, generation and invocation receipts remain authoritative. | A fresh submission attached to a run, with no second session database |
| External stdio agent | External ACP peer supplies its session and insertion receipt. Teammates validates callbacks against the assigned task. | Child connection with explicit cancellation and shutdown |

## Runtime ownership

`NativeAgentConnection` owns the live future set. `Session` retains the
identity and cancellation handle for one accepted submission. `Thread` owns
committed history. A working conversation belongs to one `RunningTurn`.
The two conversations can share immutable message allocations.

```mermaid
classDiagram
    Registry *-- LanguageModels
    LanguageModels o-- LanguageModel
    NativeAgentConnection *-- NativeAgent
    NativeAgent *-- NativeProfile
    NativeProfile --> LanguageModel
    NativeAgent *-- "0..*" Session
    Session *-- ThreadModel
    Session *-- "0..1" NativeExecution
    Session *-- Thread
    NativeExecution *-- AbortHandle
    NativeAgentConnection o-- ModelExecutionLoop : polls
    Thread ..> RunningTurn : prepares
    Thread o-- Conversation : committed prefix
    ModelExecutionLoop *-- RunningTurn
    ModelExecutionLoop ..> TurnOutcome : returns
    RunningTurn *-- Conversation : working copy
    RunningTurn --> DynModel~Completion~
    RunningTurn *-- ThreadEnvironment
    ThreadEnvironment *-- ToolSet
```

### Invariants across the migration

1. An accepted key identifies exactly one submission in a session. A retry
   never inserts a second message. Only the matching active message may finish.
2. A turn pins its profile revision, resolved provider and model, snapshot,
   evidence scope, deadline and grant ceiling. Revocation can narrow access.
3. Model input cannot replace a model handle, supply trusted context, authorize
   a tool or choose another task's snapshot. Advertised names are descriptive.
4. A content block ending is insufficient to execute a tool. The provider must
   finish the reply. The host must accept the complete batch and acknowledge
   required records before any corresponding effect.
5. The automation owner alone issues task receipts. Standalone delegated
   callbacks obey their negotiated contracts. A progress event confers no authority.
6. Cancellation stops new work. It cannot undo a committed effect. Recovery
   consults the owner before deciding the status of an interrupted invocation.
7. Replay reconstructs committed state without network calls, new permission
   prompts, tool execution or generated receipts. Secrets and private provider
   payloads stay outside ordinary storage and editor events.

## P0 — Bind model identity to Rig

**Implemented.** The [agent guide](../../crates/agent/README.md#identity-and-catalog-facts)
documents the class diagram, wire keys and client projection.
[Registry](../../crates/agent/src/registry.rs) binds native settings to
[LanguageModels](../../crates/agent/src/language_models.rs) on deserialization.
The [identity constructors](../../crates/protocol/src/identity.rs) frame
provider and model inputs separately. A turn owns its authenticated Rig handle.
The descriptor shares the credential-free preset and catalog facts.

The [private session store](../../crates/agent/src/thread_store.rs) persists
one nullable UUID per session. [Resume](../../crates/agent/src/acp_server.rs)
preserves unset and unavailable selections. Only an explicit, authorized
choice can restore inference. The [offline cutover](../../crates/agent/README.md#saved-model-selection)
leaves historical rows unset. P9 upgrades this baseline in one transaction.

**Regression gates.** Protocol tests cover framing and registry parity.
Agent tests cover normalized endpoints, provider routes, exact model keys,
display independence, unknown models, revision stability and scope checks.
[ACP tests](../../tests/acp.py) exercise selection through restart, blocked
admission, missing credentials, replay and key rotation. Keep the locked
build and workspace Clippy checks enabled.

## P1 — Unify native admission and cancellation

**Implemented.** [NativeAgent](../../crates/agent/src/native_agent.rs)
owns the directory. [NativeAgentConnection](../../crates/agent/src/native_agent_connection.rs)
polls independent sessions and validates the session and message IDs on
completion. [Session](../../crates/agent/src/session.rs) installs one
`NativeExecution` only after a successful host commit. The ACP adapter
handles wire requests and responses. No detached task owns a model turn.

```mermaid
classDiagram
    NativeAgentConnection *-- NativeAgent
    NativeAgentConnection *-- FuturesUnordered
    NativeAgent "1" *-- "*" Session
    Session *-- "0..64" P : queued inputs
    Session *-- "0..1" NativeExecution
    Session ..> Admission : takes head
    Admission ..> CommittedPrompt : host commit
    ThreadStore ..> CommittedPrompt : standalone
    Admission ..> AgentEvent : task acknowledgement
    NativeAgentConnection ..> CommittedPrompt : starts
    NativeExecution *-- AbortHandle
```

**Regression gates.** Preserve the 64-waiter limit per pending key and
look up accepted receipts before checking queue capacity. The
[ACP tests](../../tests/acp.py) cover concurrent sessions, duplicate
submissions, saturation, withdrawal, cancellation and disconnect. Rust tests
exercise failed commits, late completions and cancellation during all four
[automation acknowledgement waits](../../crates/agent/src/runner.rs).
Keep the [external cancellation test](../../tests/protocol.py) in CI.

## P2 — Give Thread a committed conversation

**Implemented.** [Thread](../../crates/agent/src/thread.rs) lazily rebuilds
the committed [Rig Conversation](../../vendor/rig/crates/rig-core/src/conversation/mod.rs)
from permitted SQLite text records. The [queue head](../../crates/agent/src/session.rs)
snapshots the prefix before committing the next prompt. Task sessions start
empty. The [driver](../../crates/agent/src/model_execution_loop.rs) appends the
accepted prompt once, preserves complete assistant messages and collects
each ordered batch into one result message.

```mermaid
classDiagram
    Session *-- Thread
    Thread *-- "0..1" Conversation : committed
    Thread ..> RunningTurn : copies prefix
    ModelExecutionLoop *-- RunningTurn
    RunningTurn *-- Conversation : working
    RunningTurn ..> CompletionRequest : split last
    Conversation o-- Message
    CompletionResponse ..> Message : assistant
```

**Invariants.** The committed and working instances share immutable messages.
Rig entry IDs stay local. Durable receipts retain `protocol::MessageId`.
Keep execution history (`RunId`), native and external ACP conversations (`schema::SessionId`), workspace `ThreadId` and provider `LinkSession` separate.
Validate [pairing](../../vendor/rig/crates/rig-core/src/conversation/pairing.rs)
before each request, reject duplicate IDs within a batch and never synthesize
missing tool results. Only accepted text and the matching completed answer
advance the standalone transcript. Failed turns discard speculative history
without invalidating committed receipts.

**Regression gates.** [Request tests](../../crates/agent/src/model_execution_loop.rs)
inspect exact prefixes, provider metadata, repeated IDs across rounds and
ordered results over zero, one and multiple tool rounds.
[ACP tests](../../tests/acp.py) verify isolation after a failed continuation
both in memory and after restart. See the [request walkthrough](../../crates/agent/README.md#committed-and-working-conversations).

## P3 — Make the turn driver explicit

**Implemented.** [Thread](../../crates/agent/src/thread.rs) creates one
`RunningTurn` per accepted submission. It pins the model, generation settings,
working conversation, effective tools and event destination. The
[driver](../../crates/agent/src/model_execution_loop.rs) consumes this state.
`NativeExecution` retains cancellation authority. The submission UUID, logical
round, physical attempt and invocation budget have distinct roles. A retry
advances only the attempt counter.

```mermaid
classDiagram
    Thread ..> RunningTurn : prepares
    ModelExecutionLoop *-- RunningTurn
    RunningTurn *-- TurnBudget
    RunningTurn *-- ThreadEnvironment
    ThreadEnvironment *-- ToolSet
    RunningTurn --> DynModel~Completion~
    ModelExecutionLoop ..> Envelope : validates
    Envelope *-- Disposition
    ModelExecutionLoop ..> TurnOutcome : returns
    TurnOutcome *-- TurnUsage
    TurnUsage *-- UsageTotals
    TurnOutcome *-- Terminal
    Session ..> TurnOutcome : accepts once
    Session *-- NativeExecution : cancels
    class TurnBudget {
        reserve_attempt()
        reserve_batch()
    }
    class ModelExecutionLoop {
        round
        usage
        drive()
    }
```

Preflight charges no attempt. A local overflow can lead to a summary before
the first answer request. Upstream failures require an acknowledgement before
either retry or compaction.

```mermaid
stateDiagram-v2
    [*] --> Preparing
    Preparing --> Failed : Invalid request or repeated overflow
    Preparing --> Compacting : Local overflow
    AttemptFailed --> Compacting : Overflow before output
    Compacting --> Failed : Ineligible or insufficient budget
    Compacting --> Requesting : Tool-free summary
    Recording --> Preparing : Smaller checkpoint acknowledged
    Requesting --> Failed : Budget or audit refused
    Preparing --> Requesting : Admitted
    Requesting --> Streaming : Request acknowledged
    Streaming --> Validating : Provider finished
    Validating --> Recording : Valid envelope
    Recording --> ExecutingTools : Acknowledged tool envelope
    ExecutingTools --> Failed : Admission or receipt failure
    ExecutingTools --> ApplyingResults : Receipts received
    ApplyingResults --> Preparing : Continue
    Recording --> Completed : Final text accepted
    Validating --> Failed : Invalid envelope
    Recording --> Failed : Rejected finish or acknowledgement
    Requesting --> AttemptFailed : Opening error
    Streaming --> AttemptFailed : Stream error
    AttemptFailed --> Failed : Unsafe or refused
    AttemptFailed --> Backoff : Eligible and acknowledged
    Backoff --> Preparing : Same round
    Completed --> [*]
    Failed --> [*]
```

Every active state must also handle cancellation, exhausted budgets and host
failure. A transition consumes its request, stream or batch. Polling the driver
again must never reopen a consumed request. Record one terminal outcome for
the matching submission.

1. Build `CompletionRequest` with system instructions once, authorized
   evidence, ordered visible tools and configured options. Apply preflight
   checks before sending. Reserve attempt capacity and await the applicable
   `model.requested` acknowledgement.
2. Open `DynModel<Completion>::stream`. Consume `Item<StreamEvent>`, preserve
   `Part` identity and bound response bytes. Ignore unsupported payloads for
   dispatch. `StreamEvent::End` closes a part. Only
   [finish()](../../vendor/rig/crates/rig-core/src/streaming/mod.rs) validates
   provider termination. A partial response is diagnostic only.
3. Reject failed or aborted envelopes, unfinished calls, malformed argument
   objects and invalid provider IDs. Enforce event size before recording.
   Distinguish valid final text with `FinishReason::Stop` from a nonempty tool
   batch with `FinishReason::ToolCalls`. Length, filtering and unknown reasons
   must never release effects.
4. Split envelope validation, response audit and dispatch admission. Preserve
   the current audit visibility of well-formed terminal failures. Record the
   disposition explicitly. An acknowledgement alone cannot admit an invalid
   finish reason. Only a validated, acknowledged and authorized batch can run.
5. Return `TurnOutcome` with final text, usage, terminal disposition and
   permitted transcript changes. The session commits the result and then
   publishes completion. A failed commit must not produce a success event.

**Verification.** Driver tests cover missing terminators, interleaved parts,
unknown finishes, denied acknowledgements and cancellation while waiting on
audit and tool receipts. [ACP tests](../../tests/acp.py) cancel an open stream
and force SQLite to reject an answer. [Task tests](../../tests/protocol.py)
check that request and response audits share the accepted `message_id`,
`turn` and `attempt` and that one terminal outcome follows. The
[agent guide](../../crates/agent/README.md#model-execution-invariants)
specifies each transition and the three response dispositions.

## P4 — Separate progress from authority

**Implemented.** [Event delivery](../../crates/agent/src/thread_event.rs)
separates typed audit records from negotiated notifications. The
[agent class diagram](../../crates/agent/README.md#progress-and-authority)
shows both routes. [AgentEvent](../../crates/agent/src/agent.rs) remains
the automation owner's control and durable acknowledgement channel.

| Delivery class | Examples | Contract |
| --- | --- | --- |
| Presentation | Text byte counts, tool input status, usage | Bound queues and coalesce replaceable updates. Preserve ordering and terminal delivery. Never await a UI subscriber while holding an authority lock. |
| Control | Confirmation, cancellation, invocation | Explicit request and response. Fail closed if the owner disappears. |
| Durable | Acceptance, model request, response, invocation receipt | Dependents wait for the responsible host's commit. Losing an acknowledgement leaves the effect status unresolved. |

Each provisional part belongs to a session, accepted message and physical
attempt. Rig assembles the input for each tool. Presentation holds only
replaceable metadata and never concatenates arguments or complete blocks.
The [ACP contract](../protocol.md#native-acp-progress) defines opt-in delivery
and privacy. Terminal state and committed messages travel separately.
P7 emits a retry delay for the failed attempt. P8 announces the summary boundary.

**Verification.** The [driver tests](../../crates/agent/src/model_execution_loop.rs)
interleave text and two tool inputs with a full or disconnected subscriber.
They cancel before response acknowledgement and verify that no invocation
escapes. [ACP tests](../../tests/acp.py) check capability negotiation, scope,
usage ordering, cancellation after a live fragment and committed-only replay.

## P5 — Separate tool definitions from batch execution

**Implemented.** The [catalogue](../../crates/acp_tool/src/acp_tool.rs) and
[registry](../../crates/acp_tool/src/registry.rs) separate built-in names and order from actor-specific Rig schemas. Each
submission binds its capabilities once. `ToolRegistry::freeze` consumes the
builder. The resulting `ToolSet` exposes only enabled definitions in catalogue
order. It retains withheld names for denial. P6 binds the frozen set to its host environment.

```mermaid
classDiagram
    direction TB
    ToolRegistry ..> ToolSchema : projects
    RigSchema ..|> ToolSchema
    ToolRegistry ..> ToolSet : freezes
    ThreadEnvironment *-- ToolSet
    ToolSet *-- AnyAgentTool
    ToolSet ..> BatchBudget : reserves
    TurnBudget ..|> BatchBudget
    NativeCalls ..> ToolSet : native
    CommandTools ..> ToolSet : ACP
    ToolSet ..> ToolBatch : admits
    ToolBatch ..> ToolReply : awaits
    NativeCalls ..> Message : restores metadata
```

The [batch executor](../../crates/acp_tool/src/tool_batch.rs) consumes an
admitted batch once. It resolves receipts by call ID and restores input order
for both hosts. The [Rig adapter](../../crates/agent/src/native_tools.rs)
preserves provider metadata. All task submissions precede receipt polling.
Delegated callbacks run sequentially. A rejected admission leaves capacity
unchanged. A missing receipt cannot produce a partial continuation. See the
[batch invariants](../../crates/agent/README.md#batch-invariants) for validation,
denial, fingerprinting and cancellation rules.

**Verification.** Rust tests cover reversed registration, sibling dependency
with a one-slot channel, reverse receipt delivery, malformed provider JSON,
missing receipts, duplicate IDs and whole-batch budget rejection.
[Automation tests](../../tests/protocol.py) compare the owner's durable log
with the next model request for an allowed read, a withheld draft and an
invalid read. [ACP tests](../../tests/acp.py) enforce the prior-read rule.

## P6 — Bind capabilities through ThreadEnvironment

**Implemented.** [ThreadEnvironment](../../crates/agent/src/thread_environment.rs)
binds a frozen tool set, audit sink and optional progress destination per
submission. Task admission runs before prompt construction for native and
external ACP profiles. Each tool receives only its specific capability.
The [agent guide](../../crates/agent/README.md#authorization-invariants)
describes the host checks and receipt lifetime.

```mermaid
classDiagram
    ThreadEnvironment *-- ToolSet
    ThreadEnvironment --> AuditSink
    TaskWorkspace ..> ThreadEnvironment : binds
    DelegatedWorkspace ..> ThreadEnvironment : binds
    ReadFileTool --> DocumentReader
    ProposePatchTool --> DraftStore
    MemoryForFileTool --> ContextReader
    MessageTool --> AgentCoordinator : peers
    SpawnAgentTool --> AgentCoordinator : subagents
    DocumentReader <|.. TaskWorkspace
    DraftStore <|.. TaskWorkspace
    ContextReader <|.. TaskWorkspace
    AgentCoordinator <|.. TaskCoordinator
    TaskCoordinator --> TaskWorkspace
    DocumentReader <|.. DelegatedWorkspace
    DraftStore <|.. DelegatedWorkspace
```

| Capability | Task host | Standalone delegated host |
| --- | --- | --- |
| Read | [TaskWorkspace](../../crates/agent/src/task.rs) requests the retained snapshot through the owner. | [DelegatedWorkspace](../../crates/agent/src/delegated_workspace.rs) requires a negotiated document callback and allowed checkout. |
| Draft | Validate the read receipt and pinned source before proposing a patch. | Require read access, a matching receipt and negotiated candidate staging. |
| Context | Allow scoped file memory and authorized evidence only. | Missing or malformed checkout permits a text-only conversation. |
| Coordination | `message` consults an allowed peer. `spawn_agent` delegates a bounded child task through the owner. | Do not infer coordination rights from a model or editor capability. |

Authorization is the intersection of profile grants, actor restrictions,
snapshot scope, negotiated capabilities and current owner decisions. External
ACP child sessions retain their original parent and cannot issue callbacks. A child cannot
expand its parent's grants. A proposal remains a draft until separately
approved by the responsible human.

**Verification.** Rust tests reject assignment mismatches, out-of-scope
reads and memory queries, swapped coordination targets, forged parents and
off-path callbacks. [ACP tests](../../tests/acp.py) inject revocation while
approval is pending, substitute checkout identities and file bodies, and try
to reuse a prior submission's receipt. [Protocol tests](../../tests/protocol.py)
cover restricted command sessions and stale draft bases.

## P7 — Classify failures and account for retries

**Implemented.** [ExecutionError](../../crates/agent/src/execution.rs) retains
[Rig's provider error and failure class](../../vendor/rig/crates/rig-core/src/error.rs).
Local validation, authorization, missing credentials, receipt and audit failures,
deadlines and budget exhaustion have separate codes. The public error and debug
representations contain only a code. Rejection bodies are discarded, so an
ambiguous HTTP 400 cannot establish context overflow.

```mermaid
classDiagram
    ModelExecutionLoop *-- RunningTurn
    RunningTurn *-- TurnBudget
    RunningTurn *-- ExecutionPolicy
    ExecutionPolicy --> PermitPool : shares
    ExecutionPolicy --> RetryPolicy : computes delay
    ExecutionPolicy ..> DynModel : layers per attempt
    ModelExecutionLoop ..> ExecutionError : classifies
    ExecutionError *-- ProviderError
    ExecutionError --> FailureClass
    ModelExecutionLoop ..> ModelAudit : awaits acknowledgement
```

| Failure evidence | Action before any stream item |
| --- | --- |
| Rate limit or overload with HTTP 429, 503 or 529 | Honor Rig's provider delay, defaulting to one second. |
| Transport failure while connecting | Apply the same bounded retry policy. |
| Timeout, lost response or ambiguous transport error | Stop. The provider may already have processed the prompt. |
| Context overflow | Check P8 eligibility only for an answer before its first stream item. |
| Authentication, unavailable model, refusal or final error | Stop with the selected model and credentials unchanged. |
| Cancellation | Drop pending admission, stream, audit, receipt or timer immediately. |

Only the [loop](../../crates/agent/src/model_execution_loop.rs) can retry.
One retry per round requires remaining attempt capacity and time. It repeats
preflight and reserves a fresh attempt. Every stream item closes that path,
including unknown metadata. A completed batch advances the round. A lost
tool receipt ends the submission. See the [execution invariants](../../crates/agent/README.md#model-execution-invariants)
for the shared permit pool and absolute deadline.

**Verification.** Paused-clock tests count physical requests before audit
acknowledgements, check permit release and cancel at permit and timer waits.
They exercise a retry after an acknowledged tool batch and a deadline spanning
rounds. The [HTTP fixture](../../tests/protocol.py) compares both POST bodies
and the durable event sequence after a 429, checking diagnostics for leakage.

## P8 — Account for context and compact safely

**Implemented.** The [driver](../../crates/agent/src/model_execution_loop.rs)
records each finished response once, including a summary or rejected envelope.
`TurnUsage.latest` holds the latest Rig report. [UsageTotals](../../vendor/rig/crates/rig-core/src/completion/request.rs)
tracks submission-wide counters, completeness, known spend and unpriced calls.
Cache reads and writes are already included in input. A failed stream supplies
no completed report. Neither accumulated spend nor the sum of previous calls
determines the size of the next request.

```mermaid
classDiagram
    ModelExecutionLoop *-- TurnUsage
    TurnUsage *-- "0..1" Usage : latest
    TurnUsage *-- UsageTotals : cumulative
    ModelExecutionLoop *-- RunningTurn
    RunningTurn *-- Conversation : original
    RunningTurn *-- "0..1" CompactionCheckpoint
    CompactionCheckpoint *-- Scope
    RunningTurn ..> CompletionRequest : projects
    RunningTurn --> DynModel : checks cold fit
    RunningTurn *-- TurnBudget
    class Scope {
        revision
        model
    }
    class CompactionCheckpoint {
        source_end
        summary
        project()
    }
```

[Compaction](../../crates/agent/src/compaction.rs) has four invariants.

1. Check the output reservation, Rig options and cold fit before dispatch.
   Check units explicitly. Unknown catalog limits remain unknown. A remote
   overflow can still follow admission.
2. Only canonical, complete older exchanges from the same session qualify.
   Preserve the newest complete exchange, active prompt, evidence and all live
   tool rounds. Validate both sides with Rig pairing and require a safe start.
3. Allow one tool-free summary attempt per submission and leave capacity for
   an answer. Pin the same provider, route, model and profile revision. A
   checkpoint is private to the session, model and profile revision. It grants no capabilities.
4. Require a strictly smaller serialized prefix, including its untrusted
   wrapper. Rebuild from the original suffix and repeat admission. Stop on
   repeated overflow, expiry, a failed audit, invalid summary or missing cut.
   P9 saves a new checkpoint only when the answer commits.

See the [agent guide](../../crates/agent/README.md#context-accounting-and-compaction)
for sizing and scope. [ACP tests](../../tests/acp.py) cover proactive
compaction, output rejection, HTTP 413 on an uncatalogued model and unchanged
replay. Rust tests cover unknown and cached usage, projected tool pairs, budget
exhaustion, scope mismatch, larger summaries and repeated overflow.

## P9 — Persist turns and recover without replaying effects

**Implemented.** [ThreadStore](../../crates/agent/src/thread_store.rs) owns
standalone acceptance, terminal commits and replay policy. Its
[SQLite layer](../../crates/agent/src/db.rs) scopes reads and writes to one
profile. Resume also checks the working directory. The automation owner
keeps its independent database and generation rules.

```mermaid
classDiagram
    Session *-- Thread
    Thread ..> ThreadStore : commits
    ThreadStore *-- ScopedDb
    Journal --> ScopedDb : records progress
    ScopedDb --> Database : shares connection
    Database ..> StoredThread
    StoredThread "1" *-- "*" StoredMessage
    StoredMessage "1" --> "0..1" StoredTurn : accepted user
    StoredTurn --> "0..1" StoredMessage : answer
    StoredTurn *-- "*" DelegatedEffect
    StoredThread *-- "0..1" CompactionCheckpoint
    CompactionCheckpoint --> StoredTurn : produced by
```

| Private record | Durable invariant |
| --- | --- |
| `rig_sessions` | Session UUID, profile scope, revision, cwd, selected model, committed sequence and at most one active message. Session pagination retains the original row order. |
| `rig_messages` | UUID, role, ordered position and text. A non-null submission key is unique within its session and identifies the original user row. |
| `rig_turns` | One row per accepted prompt. Only completed turns reference an answer. Historical outcomes without reliable evidence remain unknown. |
| `rig_checkpoints` | Latest committed untrusted summary, producing turn, exclusive prefix boundary, model and revision. Replay reads original messages. |
| `rig_effects` | Local operation UUID, accepted message, delegated operation kind and optional validated owner receipt or candidate UUID. No tool arguments or results. |

### Transaction and recovery rules

| Interruption | Recovery on restart |
| --- | --- |
| Before acceptance commits | No receipt exists. A resubmission can be accepted once. |
| After acceptance, before delivery | Return the original receipt. Mark an abandoned execution interrupted without starting inference. |
| After model response audit, before dispatch | A response record cannot substitute for a tool receipt. Resume only through an explicit new authorization path. |
| After tool effect, before acknowledgement | Query the owner by invocation identity and generation. Return a matching existing receipt or report unresolved status. Never dispatch from replay. |
| After answer commits, before final notification | Restore the committed answer and terminal state exactly once. |

The endpoint records reported usage at response audit. The final transaction
checks the active message and atomically publishes the answer, disposition,
usage and any new checkpoint. A failed transaction cannot publish an
assistant update. Cancellation and failure keep the original receipt.
With the private file exclusively locked, startup marks abandoned turns
interrupted and clears their active pointers. A second open is idempotent.

[Automation reconciliation](../../crates/store/src/task.rs) resolves each
audited invocation against the old run generation, call ID and fingerprint.
The interruption record contains existing receipt IDs or an unresolved
status. The owner advances the generation in that transaction. Standalone
delegated callbacks have no negotiated receipt query. A missing acknowledgement
there yields `unresolved_effect` without invoking the callback again.

[Migration 023](../../migrations/023_rig_turns.sql) upgrades only the private
database. Follow the [backup and restoration procedure](../../crates/agent/README.md#private-database-upgrade).
[Schema tests](../../crates/teammates/tests/schema.rs) check the attached private
tables and their isolation. The [generated snapshot](../../migrations/master.sql)
is for empty databases only.

**Verification.** Database tests inject failures before acceptance and during
terminal commit, reject stale completions, reopen twice, restore a verified
copy and verify byte preservation after a failed upgrade. [ACP tests](../../tests/acp.py)
kill the endpoint at permission and callback boundaries, check restored
terminal states and verify checkpoint reuse without replaying inference.
[Owner tests](../../crates/store/src/store.rs) cover missing, matching and
conflicting receipt identities across two restarts.

## P10 — Reduce ACP to protocol adapters

**Implemented.** The [runner](../../crates/agent/src/runner.rs) authorizes
one task and selects one backend. Native automation obtains a typed
`TurnOutcome` after the connection checks both session and message identity.
Only the external client assembles an answer from ACP updates. Both paths
produce the same public answer and two-message history.

```mermaid
classDiagram
    Standalone ..> NativeAgentConnection : inbound ACP
    NativeAgentConnection *-- NativeAgent
    NativeAgentConnection ..> TurnOutcome : checks identity
    runner ..> NativeAgentConnection : submits plan
    runner ..> ExternalAgent : sends prompt
    ExternalAgent *-- AcpThread : root updates
    runner ..> AgentOutput : projects answer
    Service ..> AgentOutput : consumes result
    Service --> Store : commits terminal events
```

- **Insertion.** The standalone [ACP admission adapter](../../crates/agent/src/session/acp.rs)
  owns retries and waiters. The server replies after insertion and installation.
  Native tasks await durable preparation and acceptance before starting the
  driver. The shared audit envelope preserves the authorized prompt and run
  key. Native execution emits no synthetic ACP state or text updates.
- **Peer completion.** An insertion receipt and an idle transition after
  activity are independently required. A ready snapshot cannot complete the
  prompt. Only root messages contribute text. A child cannot exercise root
  permissions. Cancelling an open peer sends a bounded `session/cancel`.
- **Finality.** The [job store](../../crates/store/src/store.rs) checks the
  running generation and commits one [outcome](../../crates/store/src/task.rs)
  with the terminal run event. Cancellation, timeout and restart require no
  surviving worker. A failed transaction rolls back both events. Late
  completions cannot replace a committed decision.

### Module ownership

All paths are relative to [crates/agent/src](../../crates/agent/src).
The public entry points are `agent::runner::run` and `agent::acp_server::serve`.

| Current module | Responsibility |
| --- | --- |
| `agent.rs`, `runner.rs` | Public contracts and exports in the crate root. Task orchestration and output projection in the runner. |
| `native_agent.rs` | Agent directory, admission and shared resources. P1 moved connection polling to `native_agent_connection.rs`. |
| `acp_server.rs`, `external_agent.rs` | Inbound server and outbound process, including cancellation and durable acknowledgements. |
| [acp_thread](../../crates/acp_thread/README.md) | ACP v2 submission and root conversation state, including subagent relationships. |
| [acp_tool](../../crates/acp_tool/README.md) | Typed tools, capability contracts, schema projection interface, frozen registry, batch execution, ACP v2 display state, callbacks and permissions. |
| `registry.rs`, `model_config.rs` | Keep profile parsing and serialized settings. P0 moved descriptors and lookup into `language_models.rs`. |
| `session.rs`, `thread.rs` | P1 placed the queue and execution identity in Session. P2 placed the committed conversation in Thread. |
| `model_execution_loop.rs`, `thread_event.rs` | The driver submits typed audits and projects bounded progress separately. |
| `prompt.rs`, `transport.rs` | Keep evidence rendering and restricted HTTP policy. Isolate compaction and error decisions in `compaction.rs` and `execution.rs`. |
| `native_tools.rs`, `turn_budget.rs`, `task.rs`, `delegated_workspace.rs` | Adapt Rig schemas and continuations, enforce submission budgets and supply concrete capability implementations. |
| `thread_store.rs` | Domain transactions and scope checks with SQL in `db.rs`. |
| `main.rs` | Standalone executable wiring only. |

**Exit test.** Exercise native automation, native ACP, and an external ACP
peer. Check exact acceptance semantics, callback permissions, cancellation,
answer projection and absence of duplicate owner events.

## P11 — Verification and release

**Implemented.** The release checks exercise the same native driver through
scripted models, loopback HTTP and real ACP processes. The public registry
loads validated profiles. The unused `test-support` feature and
`Registry::fixture` have been removed. There are no legacy runner aliases.

```mermaid
classDiagram
    ModelExecutionLoop *-- RunningTurn
    RunningTurn --> DynModel~Completion~
    DynModel~Completion~ ..> MockScript : deterministic tests
    DynModel~Completion~ ..> Transport : loopback tests
    RunningTurn *-- ThreadEnvironment
    ThreadEnvironment ..> AgentEvent : automation
    Service ..> AgentEvent : acknowledges
    Service --> Store : generation and receipts
    Standalone --> ThreadStore : transcript and effects
    ThreadStore --> Database : private transactions
```

| Boundary | Release evidence |
| --- | --- |
| Dependencies | [Cargo graph tests](../../crates/teammates/tests/dependencies.rs) check the workspace binary separately and require the vendored `agent → rig-core → rig-http` edges. They reject the GPUI runtime, model wrappers and extra Rig crates. The independent `gpui_sum_tree` and `gpui_util` libraries remain permitted. |
| Execution | [Scripted turns](../../crates/agent/src/model_execution_loop.rs) drive preparation, compaction, streaming, validation, audit, tool execution, result application and bounded retries. Missing terminal data, lost acknowledgements and cancellation cannot authorize a subsequent effect. |
| Provider protocols | [OpenAI Responses](../../crates/agent/src/language_models/responses.rs) checks authenticated streaming and function output correlation. [Process fixtures](../../tests/protocol.py) cover Chat Completions, Anthropic Messages, Gemini signatures, anonymous Ollama, options and redirect denial. No live provider key is needed. |
| Authority | [Job tests](../../tests/protocol.py) inspect owner records for reversed replies, denied confirmation, invalid targets and stale grants. A child has zero delegation budget even if its profile lists its parent. Attempts to reenter or fork the waiting parent produce denials and no grandchildren. [Store tests](../../crates/store/src/store.rs) check atomicity and generation fencing. |
| Recovery | [Private database tests](../../crates/agent/src/db.rs) exercise migration, rollback and crash boundaries. [ACP tests](../../tests/acp.py) upgrade real transcript envelopes and reopen twice with the provider stopped and the key absent. The historical receipt survives and its outcome stays unknown. |
| Clients | [The executable example](../acp-provider.md#standalone-native-session) checks optional progress and terminal idle. Missing or unknown capability values leave normal ACP delivery intact. [CI](../../.github/workflows/ci.yml) also runs shared-owner, headless Neovim, VS Code, cross-editor and macOS tests. |

### Release procedure

1. From a checkout with Unix sockets and loopback networking, run `just fmt`
   and inspect the patch. Run [`just verify-agent`](../../justfile) to check
   formatting, Clippy, schema parity, isolated and workspace Rust tests,
   a locked build, protocol, workspace and ACP suites, and whitespace.
2. Check the [schema snapshot](../../migrations/master.sql) against the
   migrated databases. P11 changes no schema. Regenerate with `just schema`
   only for a schema change. Never execute the snapshot against existing data.
3. Review the [retention policy](../../crates/agent/README.md#retention-and-replay)
   and verify a stopped backup before upgrading. Keep private transcripts
   separate from the workspace and job stores.
4. Compare the published `refs/heads/main` with the tested commit, check
   `git status --porcelain` is empty and require both `test` and
   `vscode-macos` on that SHA. A filtered local run cannot satisfy this gate.

### Rollback

P0–P4 establish admission and execution. P5–P6 govern effects before P7
can retry. P8 depends on pairing and budgets. P9 persists turns and
checkpoints, and P10 adapts those results to each host. Revert a regressing
phase and its dependents in reverse order. Stop writers before restoring
a verified pre-upgrade backup at a separate path. Preserve the upgraded
copy and reconcile owner receipts before dispatch. Never reset a user's
database or replay an uncertain effect to recover a run.
