# agent

For [automation jobs](../automation/README.md), `native` runs Teammates’
native agent in process. The `stdio` backend starts an external ACP v2 agent
and communicates over its stdin and stdout.

The standalone `teammates-rig` program also speaks ACP v2 over standard I/O.
It accepts only `native` profiles because it serves Teammates’ own Rig agent.

## Native execution

See the [native agent refactoring plan](../../docs/design/agent-refactoring.md) for
session ownership, execution invariants and release checks.

A prompt starts one user turn. A turn may require several model calls.
For example, a read and a peer question in the first response cost two tool
calls. The next request includes both results and costs a second model call.

The architecture follows Zed's [session directory](https://github.com/zed-industries/zed/blob/ea378e1a69fad0984c8507b5dfa1f3e126348d6c/crates/agent/src/agent.rs#L543)
and [thread driver](https://github.com/zed-industries/zed/blob/ea378e1a69fad0984c8507b5dfa1f3e126348d6c/crates/agent/src/thread.rs#L3095).
Teammates uses Tokio to poll live turns on the native connection.

```mermaid
classDiagram
    NativeAgentConnection *-- NativeAgent
    NativeAgentConnection *-- FuturesUnordered : polls
    NativeAgentConnection --> Thread : start_turn
    NativeAgent *-- NativeProfile
    NativeAgent "1" *-- "*" Session
    Session *-- Thread
    Session "1" *-- "0..64" P : queued inputs
    Session "1" *-- "0..1" NativeExecution
    NativeExecution *-- AbortHandle
    Thread ..> ModelExecutionLoop : drives
    ModelExecutionLoop *-- RunningTurn
    RunningTurn *-- ThreadEnvironment
    ThreadEnvironment *-- ToolSet
    RunningTurn --> DynModel~Completion~
    NativeProfile --> LanguageModel
    Session *-- ThreadModel
    ThreadModel --> LanguageModel : ready
    LanguageModel ..> DynModel~Completion~ : per turn
    class Thread {
        committed
        turn_usage
        working_copy()
        append()
        start_turn()
    }
    class ModelExecutionLoop {
        round
        usage
        drive()
    }
    class RunningTurn {
        conversation
        build_completion_request()
        instructions
        preamble_suffix
        checkpoint
        max_tokens
        temperature
        message_id
    }
```

[NativeAgentConnection](src/native_agent_connection.rs) owns and polls the
turn futures. The [native agent](src/native_agent.rs) owns the profile and
session directory. [Session](src/session.rs) owns its FIFO, selected model
and cancellation handle. [Thread](src/thread.rs) retains the committed text
projection. One live turn owns its Rig handle, working history, tools and
budget across follow-up calls.

### Admission and cancellation invariants

Both hosts enqueue typed input, take an idle session's queue head, commit
it, install one execution and run the same driver. The connection never
holds a mutable session borrow while waiting for the owner or provider.

| Boundary | Standalone native ACP | Native automation |
| --- | --- | --- |
| Input | [ACP transport](src/acp_server.rs) accepts user text and optional delegated source metadata. | [Runner](src/runner.rs) prepares an authorized [PromptPlan](src/prompt.rs) and waits for `acp.request_prepared`. |
| Commit | Read the committed prefix first. [ThreadStore](src/thread_store.rs) inserts the user message and optional submission key together. | A fresh session has an empty prefix. [Admission](src/session.rs) waits for the owner's durable `acp.prompt_accepted` acknowledgement. |
| Start | Install the message ID and abort handle before replying to all waiters. Publish the user message and running state. | Install the same execution state before polling the task. The owner's log is the sole receipt store. |
| Finish | Append only the matching successful answer. Publish idle, then advance the queue. | Check the same session and message identity before returning the typed outcome. The owner fences writes by run generation. |

1. Look up an accepted key before checking model availability or queue
   capacity. A retry returns its original message ID. A pending retry joins
   the existing position. Each session permits 64 queued submissions in
   addition to one active execution. Each pending key permits 64 waiters,
   including the first caller.
2. Only the queue head receives a message ID. A failed commit cannot install
   an execution. The historical prefix excludes the new message so the
   driver sees it once. Resume and listing need no provider credentials.
3. A request withdrawal removes only that waiter. Removing the final waiter
   frees its FIFO position. Session cancellation drains unaccepted work and
   drops `NativeExecution`, which aborts the active future. Committed messages
   and keys survive cancellation and disconnect.
4. Completion must match the attached session ID and its active message ID.
   A stale completion cannot append text, emit idle or advance the queue.
   Independent sessions progress through the same connection's future set.
5. Disconnect drops the future set and pending responders. Automation
   cancellation covers preparation, insertion and model acknowledgements. Already committed effects remain authoritative.

External ACP agents run their own model loop. On cancellation of an open
external session, the [command client](src/external_agent.rs) sends `session/cancel`
and waits up to 250 ms for the write and response within the
[automation owner's](../automation/src/main.rs) one-second shutdown grace.

### Committed and working conversations

[Thread](src/thread.rs) lazily projects an authorized session's accepted
user text and completed assistant text from SQLite into a
[Rig Conversation](../../vendor/rig/crates/rig-core/src/conversation/mod.rs).
A failed insert leaves the projection unchanged. The projection discards
Rig's pending change log because SQLite already owns the committed records.

```mermaid
classDiagram
    Session *-- Thread
    Thread --> ThreadStore : reads and commits
    Thread *-- "0..1" Conversation : committed
    Thread ..> CommittedPrompt : snapshots prefix
    CommittedPrompt --> RunningTurn : transfers working copy
    ModelExecutionLoop *-- RunningTurn
    RunningTurn *-- Conversation : working
    Conversation o-- "0..*" Message : shared immutable data
    RunningTurn ..> CompletionRequest : validates and builds
    CompletionResponse ..> Message : complete assistant turn
```

The two associations to `Conversation` represent distinct instances. At the
queue head, `working_copy()` takes the prefix **before** inserting the new
user message. `Conversation::from_messages` shares immutable message
allocations with the committed projection. The driver appends the accepted
prompt once to this working copy. Automation starts from an empty conversation
and renders its authorized task evidence into that turn only.

| Identity | Scope |
| --- | --- |
| `protocol::RunId` | Execution attempt and owner audit history |
| `schema::SessionId` | Native or external conversation at the serving ACP endpoint |
| `protocol::MessageId` | Durable message, insertion receipt and active execution fence |
| Rig conversation entry ID | Local position in a projection. Rebuilding may assign new IDs. |
| `protocol::ThreadId` | Collaborative workspace branch |
| Rig `LinkSession` | Provider transport state. Never used for ACP routing. |

For a prompt that needs two tool rounds, let `H` be the prior committed
prefix. The driver constructs the following Rig requests before provider
encoding. Instructions appear once at the front of each request.

| Request | Prefix after instructions | Final message |
| --- | --- | --- |
| 1 | H | Accepted prompt |
| 2 | H, prompt, complete assistant turn 1 | Ordered results for batch 1 |
| 3 | H, prompt, assistant 1, results 1, complete assistant turn 2 | Ordered results for batch 2 |

The driver retains each complete `response.message()` with its origin,
ordered content, native items and stop reason. Tool results come from their
original calls in emission order, even when receipts arrive out of order.
Duplicate provider IDs within a batch fail before dispatch. A later batch
may reuse an ID. Rig can rename the later call and its matching result when
encoding history. Owner receipts continue to use the original invocation.

Before each request, [pairing::validate](../../vendor/rig/crates/rig-core/src/conversation/pairing.rs)
checks the working messages. Missing or orphaned results fail before the
request audit and provider call. The driver never repairs the history by
inventing a result. It splits the validated sequence into the prefix and last
message without mutating either.

Only the matching successful answer text enters the standalone transcript.
Failure or cancellation discards the working conversation. The accepted
user message, insertion receipt and any effects already committed by the
owner survive. A retry with the same submission key returns the receipt.
Neither a later prompt nor a restart inherits speculative provider state.

### Model execution invariants

The [execution loop](src/model_execution_loop.rs) appends the accepted prompt
once. Each transition consumes its payload. A submission keeps its `message_id`
throughout. All model events carry a one-based logical round (`turn`) and a
one-based physical reservation (`attempt`) across the submission. The round
advances only after a complete batch of results. Each invocation consumes one
tool slot, even when several calls share a round.

| State | Invariant |
| --- | --- |
| Preparing | Validate call pairing and split the final user message from history. Include instructions once, enabled tools in order and pinned options. Require Rig's model check and a fitting cold projection before charging an attempt. |
| Compacting | Select a permitted older prefix. Check the summary request with no tools, leaving at least one attempt for the answer. |
| Requesting | Reserve one attempt before recording `model.requested`. Await the applicable acknowledgement before opening the stream. A refusal ends the turn. |
| Streaming | Bound interleaved fragments by Rig `Part`, charging completed content only for excess bytes. Unknown payloads count toward the limit and cannot dispatch. `End` closes one part. Require stream exhaustion, successful `finish()` and no open parts. Accumulate usage once per finished response. |
| AttemptFailed | Drop the stream and its permit. Await `model.failed` before any retry. A rejected audit ends execution. |
| Backoff | Wait without a permit. Repeat preflight in the same round with unchanged conversation, model and grants. |
| Validating | Reject failed, aborted or unfinished responses, invalid provider IDs and non-object arguments before response audit. |
| Recording | The host checks the serialized size before delivery. Await `model.responded`. Its `disposition` is `final_text` for nonblank Stop without calls, `tool_calls` for ToolCalls with calls, or `rejected` otherwise. Length, filtering and unknown finishes remain auditable and release no effects. |
| ExecutingTools | Check every name and reserve the entire batch before dispatch. The tool owner still enforces permissions and supplies receipts. |
| ApplyingResults | Pair every reply with its original Rig call in emission order. Append one results message and advance the round. |

The [budget](src/turn_budget.rs) belongs to the submission. Attempts and tool
slots are never refunded. Cancellation
drops the active stream or receipt waiters. The session accepts a matching
`TurnOutcome` once and retains its usage. Only completed text can extend the
committed transcript. A failed standalone answer transaction reports
`answer_commit_failed` without publishing an assistant message or success.
Automation retains its own generation fence and terminal commit.

The [execution policy](src/execution.rs) allows **one retry per logical round**
only before the first stream item, including metadata. It requires a connection
failure before sending or a rate-limit or overload rejection (429, 503, 529).
Use the provider delay when available, otherwise one second. Stop if the
next attempt would start at or beyond the deadline or exceed the budget.
A timeout, broken stream, invalid envelope, failed audit or missing receipt
never causes replay. Only a fully paired tool batch resets the retry count.
Rig and the HTTP client perform no automatic retries, redirects, hedging or
fallback. Context overflow follows the separate compaction rules below.

The process shares eight Rig permits. Each attempt uses the remaining time
until one absolute deadline, including permit waits, backoff and tool rounds.
Standalone turns have 180 seconds. Automation inherits the worker's 180-second
deadline. Its one-second cancellation grace cannot start another request.
Rig limits idle streams to 60 seconds with no resend. Both the HTTP response
and decoded event accumulator enforce `protocol::MAX_BUFFER_BYTES`.

```mermaid
classDiagram
    ModelExecutionLoop *-- RunningTurn
    RunningTurn *-- ExecutionPolicy
    RunningTurn *-- TurnBudget
    ExecutionPolicy --> PermitPool : shares
    ExecutionPolicy --> RetryPolicy : consults
    ModelExecutionLoop ..> ModelAudit : awaits
    ModelExecutionLoop ..> ExecutionError
    ExecutionError --> FailureClass
```

### Context accounting and compaction

```mermaid
classDiagram
    ModelExecutionLoop *-- TurnUsage
    TurnUsage *-- "0..1" Usage : latest report
    TurnUsage *-- UsageTotals : all finished attempts
    ModelExecutionLoop *-- RunningTurn
    RunningTurn *-- Conversation : unchanged source prefix
    RunningTurn *-- "0..1" CompactionCheckpoint
    CompactionCheckpoint *-- Scope : revision and model
    RunningTurn ..> CompletionRequest : rebuilds
    RunningTurn *-- TurnBudget
```

**Accounting.** Each finished stream contributes exactly once, even if the
envelope is subsequently rejected. Rig's `Usage::context_tokens()` describes
the latest call using the reported total or input plus known output. Missing
counters remain unknown. Cache reads and writes are subsets of input.
`UsageTotals` keeps partial sums, completeness and unpriced call counts.
Known cost is a lower bound when pricing is incomplete.

**Admission.** Check the configured output cap against known model limits
and reserve it from the context window. Apply the tighter of that remainder
and the input limit. With no explicit cap the provider retains its default.
The [policy](src/compaction.rs) checks Rig options and `Projection::Cold`.
A reported excess in bytes or tokens can trigger compaction. Unknown excess
units fail closed. For known input limits, estimate one token per four
serialized UTF-8 bytes, rounded up, including instructions and schemas.
This heuristic can overestimate or underestimate tokenization. It never
enters usage or billing. An uncatalogued model has no invented window.
An explicit upstream overflow before the first item can trigger compaction
even after local admission. A generic HTTP 400 is insufficient.

**Disclosure.** Only a contiguous prefix of complete, canonical user and
assistant text exchanges qualifies. Keep the newest complete exchange and
everything from the current submission, including live tool results. An
unanswered prompt or native provider block ends the eligible prefix.
Validate the source and suffix and require `pairing::safe_start` to leave
the boundary unchanged. A fresh automation task has no prior exchanges.
The summary uses the pinned model and profile instructions, with no tools,
active evidence or new grants. It cannot dispatch calls or request a fallback.

**Progress and termination.** One summary per submission consumes one
physical attempt in the same logical round. Require room for the summary
and an answer. Cap summary output at 512 tokens or a smaller configured
or catalog limit. If the source does not fit, halve the number of complete
exchanges until it fits or none remain. Summary attempts cannot retry or
compact recursively. They share the original deadline and audit barriers.

A checkpoint replaces `[0, source_end)` only in the request projection.
Its scope combines the profile revision and model ID, which includes
provider and wire identity. The wrapped summary must be strictly smaller
in serialized bytes than its source. Send it as untrusted user content.
Repeat pairing and cold admission with the unchanged suffix, instructions
and tool set. A second overflow ends the turn. A newly generated checkpoint
commits with the final answer. A later
prompt in the same session can reuse it after scope validation. A new
submission has its own compaction budget. Canonical history remains intact
and replay always returns the original text.

### Progress and authority

[ThreadEnvironment](src/thread_environment.rs) binds two independent
[event paths](src/thread_event.rs). The driver submits
typed `ModelAudit` records even for turns without tools. The host converts
each variant to its wire name and payload. Automation waits for a durable
acknowledgement through `AgentEvent`. Standalone ACP waits for a callback
only if the client advertises `teammates/model_event`. A lost acknowledgement
stops the dependent effect. A receipt may already exist at the owner.

```mermaid
classDiagram
    RunningTurn *-- ThreadEnvironment
    ThreadEnvironment --> AuditSink
    ThreadEnvironment *-- "0..1" Progress
    ModelExecutionLoop ..> ModelAudit : submits
    AuditSink ..> ModelAudit : serializes
    AuditSink <|.. DelegatedWorkspace
    AuditSink <|.. TaskSender
    TaskSender --> AgentEvent : awaits owner
    ModelExecutionLoop ..> Presentation : per attempt
    Presentation --> Progress : flushes
    Progress ..> ThreadEvent : notifies
    class AuditSink {
        <<interface>>
        record(ModelAudit)
    }
    class ModelAudit {
        <<enumeration>>
        Requested
        Summary
        Failed
        Responded
    }
    class ThreadEvent {
        sessionId
        messageId
        attempt
        update
    }
```

`TaskSender` denotes `mpsc::Sender<AgentEvent>`. Only the standalone client
can opt into [provisional notifications](../../docs/protocol.md#native-acp-progress).
Each attempt coalesces at most 32 ready updates by Rig part, preserving
the order of the last observation of each part. The driver checks bytes
before polling another item, flushes before waiting and yields after 32
continuously ready items. It emits at most 64 part snapshots per attempt
plus one usage update on completion or a retry delay on eligible failure.
A summary attempt also announces the exclusive source boundary.
An unavailable subscriber cannot block an audit,
approve a tool, or hold up cancellation.

Text snapshots report cumulative UTF-8 byte counts. A completed block
replaces earlier counts. Tool input reports only whether assembly finished.
Private reasoning, tool names and arguments, signatures, credentials and
opaque provider data have no presentation fields. The ordinary ACP answer
and terminal state bypass coalescing. Clients discard provisional state on
idle, cancellation or disconnect. Replay reads committed messages only.

## Thread environment

Each submission gets a [ThreadEnvironment](src/thread_environment.rs). It
holds the frozen tools, audit destination and optional progress channel.
A native `RunningTurn` and an external ACP `CommandTools` each own their
environment. The five tools depend only on the capability they use.
The host decides which implementations to bind.

```mermaid
classDiagram
    class ThreadEnvironment {
        authorize_task()
        record()
    }
    RunningTurn *-- ThreadEnvironment
    CommandTools *-- ThreadEnvironment
    ThreadEnvironment *-- ToolSet
    ThreadEnvironment --> AuditSink
    ThreadEnvironment *-- "0..1" Progress
    TaskWorkspace ..> ThreadEnvironment : binds
    DelegatedWorkspace ..> ThreadEnvironment : binds
    DocumentReader <|.. TaskWorkspace
    DraftStore <|.. TaskWorkspace
    ContextReader <|.. TaskWorkspace
    DocumentReader <|.. DelegatedWorkspace
    DraftStore <|.. DelegatedWorkspace
    TaskCoordinator --> TaskWorkspace : submits
    AgentCoordinator <|.. TaskCoordinator
```

### Authorization invariants

- **Task admission.** Before preparing evidence or launching a command,
  compare the actor's grants with the effective profile scoped to the
  captured path. `AgentInput.task.source` is the single source of the
  assigned document pin, path and digest. The agent derives the tool target
  from `source.pin.uuid`. The automation owner checks the entire pin against
  the stored context. Neither the capture body nor a store handle enters
  `TaskSource`. A selected excerpt follows the separate context policy.
  Intersect peer and child lists independently with profile policy. An
  approval to include context covers only the initial evidence.
- **Task tools.** Read and memory inputs must name the assigned document.
  A peer cannot substitute for a subagent or vice versa. Out-of-scope calls
  reach the owner as `Forbidden` with the original arguments preserved for
  receipt identity. The owner checks the retained run, generation, permission
  decisions and read receipts before releasing data or recording a draft.
- **Delegated tools.** A valid capture, matching path policy and negotiated
  document read are required. Candidate staging additionally requires the
  draft grant and callback. An invalid capture leaves text-only access.
  Neither context lookup nor coordination can be enabled by editor metadata.
- **Session identity.** External ACP child updates preserve parentage and
  inherit a ceiling on grants. Only the active root can invoke callbacks or
  supply an answer. Single-file callbacks require the exact captured path.
- **Revocation.** A late permission reply cannot restore an inactive grant.
  The delegated owner checks the grant on each callback. A receipt belongs
  to the current submission and must precede the draft round. No tool can
  approve or commit a candidate on behalf of a human.

## Tool registration and execution

The [`tools!` catalogue](src/tools.rs) fixes wire names and their order.
Duplicate catalogue names fail at compile time. Each submission builds a
`ToolRegistry` with its own workspace capabilities. Registration rejects
duplicate bindings, including withheld ones. Only enabled bindings create
Rig `ToolName` and `ToolDefinition` values. Rig's `args_schema` derives the
input schema before the coordinator restricts peer and subagent targets.

`freeze` consumes the registry and returns an immutable `ToolSet`. Every model
round reuses the same ordered definitions. A withheld name remains recognizable
without retaining an executable handler. Only the owner can issue a task denial.
The [batch executor](src/tools/tool_batch.rs) borrows these bindings for one
admitted batch. The model loop receives a complete Rig results message.
The external ACP client receives an array in request order.

```mermaid
classDiagram
    class ToolRegistry {
        register()
        freeze()
    }
    class ToolSet {
        definitions()
        admit_native()
        admit_acp()
    }
    class ToolBatch~T~ {
        dispatch()
        execute()
    }
    class ToolReply {
        <<enumeration>>
        Ready
        Pending
    }
    ToolRegistry ..> ToolSet : freezes
    AgentTool ..> AnyAgentTool : type erasure
    ToolSet o-- ToolDefinition : advertised
    ToolSet *-- AnyAgentTool : handlers
    ToolSet ..> TurnBudget : reserves
    ToolSet ..> ToolBatch~T~ : admits
    NativeCalls --> ToolCall : original
    NativeCalls --> Call : audit and receipt
    ToolBatch~T~ ..> ToolReply : resolves by ID
    ToolBatch~T~ ..> Message : native continuation
```

`ReadFileTool` and `ProposePatchTool` take their input types from the
workspace's `DocumentReader` and `DraftStore` implementations. The other
three tools require a task workspace.

| Tool | [Automation task](src/task.rs) arguments | [Delegated session](src/delegated_workspace.rs) arguments |
| --- | --- | --- |
| [`read_file`](src/tools/read_file_tool.rs) | `document_id` | `{}` |
| [`memory_for_file`](src/tools/memory_for_file_tool.rs) | `document_id` | Unavailable |
| [`propose_patch`](src/tools/propose_patch_tool.rs) | `read_receipt`, `text`, `reason` | `text` |
| [`message`](src/tools/message_tool.rs) | `profile_key`, `question` | Unavailable |
| [`spawn_agent`](src/tools/spawn_agent_tool.rs) | `profile_key`, `task`, optional `name` | Unavailable |

For a task, each `TaskCoordinator` implements `AgentCoordinator` for one
set of targets. The same list constrains the `profile_key` schema and runtime
dispatch. `TaskWorkspace` sends the
typed input alongside the original call to the [automation owner](../automation/src/coordinator.rs).
The owner rechecks authority against the pinned run and uses the original
arguments to identify retries, including invalid calls and denials. A task
draft cites an `InvocationReceiptId` from a successful read in an earlier
batch of the same run and generation. The draft and receipt commit together.

`DelegatedWorkspace` binds the two shared tools to the client's captured
document and version. It verifies the returned workspace, source, Thread,
document, frontiers, path and content hash, then hashes the actual text.
It keeps the `ReadReceiptId` private to the submission. A later model call
can propose a replacement using that receipt. Neither a sibling read nor
a read in another prompt authorizes staging. Both workspaces permit at
most one draft for review.

### Batch invariants

1. **Validate the envelope.** Every batch is nonempty. Names and IDs must
   be nonempty, with distinct IDs of at most 256 bytes. Native calls require
   provider IDs and valid JSON objects. Rig fallback IDs, unfinished calls and
   malformed provider JSON fail before response audit. A valid response still
   requires the applicable acknowledgement before admission.
2. **Check the entire batch before reservation.** Unknown native names reject
   all siblings. The external `_teammates/tools` contract sends unknown names
   to the owner for denial. Withheld names take the denial path on both hosts.
   A rejected batch changes neither the last admitted round nor remaining
   slots. Reservation charges every call, including denials, once.
3. **Keep input and authority separate.** `AnyAgentTool` decodes named
   fields without modifying the original arguments used for fingerprinting.
   A permitted task call with invalid fields produces an owner-issued
   `invalid_arguments` receipt. A withheld call bypasses decoding and yields
   `permission_denied` even with malformed fields.
4. **Submit before waiting.** Task calls return pending receivers. All
   siblings reach the owner before the executor polls any receipt. Delegated
   callbacks complete inline in order. A same-batch read cannot authorize a draft.
5. **Correlate by ID.** Receipts may resolve in any order. The executor
   associates each receiver with its original ID and extracts results in
   request order. Native execution uses each original `ToolCall::result`
   and one `Message::tool_results`. A missing receipt stops continuation
   even when another sibling is still pending.
6. **Reservation does not guarantee atomic effects.** Cancellation or a
   disconnect can interrupt dispatch after some effects have committed.
   Never refund an admitted batch or infer that the owner rolled back.
   Automation fences late work by generation. For delegated staging, follow
   the [revocation procedure](../../docs/acp-provider.md#one-review).

## Direct Rig sessions

Build with `cargo build --locked -p agent`. The executable can run independently.
The `teammates rig` shorthand executes the adjacent `teammates-rig` binary.
Launch `teammates-rig --profile-key review --state /private/review.db` with
the [native review profile](../../README.md#agent-tasks). A `stdio` profile
already names an ACP endpoint. Launch it directly. Rig accepts ordinary
text prompts without workspace metadata.
The endpoint never opens a workspace or polls a schedule.

The native endpoint wraps UUID text from `protocol::new_native_session_id`
directly in the SDK's `schema::SessionId`. Native routing, model work,
notifications and transcript lookups use this same type. Only the native
boundary validates UUID syntax. External ACP handles remain opaque.
In-process assignments use a fresh, ephemeral conversation. Their audit
events belong to the independently allocated [run](../protocol/README.md#session-namespaces).
The [thread store](src/thread_store.rs) checks profile scope when reading
messages, inserting messages and resolving submission keys.

The session database is private to one endpoint process. Sessions are scoped
to the profile ID and configuration digest. A changed profile cannot resume an
old conversation. A keyed user message and its insertion ID occupy one SQLite
row. Closing the connection stops live model work. Resume with the same cwd
and `replayFrom: {"type":"start"}` to recover ordered messages, a completion
marker and the current state. Replay requires no provider credential and
never calls the model or a tool.

### Saved model selection

The private `rig_sessions.model_id` stores the selected model UUID. A new
session selects the profile's configured model. After the profile scope and
working directory checks, resume resolves the saved UUID against that same
profile. A change to `agents.json` that changes the profile revision still
prevents resume. This selection check also catches provider defaults that
change independently of the serialized profile.

| Stored selection | ACP `configOptions` for `model` | Admission |
| --- | --- | --- |
| Current UUID | Ready, with the model and provider display names | Accept prompts. Missing credentials fail the live turn after insertion. |
| Different UUID | Saved UUID labeled “Unavailable model” | Replay and receipt lookup only until selection. |
| SQL NULL | `unset` labeled “Select a model” | Same restriction. |

For an idle session, use the authorized UUID from the options returned by
`session/new` or `session/resume`. Send the following parameters to
`session/set_config_option`, replacing both placeholders.

```json
{
  "sessionId": "<session UUID>",
  "configId": "model",
  "type": "id",
  "value": "<configured model UUID>"
}
```

The endpoint persists the choice before acknowledging it. It rejects
another profile's UUID, stale choices, arbitrary wire keys and changes
during an active turn. A rejected prompt creates no message or receipt.

### Durable turns and recovery

```mermaid
classDiagram
    ThreadStore *-- ScopedDb
    ScopedDb --> Database
    DelegatedWorkspace *-- Journal
    Journal --> ScopedDb
    ThreadStore ..> TurnUsage : commits
    ThreadStore ..> CompactionCheckpoint : validates scope
    Session ..> ThreadStore : accepts and finishes
    class ThreadStore {
        receipt()
        append()
        complete()
        stop()
        reason()
    }
    class Journal {
        usage()
        begin()
        acknowledge()
    }
```

[Private SQLite transactions](src/db.rs) enforce the following invariants.

1. Acceptance advances the session sequence and inserts the text, submission
   key and running turn together. Only that message can finish. No network
   call or acknowledgement wait holds a SQLite transaction open.
2. Response audits record the latest usage and totals. Successful completion
   replaces these provisional counters with the final totals in the same
   commit as the answer, terminal disposition and any new checkpoint.
   Failure, cancellation and interruption preserve the user row. No partial
   answer enters the transcript.
3. The endpoint journals an operation ID before a delegated read or stage.
   Only a validated owner response supplies its receipt or candidate ID.
   A missing response leaves the operation unresolved. Neither replay nor
   a submission retry repeats it. Approval requires a new authorization.
4. Startup under the exclusive endpoint lock marks running turns interrupted.
   Resume restores the latest terminal state after the replay marker. Consume
   this state before waiting for the result of a new prompt. An imported
   unknown outcome has no stop reason.
5. The private database excludes credentials, prompt metadata, tool bodies,
   raw streams, reasoning and native provider state. Treat it as sensitive
   because user text, answers and scoped summaries can contain private data.
   Automation jobs remain entirely in the owner store.

### Retention and replay

Closing a session releases its live resources. The private file retains
the original messages, keyed receipts, turn status and usage, and delegated
operation IDs. A new checkpoint replaces the previous summary for that
session. Compaction changes model input only. No automatic expiry removes
the original transcript or unresolved effects. Restrict access to the
database and its backups. A retained key suppresses duplicate work within
its session. Starting a fresh database loses that protection.

Automation records live in the job store. The prepared request can include
authorized evidence, and the owner retains generation, outcome and tool
receipts. A private transcript backup cannot reconstruct these records.

### Private database upgrade

Stop the endpoint and take a consistent SQLite backup. Verify it with
`PRAGMA integrity_check` and rehearse the upgrade on a separate copy.
For a database predating model selection, apply
[022_rig_model_selection.sql](../../migrations/022_rig_model_selection.sql)
offline first. Leave historical selections unset when unknown.

On first open the endpoint applies [023_rig_turns.sql](../../migrations/023_rig_turns.sql)
in a transaction and validates the migrated envelopes and foreign keys.
Existing session IDs, working directories, model selections, order and keyed
receipts survive. Old execution results and usage remain unknown. The new
runtime uses only private schema version 23. Never apply these migrations
to a workspace or automation database. Never apply `master.sql` to an
existing file. To downgrade, stop the endpoint and restore the verified
pre-upgrade backup to a clean path. Retain the upgraded database separately
because the backup excludes later turns.

Concurrent sessions run independently. Within a session the endpoint holds
busy submissions in order. `$/cancel_request` removes one pending request.
`session/cancel` withdraws held prompts and interrupts the active model or
callback. `session/close` does the same before detaching. A retained submission
key always identifies the original inserted message in that session.

To delegate a file, follow the [provider callback contract](../../docs/acp-provider.md).
A negotiated callback and a configured grant are both required. Confirmation
uses `session/request_permission` with a 90-second timeout. An allow-once
decision covers only the requested operation. Human review remains separate.

## Registering an agent

[Registry::load](src/registry.rs) reads `TEAMMATES_ACP_CONFIG` when set.
Otherwise it looks for `$HOME/.config/teammates/agents.json`. Without a
default file, the registry can be empty and editing still works. An
explicitly configured unreadable file produces an error. Restart
`teammates-automation` and any affected standalone endpoints after changing
the configuration.

### Profile and backend

Each entry in `agents` defines a [profile](src/registry.rs). The required
`backend.kind` selects exactly one configuration.
The registry rejects missing or mixed backends, unknown fields and the
old flat provider or command fields. Keep `name`, grants, `allow_schedules`,
`peers`, `subagents` and `accept_handoffs_from` on the profile itself.

```mermaid
classDiagram
    class Profile {
        name
        allow_schedules
        peers
        subagents
        accept_handoffs_from
    }
    class Backend {
        <<enumeration>>
        Native
        Stdio
    }
    class NativeConfig {
        instructions
    }
    class ModelConfig {
        provider
        model
        base_url
        api_key_env
        max_tokens
        temperature
    }
    class StdioConfig {
        executable
        args
    }
    class Grants {
        allow_read_file
        allow_read_context
        allow_drafts
        tool_permissions
    }
    Profile "1" *-- "1" Backend : backend
    Profile "1" *-- "1" Grants : flattened fields
    Backend ..> NativeConfig : native variant
    NativeConfig *-- ModelConfig : model
    Backend ..> StdioConfig : stdio variant
```

| `backend.kind` | Required fields inside `backend` | Execution |
| --- | --- | --- |
| `native` | `instructions`, `model` | The [model object](#native-model-configuration) requires `provider` and `model`. Only live native inference constructs a Rig client. |
| `stdio` | `executable` | Teammates starts the external ACP v2 agent with the optional `args` array. Omitting `args` passes no arguments. |

An executable can be an absolute path, a path relative to the configuration
file such as `./bin/review`, or a bare name resolved on `PATH`. Teammates
launches it directly without shell parsing, variable expansion or globbing.
Put each argument in its own string. For example, `["--label", "Code Review"]`
passes two arguments, preserving the space in the second one.

For a local test, point the automation client at the repository's
[fixture registry](../../tests/agents.json) before starting it.

```sh
export TEAMMATES_ACP_CONFIG="$PWD/tests/agents.json"
```

The following example shows the shape of a single read-only profile.
Replace the executable path with a trusted ACP v2 program.

```json
{
  "agents": {
    "reader": {
      "name": "Read-only Reviewer",
      "backend": {
        "kind": "stdio",
        "executable": "/opt/agents/reviewer",
        "args": ["--stdio"]
      },
      "allow_read_file": true,
      "allow_read_context": true,
      "allow_drafts": false
    }
  }
}
```

A single entry becomes the implicit default. With multiple entries, set
`default` to an existing ID or select one explicitly. IDs contain 1–64
ASCII letters, digits, underscores or hyphens. The registry accepts up to
128 entries. Every coordination target must name a different configured
profile. See the [mixed registry](../../README.md#agent-tasks) for a native
reviewer consulting a stdio peer.

## Native model configuration

Each native profile embeds one [ModelConfig](src/model_config.rs)
in `backend.model`. Only `provider` and `model` are required inside this object.
The registry rejects the former string form and unknown fields. For example,
this backend uses a local Ollama server with its OpenAI-compatible codec.

```json
{
  "kind": "native",
  "instructions": "Review the assigned edit.",
  "model": {
    "provider": "ollama/openai",
    "model": "qwen3:8b"
  }
}
```

| Rig selection | Default credential | Request format |
| --- | --- | --- |
| `openai` | `OPENAI_API_KEY` | Rig routing at the default host, Chat Completions for a custom URL |
| `anthropic` | `ANTHROPIC_API_KEY` | Messages |
| `gcp.gemini` | `GEMINI_API_KEY` | GenerateContent |
| `ollama/openai` | Anonymous | Chat Completions |

Use a registered Rig selection with a streaming completion preset. If a
vendor supports multiple formats, specify the format explicitly, as in
`ollama/openai`. Unknown, ambiguous, catalog-only and short-lived login
selections fail validation. Azure requires a custom endpoint and an API key.
Validation cannot establish whether the remote model supports a given option.

- `api_key_env` names an environment variable. When specified, it must supply
  a nonblank key at inference time, with no fallback. Otherwise an authenticated
  preset uses Rig's default key variables in order and local optional-auth
  presets remain anonymous. Never embed a secret in the profile.
- `base_url` overrides the preset endpoint. Authenticated overrides require
  an explicit `api_key_env`. Endpoint environment overrides are ignored.
  Use HTTPS or HTTP with a literal loopback IP. User information, queries and
  fragments are rejected. Built-in localhost defaults use 127.0.0.1.
- `max_tokens` is a positive output limit. `temperature` must be finite and
  nonnegative. Both apply to every model round. Omit either to leave it to
  Rig and the provider. Teammates no longer supplies a fixed 8192-token limit.

### Identity and catalog facts

[Registry](src/registry.rs) validates each native profile and registers its
descriptor in [LanguageModels](src/language_models.rs). The profile and
directory share one immutable descriptor. Stdio agents have no entry.
`agents.json` retains its existing shape. Serialization skips the binding,
so registry loading cannot alter the profile revision.

| Value | Stable inputs |
| --- | --- |
| `LanguageModelProviderId` | Profile key, canonical Rig `vendor/format`, preset route and normalized base URL |
| `LanguageModelId` | Provider UUID bytes and exact upstream model key, including case, slashes and punctuation |
| Display names | Catalog label or the upstream key, and Rig vendor name. Renaming labels never routes a request. |

The URL parser canonicalizes host, default port and path. Trailing slashes
are removed for both identity and execution. A custom OpenAI endpoint
uses Chat Completions. Credentials, generation settings and catalog labels
do not enter either UUID. See the [framing rules](../protocol/README.md#identifier-registry).

The automation agent directory exposes a `models` map keyed by native profile.
Each entry contains only `id`, `name`, `provider_id`, `provider_name` and
`context_window`. An unknown context window is null. The optional catalog
spec preserves unknown capabilities. A custom model missing from the catalog
remains usable. No freshness flag is inferred.

```mermaid
classDiagram
    Registry *-- LanguageModels
    Registry *-- Profile
    Profile --> NativeConfig : native
    NativeConfig *-- ModelConfig
    NativeConfig --> LanguageModel : bound
    LanguageModels o-- LanguageModel
    LanguageModel --> ProviderConfig : empty credential
    LanguageModel --> ModelFacts
    LanguageModel --> "0..1" ModelSpec
    Session *-- ThreadModel
    ThreadModel --> LanguageModel : ready
    NativeProfile --> LanguageModel
    LanguageModel ..> DynModel~Completion~ : connect
    RunningTurn *-- DynModel~Completion~
```

### Rig execution boundary

Registry loading captures the credential-free preset and Rig catalog facts.
Automation checks credential availability at admission. Each live turn reads
the current key and binds a copy of that preset to the exact upstream key.
No authenticated handle survives into another turn. [Transport](src/transport.rs) accepts byte-body
POST requests only. Redirects, multipart requests and automatic HTTP retries
are disabled. Rig receives the status and headers of a rejection with an empty
body so that echoed prompts stay out of diagnostics.

```mermaid
classDiagram
    ModelConfig ..> ProviderConfig : selects
    LanguageModel --> ModelFacts : pins
    ProviderConfig ..> DynModel~Completion~ : binds model and transport
    RunningTurn --> DynModel~Completion~
    RunningTurn ..> CompletionRequest : builds
    CompletionRequest o-- Message
    CompletionRequest o-- ToolDefinition
    DynModel~Completion~ ..> CompletionStream : stream
    CompletionStream ..> StreamEvent : yields
    CompletionStream ..> CompletionResponse : finish
    ModelExecutionLoop --> RunningTurn
    ModelExecutionLoop ..> CompletionResponse : validates
```

Model identity belongs to the handle. Rig's request contains no model override.
Each round applies the configured generation settings. A stream part can end
before the provider finishes the reply. The agent bounds provisional text,
reasoning and argument fragments, then calls `finish()` to obtain the assembled
response. A missing terminator fails the turn, even after a complete tool part.
Only provider-issued call IDs are admissible. A locally generated fallback ID
cannot identify an invocation across replays.

The [vendored sources](../../vendor/rig/README.md) own wire decoding, response
assembly, usage and native history metadata. The agent owns scheduling,
permissions, durable receipts and cancellation. Dropping a stream cancels local
work but cannot retract an accepted provider request. Tests exercise this same
path with Rig's scripted streams and local HTTP servers.

## Profile revisions

The profile key identifies the actor within a replica. `profile_revision` captures
the resolved profile, including its backend and policy. For native profiles
it includes the provider, model, generation options and any explicit endpoint
or key variable name. Secret values stay outside the revision.
Changing the backend preserves the actor ID under the same registry key
but changes the revision. `_teammates/jobs.actors` returns the configured
model name for `native` and JSON `null` for `stdio`.

Converting a flat profile changes the revision even when the destination
and permissions stay the same.

- [Native session resume](src/acp_server.rs) requires the original profile
  ID, revision and working directory. Start a fresh session after conversion.
  Previous transcript rows stay in the private database.
- [Schedules](../automation/src/schedule.rs) pin the revision at save time.
  A mismatch blocks automatic dispatch with `profile_changed`. Review and
  save the definition with the new profile, then activate it explicitly.

## Following one automation job

The task entry point is [agent::runner::run](src/runner.rs). The standalone
binary uses [agent::acp_server::serve](src/acp_server.rs). The shared queue
holds either a typed plan or a [standalone submission](src/session/acp.rs).
Only the latter carries ACP responders.

```mermaid
classDiagram
    NativeAgentConnection --> Session : admits and finishes
    Session ..> CommittedPrompt : installs
    NativeAgentConnection ..> TurnOutcome : returns
    runner ..> NativeAgentConnection : native
    runner ..> ExternalAgent : stdio
    ExternalAgent *-- AcpThread
    AcpThread *-- Submission
    AcpThread *-- ToolCalls
    ExternalAgent *-- CommandTools
    CommandTools ..> ToolCallback : decodes
    CommandTools ..> ToolSet : admits
    runner ..> AgentOutput
```

1. [ThreadEnvironment::authorize_task](src/thread_environment.rs) verifies the actor's grants against the `Profile`
   scoped to the snapshot path. Sending pinned workspace context can
   require confirmation.
2. A `native` profile receives a typed plan in process. For `stdio`, the
   [command client](src/external_agent.rs) starts a child process in the project
   root with piped stdin and stdout, discarded stderr and Teammates socket
   and token variables removed. Trust the executable with the automation
   client's OS privileges. For commands, `initialize` and `session/new` share
   a 30-second timeout and require ACP v2 with `capabilities.session`.
3. `record` waits for the automation client's durable acknowledgement of
   `acp.request_prepared` before dispatch. The job ID is the prompt
   idempotency key. `acp.prompt_accepted` links the session and message IDs.
4. Native admission waits for the owner's insertion acknowledgement before
   polling the driver. Model audits carry that message ID. A matching
   `TurnOutcome` supplies the answer or error directly.
5. For stdio, [AcpThread](../acp_thread/README.md) requires both the prompt receipt
   and an active-to-idle transition in either order. Initial idle is ignored.
   Chunks append by message ID. Snapshots replace text, omitted content
   preserves it and null clears it. Root messages retain first-seen order.
   Children cannot contribute text or invoke tools. The client closes the
   session and accepts only `end_turn` or an omitted stop reason.
6. Both paths return `AgentOutput` with the answer and exactly two messages,
   the original user prompt and the assistant answer with its agent ID.
   Drafts remain separate tool receipts. The owner commits the
   [request outcome](../../docs/protocol.md) and terminal event together.
   A worker cannot publish a terminal audit or override cancellation.

## Callback contract

For `stdio` profiles, [`CommandTools`](src/external_agent.rs) supplies the
captured path and read receipt to [`ToolCallback`](../acp_tool/src/callback.rs).
The shared request type is `acp_tool::Call`. The same [task tools](#tool-registration-and-execution)
admit native and external calls. [Tool notifications](../acp_tool/README.md)
only update the root conversation's display state. The external agent manages its own model
calls. Direct Rig sessions use
the [delegated source contract](../../docs/acp-provider.md).

The client advertises granted extensions under `capabilities._meta` at
initialization. For example, `"teammates/read_text_file":true` permits
the snapshot callback. The run’s scoped actor remains authoritative.

| Agent request | Conditions and result |
| --- | --- |
| `_teammates/read_text_file` | Read the entire captured path. Omit `limit` and use line 1 or omit `line`. The automation client supplies the captured text, including unsaved changes. |
| `_teammates/context` | Task callbacks accept `memory_for_file` for the assigned file at the pinned version. |
| `_teammates/propose_edit` | After a successful read, send the same path and complete replacement `content`. The first valid draft occupies the run's only proposal slot. |
| `session/request_permission` | The agent's generic permission request receives a cancelled outcome. Teammates handles its own policy confirmations separately. |

A replacement is normalized to the snapshot's line representation. An
invalid draft leaves the slot available. A successful callback returns
`applied: false`. An eligible draft can be reviewed through
[child integration](../workspace/src/integration.rs) after the job succeeds.

### Thread tasks

The client advertises `teammates/tools` in the capabilities metadata
and supplies `_meta.teammates.task` with the allowed destinations,
limits and file ID when authorized. The client maps
`_teammates/read_text_file` to a receipted read and `_teammates/propose_edit` to
a draft citing that read. Task context uses `memory_for_file`.

For multiple calls in one turn, send [`_teammates/tools`](../../docs/protocol.md#agent-tasks).
The client assigns the batch number, charges its budget before dispatch
and pairs replies in request order. A draft requires an `InvocationReceiptId`
from a successful read in an earlier batch in the same run and generation.
An identical retry of a call ID reuses the recorded receipt. Reusing an ID
with different arguments fails the run. Each approved peer question or delegation starts an
independent job through the automation client.

## Integrating an event consumer

Drain `AgentEvent` concurrently with `run`. `Confirm`, `Invoke` and
`Durable` carry one-shot reply channels. Waiting for the run to finish
before replying can block the run itself.
Child session updates receive stable actors within the connection. An
unknown parent or a change of parent fails validation.

## Verification

Run `just verify-agent` from the repository root on a host that supports
Unix sockets. This runs formatting checks, Clippy, the schema comparison,
isolated agent tests, workspace tests, a locked build and process tests.
The [release checks](../../docs/design/agent-refactoring.md#p11--verification-and-release)
also require both CI jobs for the published revision.

The [Responses fixture](src/language_models/responses.rs) selects the
official OpenAI preset before routing HTTP to loopback with a fixture key.
It checks the difference between an output item ID and a tool call ID
across two streams. Custom OpenAI URLs still select Chat Completions.
The [native session example](../../docs/acp-provider.md#standalone-native-session)
is executed by the ACP suite.

For a focused diagnosis, run the following commands.

```sh
cargo test --locked -p agent
cargo test --locked -p teammates-automation --test rig_acp
cargo test --locked -p store task_draft_and_receipt_roll_back_together_and_cancellation_fences_retries
cargo build --locked
python3 tests/protocol.py AgentTaskTests AutomationTests
python3 tests/acp.py
```

The [task tests](../../tests/protocol.py) exercise mixed permissions,
parallel replies, prior reads, audit ordering and cancellation. A mixed batch
compares each owner receipt with the next provider request, including tool
order, arguments, call IDs and results.
[acp_agent.py](../../tests/acp_agent.py) implements the command fixture.
The [ACP tests](../../tests/acp.py) cover standalone sessions, replay,
delegated grant revocation, substituted checkouts and file bodies, stale
receipts, credential rotation, explicit reselection, full queues,
waiter limits, progress negotiation, cancellation during streaming, failed answer transactions,
disconnect during generation and review. Rust tests inject
interleaved parts, slow or disconnected subscribers, truncated streams,
rejected finishes, exhausted budgets,
delayed completion and cancellation at owner acknowledgements.
[Scripted requests](src/model_execution_loop.rs) verify zero, one and multiple
tool rounds, native metadata, call pairing and result ordering. The ACP
failure test checks the next request and a cold resume after a rejected continuation.
