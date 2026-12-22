# acp_tool

Native agents and ACP v2 clients share a typed tool catalogue and a batch
executor. A host supplies scoped capabilities, provider schemas and a budget.
The workspace owner controls access to documents, grants and durable receipts.
This crate has no dependency on Rig, the agent runtime, the store or the workspace.

## Display and executable requests

As in [Zed's tool state](https://github.com/zed-industries/zed/blob/main/crates/acp_thread/src/acp_thread.rs),
a conversation owns its tool projections. Only explicit requests can enter
admission. A streamed update cannot become a `Call`.

```mermaid
classDiagram
    direction TB
    class ToolCalls {
        apply_update()
        append_content()
        get()
    }
    class ToolCall {
        ToolCallUpdate state
        usize bytes
    }
    class ToolCallback {
        from_method()
        permission()
        decode()
        encode()
    }
    class Call {
        String call_id
        String name
        Value arguments
    }
    ToolCalls "1" *-- "0..*" ToolCall : by ToolCallId
    ToolCall --> ToolCallUpdate : SDK patch
    ToolCallContentChunk ..> ToolCalls : appends
    ToolCallback ..> CallbackContext : uses host scope
    ToolCallback ..> Call : decodes
    Call ..> RequestPermissionRequest : confirm once
```

## Three distinct paths

| Input | State or result | Authority |
| --- | --- | --- |
| `session/update` with `tool_call_update` or `tool_call_content_chunk` | [ToolCalls](src/tool_call.rs) keyed by SDK `ToolCallId` within one root session | Display only |
| `_teammates/tools`, `_teammates/read_text_file`, `_teammates/context` or `_teammates/propose_edit` | [ToolCallback](src/callback.rs) decodes a list of `Call` values | The executor validates the batch and reserves host capacity. The owner authorizes each effect. |
| `session/request_permission` | [Permission messages](src/permission.rs) use a fresh tool-call ID and the existing session handle | Direct native confirmation accepts only `allow-once`. The stdio host cancels generic requests. |

## Invariants

- SDK patch semantics preserve omitted fields, clear explicit nulls and replace
  concrete arrays. Metadata patches merge by top-level key. A null metadata
  value removes the key. A chunk appends one item, including before the first
  patch. Tool content never enters the assistant answer.
- One projection retains at most 4,096 nonempty tool IDs of at most 1,024 bytes
  each. The sum of encoded tool states is bounded by `MAX_FRAME_BYTES` (8 MiB).
  Rejected updates leave prior state intact. Replacements reclaim their old size.
- A callback's `call_id` correlates the host's receipt with the original
  arguments. It has no relationship to the SDK display ID. A notification
  with a familiar tool name or raw input never enters the dispatch path.
- The host binds the captured path and document ID at session creation.
  Only a successful single-file read response can set the local read receipt.
  A full-file replacement requires that receipt. The callback cannot supply
  a different capture or grant itself access.

## Registration and execution

The [catalogue](src/acp_tool.rs) fixes the wire names and display order of
`read_file`, `memory_for_file`, `propose_patch`, `message` and `spawn_agent`.
Each wrapper accepts a narrow [capability](src/capability.rs). A host binds
the capabilities available to one submission and supplies its own
[provider adapter](../agent/src/native_tools.rs).

```mermaid
classDiagram
    direction TB
    class ToolSchema {
        <<interface>>
        parameters()
        definition()
    }
    class ToolRegistry {
        register()
        freeze()
    }
    class ToolSet {
        definitions()
        admit_native()
        admit_acp()
    }
    class BatchBudget {
        <<interface>>
        reserve_batch()
    }
    ToolRegistry ..> ToolSchema : builds definitions
    ToolRegistry ..> AgentTool : binds
    ToolRegistry ..> ToolSet : freezes
    AgentTool ..> AnyAgentTool : type erasure
    ToolSet *-- AnyAgentTool : enabled handlers
    ToolSet ..> BatchBudget : reserves once
    ToolSet ..> ToolBatch : admits
    ToolBatch --> ToolSet : borrows
    ToolBatch ..> ToolReply : resolves by call ID
    ToolReply o-- PendingReceipt : optional
```

1. The [registry](src/registry.rs) rejects duplicate names even when the
   first binding was withheld. Only enabled tools build definitions. The
   host normalizes each schema before the tool restricts its target list.
   Freezing consumes the registry. Subsequent rounds share the same ordered
   definitions and handlers.
2. [Admission](src/tool_batch.rs) requires a nonempty batch, nonempty names
   and distinct nonempty call IDs of at most 256 bytes. Native calls require
   object arguments and recognized names. Unknown ACP names and withheld
   bindings bypass typed decoding and use the host's denial handler. Without
   one the executor returns `permission_denied`.
3. The host reserves every call in the round at once, including denials.
   A validation failure consumes no capacity. Dispatch consumes the
   admitted batch. Dropping it cannot undo a reservation or a submitted effect.
4. The typed decoder preserves original arguments for the receipt owner.
   Inline replies complete in submission order. The executor submits all
   siblings before polling deferred receipts, then correlates them by ID and
   restores request order. A lost receipt fails the entire continuation.

See the [public API tests](tests/execution.rs) for a host independent of Rig
and the [agent guide](../agent/README.md#tool-registration-and-execution)
for concrete schemas, authorization and receipt lifetimes.

Run `cargo test --locked -p acp_tool` for projection, permission, callback and execution tests.
