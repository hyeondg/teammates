# acp_tool

This crate defines ACP v2 tool projections, permission messages and Teammates
extension callbacks. It separates the [tool state tracked by Zed](https://github.com/zed-industries/zed/blob/main/crates/acp_thread/src/acp_thread.rs)
from the conversation that owns it. The crate has no executor or workspace access.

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
| `_teammates/tools`, `_teammates/read_text_file`, `_teammates/context` or `_teammates/propose_edit` | [ToolCallback](src/callback.rs) decodes a list of `Call` values | The agent validates and reserves the batch. The owner authorizes each effect. |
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
- [ToolSet and ToolBatch](../agent/src/tools/tool_batch.rs) keep the same
  admission and execution rules for native and stdio calls. Validate the
  entire batch before reserving a turn. Unknown stdio names receive owner
  denials. Preserve provider order when returning results.

Run `cargo test --locked -p acp_tool` for patch, permission and callback tests.
