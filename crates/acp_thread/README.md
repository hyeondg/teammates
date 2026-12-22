# acp_thread

[`AcpThread`](src/acp_thread.rs) projects one ACP v2 automation prompt in
one root session. It follows Zed's separation of [conversation state](https://github.com/zed-industries/zed/blob/main/crates/acp_thread/src/acp_thread.rs)
and [submission tracking](https://github.com/zed-industries/zed/blob/main/crates/acp_thread/src/submission.rs).
Teammates keeps the projection independent of the editor, model, transport and database.

```mermaid
classDiagram
    direction TB
    class AcpThread {
        SessionId session_id
        Actor actor
        apply_update()
        accept_receipt()
        complete()
        finish()
    }
    class Submission {
        MessageId receipt
        bool active
        IdleStateUpdate idle
    }
    class Messages {
        chunk()
        patch()
        answer()
    }
    class Subagent {
        SessionId parent
        Actor actor
    }
    AcpThread *-- Submission
    AcpThread *-- Messages
    AcpThread *-- ToolCalls
    AcpThread *-- Subagents
    Subagents "1" *-- "0..*" Subagent : by SessionId
    ToolCalls "1" *-- "0..*" ToolCall : by ToolCallId
```

## Ownership

The agent's [prompt plan](../agent/src/prompt.rs) supplies authorized content
and metadata. `prompt_request` uses the endpoint's opaque `SessionId` for routing
and the owner's `RunId` for the submission idempotency key. Both native and
stdio execution audit this request before dispatch. A native turn returns
its typed outcome directly. Only [stdio](../agent/src/external_agent.rs)
assembles the answer from ACP notifications.

The host opens and closes the session, handles cancellation and commits
audit events. The projection holds no process, socket, task queue or store.
A workspace `ThreadId` and the private native transcript have separate lifetimes.

## Invariants

- [Submission](src/submission.rs) accepts one receipt. A duplicate fails before
  polling its acknowledgement. A failed or dropped acknowledgement leaves
  the receipt unset. The host acknowledges only after committing
  `acp.prompt_accepted`.
- Initial idle cannot complete a prompt. Running or requires-action establishes
  activity and clears any earlier idle. A subsequent idle and the acknowledged
  receipt may arrive in either order. `complete` means both have arrived.
  `finish` returns text only for `end_turn` or an omitted stop reason.
- [Messages](src/message.rs) keeps first-seen order. Chunks append to the
  matching `MessageId`. A concrete snapshot replaces that message, an omitted
  content field preserves it and null clears it. Only assistant text contributes
  to the 1 MiB answer. At most 4,096 message IDs of up to 1,024 bytes are retained.
- [Subagents](src/subagent.rs) accepts announcements from the root or a known
  child. The first announcement fixes the parent session, delegated actor ID and
  inherited grant ceiling. A title change preserves that identity. A child
  cannot replace the root, reparent itself, invoke a root callback or contribute
  to root message, tool or completion state.
- [Tool updates](../acp_tool/README.md) change display state only. No update
  can execute a workspace operation or grant permission.

Run `cargo test --locked -p acp_thread` to exercise these transitions.
