//! Headless ACP v2 conversation state for a single root submission.
//! The caller owns transport, durable acknowledgements and execution policy.
//! Child announcements can extend the session tree but cannot complete the
//! root prompt, change its answer or execute workspace operations.

mod diff;
mod message;
mod subagent;
mod submission;

use acp_tool::ToolCalls;
use agent_client_protocol::v2::schema::{
    self as acp_v2, SessionId, SessionUpdate, UpdateSessionNotification,
};
use anyhow::{Result, ensure};
use fluent_uri::Uri;
use message::Messages;
use protocol::{Actor, ActorId, MessageId, RunId};
use shared_string::SharedString;
use subagent::Subagents;
use submission::Submission;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MessageKind {
    User,
    Assistant,
    Thought,
    Session,
}

#[derive(Debug, PartialEq, Clone)]
pub struct ContentBlock {
    render: RenderBlock,
    source: Option<acp_v2::ContentBlock>,
}

const SCHEME_TEAMMATES: &Scheme = Scheme::new_or_panic("teammates");

pub type Markdown = String;

#[derive(Debug, PartialEq, Clone)]
enum RenderBlock {
    Markdown { markdown: Arc<Markdown> },
    ResourceLink(Uri<String>),
    EmbeddedResource { markdown: Option<Arc<Markdown>> },
    Unsupported { markdown: Arc<Markdown> },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MessageContentVersion(u64);

#[derive(Debug)]
pub struct MessageContent {
    source_version: MessageContentVersion,
    source_blocks: Vec<acp_v2::ContentBlock>,
    blocks: Vec<RenderBlock>,
}

#[derive(Debug)]
pub struct UserMessage {
    pub identity: MessageId,
    pub meta: Option<acp_v2::Meta>,
    pub client_id: Option<ActorId>,
    pub is_optimistic: bool,
    pub content: MessageContent,
    pub indented: bool,
}

#[derive(Debug, PartialEq)]
pub enum AssistantMessageChunk {
    Message {
        identity: MessageId,
        meta: Option<acp_v2::Meta>,
        block: MessageContent,
    },
    Thought {
        identity: MessageId,
        meta: Option<acp_v2::Meta>,
        block: MessageContent,
    },
}

#[derive(Debug, PartialEq)]
pub struct AssistantMessage {
    pub chunks: Vec<AssistantMessageChunk>,
    pub indented: bool,
    pub is_subagent_output: bool,
}

/// A message between this session and another, such as a parent and its subagent. The
/// session that sent it is the outgoing view; the session that received it is the incoming
/// view. Either participant may be unknown.
#[derive(Debug)]

pub struct SessionMessage {
    pub id: MessageId,
    pub sender_session_id: Option<SessionId>,
    pub recipient_session_id: Option<SessionId>,
    /// On an incoming view, the ID of the outgoing view in the sender's transcript.
    pub sender_message_id: Option<MessageId>,
    /// On an outgoing view, the ID of the incoming view in the recipient's transcript.
    pub recipient_message_id: Option<MessageId>,
    pub meta: Option<acp_v2::Meta>,
    pub content: MessageContent,
}

#[derive(Debug)]
pub struct ToolCall {
    pub id: acp_v2::ToolCallId,
    pub label: Arc<Markdown>,
    origin: ToolCallOrigin,
    title: Option<SharedString>,
    pub name: Option<SharedString>,
    pub reported_kind: Option<acp_v2::ToolKind>,
    pub reported_status: Option<acp_v2::ToolCallStatus>,
    pub meta: Option<acp_v2::Meta>,
    structured_content: Vec<ToolCallContent>,
    local_status: Option<ToolCallStatus>,
    authorization: Option<PermissionRequestId>,
    pub locations: Vec<ToolCallLocation>,
    pub resolved_locations: Vec<Option<AgentLocation>>,
    pub raw_input: Option<serde_json::Value>,
    pub raw_input_markdown: Option<Entity<Markdown>>,
    pub raw_output: Option<serde_json::Value>,
    raw_output_content: Option<Box<ToolCallContent>>,
    /// Whether the agent accepts `tool_call/cancel` for this tool call.
    advertises_cancel: bool,
    pub tool_name: Option<SharedString>,
    pub subagent_session_info: Option<SubagentSessionInfo>,
    pub sandbox_authorization_details: Option<SandboxAuthorizationDetails>,
    pub sandbox_fallback_authorization_details: Option<SandboxFallbackAuthorizationDetails>,
    /// Why this terminal command ran without the OS sandbox even though
    /// sandboxing was active (see [`SANDBOX_NOT_APPLIED_META_KEY`]). `None` when
    /// the command was sandboxed normally (or sandboxing was off).
    pub sandbox_not_applied: Option<SandboxNotAppliedReason>,
}

#[derive(Debug)]
pub enum ToolCallContent {
    /// Adjacent ACP text items form a single Markdown document, but each item's
    /// annotations and metadata still belong to that item.
    Text {
        fragments: Vec<ToolCallText>,
        markdown: Entity<Markdown>,
    },
    ContentBlock {
        block: ContentBlock,
        meta: Option<acp_v2::Meta>,
    },
    Diff(Entity<Diff>),
    LegacyDiff {
        source: acp_v1::Diff,
        diff: Arc<Diff>,
    },
    Terminal {
        terminal: Entity<Terminal>,
        meta: Option<acp_v2::Meta>,
    },
    DiffPatch {
        source: acp_v2::Diff,
        render: DiffPatch,
    },
    SessionReference(acp_v2::SessionReference),
    Other {
        source: acp_v2::ToolCallContent,
        markdown: Entity<Markdown>,
    },
}

#[derive(Debug)]
pub struct ToolCallText {
    pub content: acp_v2::TextContent,
    pub meta: Option<acp_v2::Meta>,
}

impl ToolCallText {
    fn join(fragments: &[Self]) -> String {
        fragments
            .iter()
            .map(|fragment| fragment.content.text.as_str())
            .collect()
    }
}

/// A point in the thread where the conversation history was compacted to free
/// up room in the model's context window. The summary can be expanded to inspect
/// what the model retained.
#[derive(Debug)]
pub struct ContextCompaction {
    pub id: ContextCompactionId,
    pub status: ContextCompactionStatus,
    pub error: Option<Entity<Markdown>>,
    pub summary: MessageContent,
    pub meta: Option<acp_v2::Meta>,
}

#[derive(Debug)]
pub enum AgentThreadEntry {
    UserMessage(UserMessage),
    AssistantMessage(AssistantMessage),
    SessionMessage(SessionMessage),
    ToolCall(ToolCall),
    Elicitation(ElicitationEntryId),
    ContextCompaction(ContextCompaction),
}

/// The run deduplicates submission within the agent-issued session.

pub fn prompt_request(
    session: SessionId,
    run: RunId,
    blocks: Vec<schema::ContentBlock>,
    meta: schema::Meta,
) -> Result<schema::PromptRequest> {
    Ok(schema::PromptRequest::new(session, blocks)
        .meta(meta)
        .idempotency_key(schema::IdempotencyKey::new(run.to_string())?))
}

/// A validated association for the host's audit log.

pub struct SubagentEvent {
    pub parent_session_id: SessionId,
    pub actor: Actor,
    pub update: schema::SubagentUpdate,
}

pub struct AcpThread {
    session_id: SessionId,
    actor: Actor,
    submission: Submission,
    messages: Messages,
    tools: ToolCalls,
    children: Subagents,
}

impl AcpThread {
    pub fn new(session_id: SessionId, actor: Actor) -> Self {
        Self {
            session_id,
            actor,
            submission: Submission::default(),
            messages: Messages::default(),
            tools: ToolCalls::default(),
            children: Subagents::default(),
        }
    }

    pub fn session_id(&self) -> &SessionId {
        &self.session_id
    }

    pub fn actor(&self) -> &Actor {
        &self.actor
    }

    pub fn has_child(&self, id: &SessionId) -> bool {
        self.children.contains(id)
    }

    pub fn tools(&self) -> &ToolCalls {
        &self.tools
    }

    /// The receipt becomes visible only after the host commits its audit event.

    pub async fn accept_receipt(
        &mut self,
        receipt: schema::PromptResponse,
        acknowledgement: impl Future<Output = Result<()>>,
    ) -> Result<()> {
        self.submission.accept(receipt, acknowledgement).await
    }

    pub fn complete(&self) -> bool {
        self.submission.complete()
    }

    pub fn finish(self) -> Result<String> {
        self.submission.finish()?;

        Ok(self.messages.answer())
    }

    pub fn apply_update(
        &mut self,
        notification: UpdateSessionNotification,
    ) -> Result<Option<SubagentEvent>> {
        let sender = notification.session_id;

        if let SessionUpdate::SubagentUpdate(update) = notification.update {
            let actor = self
                .children
                .update(&self.session_id, &self.actor, &sender, &update)?
                .clone();

            return Ok(Some(SubagentEvent {
                parent_session_id: sender,
                actor,
                update,
            }));
        }

        if sender != self.session_id {
            ensure!(self.children.contains(&sender), "unknown ACP session");

            return Ok(None);
        }

        match notification.update {
            SessionUpdate::StateUpdate(state) => self.submission.state(state),
            SessionUpdate::AgentMessageChunk(chunk) => {
                self.messages.chunk(chunk.message_id, chunk.content)?
            }
            SessionUpdate::AgentMessage(message) => {
                self.messages.patch(message.message_id, message.content)?
            }
            SessionUpdate::ToolCallUpdate(patch) => self.tools.apply_update(patch)?,
            SessionUpdate::ToolCallContentChunk(chunk) => self.tools.append_content(chunk)?,
            _ => (),
        }

        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use anyhow::bail;
    use schema::{
        AgentMessage, ContentChunk, IdleStateUpdate, PromptResponse, RunningStateUpdate,
        StateUpdate, StopReason, ToolCallContentChunk, ToolCallUpdate,
    };
    use serde_json::json;

    use super::*;

    fn thread() -> AcpThread {
        AcpThread::new(
            SessionId::new("provider/root:opaque"),
            Actor::agent("owner", "review", None),
        )
    }

    fn update(thread: &mut AcpThread, update: SessionUpdate) -> Result<()> {
        let notification = UpdateSessionNotification::new(thread.session_id().clone(), update);

        assert!(thread.apply_update(notification)?.is_none());

        Ok(())
    }

    fn running() -> SessionUpdate {
        SessionUpdate::StateUpdate(StateUpdate::Running(RunningStateUpdate::new()))
    }

    fn idle() -> SessionUpdate {
        SessionUpdate::StateUpdate(StateUpdate::Idle(
            IdleStateUpdate::new().stop_reason(StopReason::EndTurn),
        ))
    }

    fn chunk(id: &str, text: &str) -> SessionUpdate {
        SessionUpdate::AgentMessageChunk(ContentChunk::new(text.to_owned().into(), id.to_owned()))
    }

    #[test]

    fn interleaved_v2_updates_replace_only_the_named_message() -> Result<()> {
        let mut thread = thread();

        update(&mut thread, chunk("a", "old"))?;

        update(&mut thread, chunk("b", " second"))?;

        update(
            &mut thread,
            SessionUpdate::AgentMessage(AgentMessage::new("a").content(vec!["first".into()])),
        )?;

        update(
            &mut thread,
            SessionUpdate::AgentMessage(AgentMessage::new("b")),
        )?;

        update(&mut thread, chunk("c", "discard"))?;

        update(
            &mut thread,
            serde_json::from_value(
                json!({"sessionUpdate":"agent_message","messageId":"c","content":null}),
            )?,
        )?;

        assert!(
            update(
                &mut thread,
                chunk("b", &"x".repeat(protocol::MAX_BUFFER_BYTES))
            )
            .is_err()
        );

        assert_eq!(thread.messages.answer(), "first second");

        Ok(())
    }

    #[tokio::test]

    async fn receipt_and_post_activity_idle_are_both_required_in_either_order() -> Result<()> {
        for receipt_first in [true, false] {
            let mut thread = thread();

            update(&mut thread, idle())?;

            if !receipt_first {
                update(&mut thread, running())?;

                update(&mut thread, idle())?;
            }

            assert!(!thread.complete());

            thread
                .accept_receipt(PromptResponse::new("inserted"), async { Ok(()) })
                .await?;

            if receipt_first {
                assert!(!thread.complete());

                update(&mut thread, running())?;

                update(&mut thread, idle())?;
            }

            assert!(thread.complete());

            assert!(
                thread
                    .accept_receipt(PromptResponse::new("duplicate"), async {
                        panic!("duplicate acknowledgement")
                    })
                    .await
                    .is_err()
            );

            assert_eq!(thread.finish()?, "");
        }

        Ok(())
    }

    #[tokio::test]

    async fn failed_acknowledgement_and_new_activity_fence_completion() -> Result<()> {
        let mut thread = thread();

        update(&mut thread, running())?;

        update(&mut thread, idle())?;

        assert!(
            thread
                .accept_receipt(PromptResponse::new("receipt"), async { bail!("rollback") })
                .await
                .is_err()
        );

        assert!(!thread.complete());

        update(
            &mut thread,
            SessionUpdate::StateUpdate(StateUpdate::RequiresAction(
                schema::RequiresActionStateUpdate::new(),
            )),
        )?;

        thread
            .accept_receipt(PromptResponse::new("receipt"), async { Ok(()) })
            .await?;

        assert!(!thread.complete());

        update(
            &mut thread,
            SessionUpdate::StateUpdate(StateUpdate::Idle(
                IdleStateUpdate::new().stop_reason(StopReason::Cancelled),
            )),
        )?;

        assert!(thread.complete());

        assert!(thread.finish().is_err());

        Ok(())
    }

    #[tokio::test]

    async fn child_updates_and_tool_content_cannot_supply_a_root_answer() -> Result<()> {
        let mut thread = thread();

        let announcement = UpdateSessionNotification::new(
            thread.session_id().clone(),
            SessionUpdate::SubagentUpdate(schema::SubagentUpdate::new("child")),
        );

        let child = thread.apply_update(announcement)?.unwrap();

        assert_eq!(child.parent_session_id, *thread.session_id());

        update(&mut thread, running())?;

        thread
            .accept_receipt(PromptResponse::new("receipt"), async { Ok(()) })
            .await?;

        update(&mut thread, chunk("answer", "root"))?;

        for event in [
            chunk("answer", "forged"),
            idle(),
            SessionUpdate::ToolCallUpdate(ToolCallUpdate::new("child-only")),
        ] {
            assert!(
                thread
                    .apply_update(UpdateSessionNotification::new("child", event))?
                    .is_none()
            );
        }

        assert!(
            thread
                .tools()
                .get(&schema::ToolCallId::new("child-only"))
                .is_none()
        );

        update(
            &mut thread,
            SessionUpdate::ToolCallUpdate(ToolCallUpdate::new("display").title("read_file")),
        )?;

        update(
            &mut thread,
            SessionUpdate::ToolCallContentChunk(ToolCallContentChunk::new(
                "display",
                "tool output",
            )),
        )?;

        assert!(
            thread
                .tools()
                .get(&schema::ToolCallId::new("display"))
                .is_some()
        );

        assert!(!thread.complete());

        update(&mut thread, idle())?;

        assert_eq!(thread.finish()?, "root");

        Ok(())
    }
}
