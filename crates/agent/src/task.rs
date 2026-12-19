use crate::{
    AgentEvent,
    tools::{
        AnyAgentTool, DocumentReader, DraftStore, MemoryForFileTool, MessageTool, PendingReceipt,
        ProposePatchTool, ReadFileTool, SpawnAgentTool, ToolCallContext, ToolReply, ToolSet,
    },
};
use anyhow::{Context, Result};
use futures_util::future::BoxFuture;
use protocol::{Actor, Permission};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::HashSet;
use tokio::sync::{mpsc, oneshot};

#[derive(Debug)]
pub struct Task {
    pub run_id: protocol::RunId,
    pub file_id: protocol::DocumentId,
    pub turns: usize,
    pub tools: usize,
    pub peers: Vec<String>,
    pub subagents: Vec<String>,
}

impl Task {
    pub(super) fn visible_file(&self, actor: &Actor) -> Option<protocol::DocumentId> {
        (actor.grants.allow_read_file || actor.grants.allow_read_context).then_some(self.file_id)
    }

    pub(super) fn metadata(&self, actor: &Actor) -> Value {
        let mut value = json!({"limits":{"max_model_calls":self.turns,"max_tool_calls":self.tools},
            "peers":self.peers,"subagents":self.subagents});
        if let Some(file_id) = self.visible_file(actor) {
            value["file_id"] = json!(file_id);
        }
        value
    }
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Call {
    pub call_id: String,
    pub name: String,
    pub arguments: Value,
}

impl Call {
    pub(super) fn valid_batch(calls: &[Self]) -> bool {
        let mut ids = HashSet::new();
        !calls.is_empty()
            && calls.iter().all(|call| {
                !call.call_id.is_empty() && call.call_id.len() <= 256 && ids.insert(&call.call_id)
            })
    }
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct FileInput {
    pub file_id: String,
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Patch {
    pub read_receipt: String,
    pub text: String,
    pub reason: String,
}

#[derive(Debug)]
pub enum TaskToolInput {
    Coordinate {
        actor: String,
        prompt: String,
        name: Option<String>,
    },
    Read(String),
    Memory(String),
    Propose(Patch),
    Invalid,
    Forbidden,
}

#[derive(Clone)]
pub(super) struct TaskWorkspace {
    events: mpsc::Sender<AgentEvent>,
}

// Registration order is part of the provider request. A capability is bound
// once per submission, before the model can supply names or arguments.
pub(super) fn tools(
    task: &Task,
    actor: &Actor,
    events: mpsc::Sender<AgentEvent>,
) -> Result<ToolSet> {
    let workspace = TaskWorkspace::new(events);
    let mut tools = ToolSet::new(task.tools, task.turns);
    tools.add(
        ReadFileTool(workspace.clone()),
        actor.grants.enabled(Permission::ReadFile),
    )?;
    tools.add(
        MemoryForFileTool(workspace.clone()),
        actor.grants.enabled(Permission::ReadContext),
    )?;
    tools.add(
        ProposePatchTool(workspace.clone()),
        actor.grants.enabled(Permission::ProposeEdit),
    )?;
    tools.add(
        MessageTool(AgentCoordinator::new(workspace.clone(), &task.peers)),
        !task.peers.is_empty(),
    )?;
    tools.add(
        SpawnAgentTool(AgentCoordinator::new(workspace.clone(), &task.subagents)),
        !task.subagents.is_empty(),
    )?;
    tools.on_denial(workspace);
    Ok(tools)
}

impl TaskWorkspace {
    pub(super) fn new(events: mpsc::Sender<AgentEvent>) -> Self {
        Self { events }
    }

    pub(super) async fn submit(
        &self,
        context: ToolCallContext,
        input: serde_json::Result<TaskToolInput>,
    ) -> Result<PendingReceipt> {
        let (reply, receiver) = oneshot::channel();
        self.events
            .send(AgentEvent::Invoke {
                call: context.call,
                input: input.unwrap_or(TaskToolInput::Invalid),
                turn: context.turn,
                reply,
            })
            .await
            .context("owner disconnected")?;
        Ok(receiver)
    }
}

// Only the owner can issue a denial receipt or return a previous one. Never
// decode a withheld call into an operation that could gain authority on replay.
impl AnyAgentTool for TaskWorkspace {
    fn invoke(&self, context: ToolCallContext) -> BoxFuture<'_, Result<ToolReply>> {
        Box::pin(async move {
            self.submit(context, Ok(TaskToolInput::Forbidden))
                .await
                .map(ToolReply::Pending)
        })
    }
}

impl DocumentReader for TaskWorkspace {
    type Input = FileInput;
    type Output = PendingReceipt;
    const DESCRIPTION: &'static str =
        "Read the assigned file at its pinned frontiers. Keep receipt_id for drafting.";

    async fn read(
        &self,
        context: ToolCallContext,
        input: serde_json::Result<FileInput>,
    ) -> Result<PendingReceipt> {
        self.submit(context, input.map(|file| TaskToolInput::Read(file.file_id)))
            .await
    }
}

impl DraftStore for TaskWorkspace {
    type Input = Patch;
    type Output = PendingReceipt;
    const DESCRIPTION: &'static str =
        "Draft a full LF replacement for human review using an earlier read_file receipt.";

    async fn propose(
        &self,
        context: ToolCallContext,
        input: serde_json::Result<Patch>,
    ) -> Result<PendingReceipt> {
        self.submit(context, input.map(TaskToolInput::Propose))
            .await
    }
}

/// The owner rechecks these targets against the retained run and generation.
pub(super) struct AgentCoordinator {
    workspace: TaskWorkspace,
    targets: Vec<String>,
}

impl AgentCoordinator {
    pub(super) fn new(workspace: TaskWorkspace, targets: &[String]) -> Self {
        Self {
            workspace,
            targets: targets.to_vec(),
        }
    }

    pub(super) fn parameters<T: JsonSchema>(&self) -> Value {
        let mut schema = language_model::args_schema::<T>();
        schema["properties"]["actor_id"]["enum"] = json!(self.targets);
        schema
    }

    pub(super) async fn submit(
        &self,
        context: ToolCallContext,
        input: serde_json::Result<TaskToolInput>,
    ) -> Result<PendingReceipt> {
        self.workspace.submit(context, input).await
    }
}
