use crate::{
  AgentEvent,
  thread_environment::{
    AgentCoordinator, ContextReader, Coordination, DocumentReader, DraftStore, ThreadEnvironment,
  },
  tools::{
    AnyAgentTool, MemoryForFileTool, MessageTool, PendingReceipt, ProposePatchTool, ReadFileTool,
    SpawnAgentTool, ToolCallContext, ToolRegistry, ToolReply,
  },
};
use anyhow::{Context, Result};
use futures_util::future::BoxFuture;
use protocol::{Actor, Permission};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::{mpsc, oneshot};

/// Owner-projected metadata only. Text is available through an authorized read
/// of the capture bound to the run. This type is never serialized into prompts.
#[derive(Debug)]
pub struct TaskSource {
  pub pin: protocol::Identifier<protocol::DocumentId>,
  pub path: protocol::ProjectPath,
  pub content_hash: protocol::ContentHash,
}

#[cfg(test)]
impl TaskSource {
  pub(crate) fn fixture(id: protocol::DocumentId, path: &str, bytes: &[u8]) -> Self {
    use protocol::RandomId;
    Self {
      pin: protocol::Identifier {
        uuid: id,
        version: protocol::Version::new(protocol::ThreadId::random(), protocol::Frontiers::new()),
      },
      path: path.to_owned().try_into().expect("valid fixture path"),
      content_hash: protocol::ContentHash::digest(bytes),
    }
  }
}

#[derive(Debug)]
pub struct Task {
  pub run_id: protocol::RunId,
  pub source: TaskSource,
  pub turns: usize,
  pub tools: usize,
  pub peers: Vec<String>,
  pub subagents: Vec<String>,
}

impl Task {
  pub(super) fn visible_file(&self, actor: &Actor) -> Option<protocol::DocumentId> {
    (actor.grants.allow_read_file || actor.grants.allow_read_context)
      .then_some(self.source.pin.uuid)
  }

  pub(super) fn metadata(&self, actor: &Actor) -> Value {
    let mut value = json!({"limits":{"max_model_calls":self.turns,"max_tool_calls":self.tools},
            "peers":self.peers,"subagents":self.subagents});
    if let Some(document_id) = self.visible_file(actor) {
      value["document_id"] = json!(document_id);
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

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct FileInput {
  pub document_id: String,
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
  file: protocol::DocumentId,
  events: mpsc::Sender<AgentEvent>,
}

impl TaskWorkspace {
  pub(super) fn new(file: protocol::DocumentId, events: mpsc::Sender<AgentEvent>) -> Self {
    Self { file, events }
  }

  pub(super) fn bind(
    task: &Task,
    actor: &Actor,
    events: mpsc::Sender<AgentEvent>,
  ) -> Result<ThreadEnvironment> {
    let workspace = Self::new(task.source.pin.uuid, events.clone());
    let mut tools = ToolRegistry::default();
    tools.register(
      ReadFileTool(workspace.clone()),
      actor.grants.enabled(Permission::ReadFile),
    )?;
    tools.register(
      MemoryForFileTool(workspace.clone()),
      actor.grants.enabled(Permission::ReadContext),
    )?;
    tools.register(
      ProposePatchTool(workspace.clone()),
      actor.grants.enabled(Permission::ProposeEdit),
    )?;
    tools.register(
      MessageTool(TaskCoordinator::new(workspace.clone(), &task.peers)),
      !task.peers.is_empty(),
    )?;
    tools.register(
      SpawnAgentTool(TaskCoordinator::new(workspace.clone(), &task.subagents)),
      !task.subagents.is_empty(),
    )?;
    Ok(ThreadEnvironment::new(
      tools.freeze(Some(Box::new(workspace))),
      std::sync::Arc::new(events),
      None,
    ))
  }

  async fn submit(
    &self,
    context: ToolCallContext,
    input: serde_json::Result<TaskToolInput>,
  ) -> Result<PendingReceipt> {
    // The original call still reaches the owner for a denial receipt.
    let input = match input {
      Ok(TaskToolInput::Read(ref id) | TaskToolInput::Memory(ref id))
        if *id != self.file.to_string() =>
      {
        TaskToolInput::Forbidden
      }
      other => other.unwrap_or(TaskToolInput::Invalid),
    };
    let (reply, receiver) = oneshot::channel();
    self
      .events
      .send(AgentEvent::Invoke {
        call: context.call,
        input,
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
      self
        .submit(context, Ok(TaskToolInput::Forbidden))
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
    self
      .submit(
        context,
        input.map(|file| TaskToolInput::Read(file.document_id)),
      )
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
    self
      .submit(context, input.map(TaskToolInput::Propose))
      .await
  }
}

impl ContextReader for TaskWorkspace {
  type Input = FileInput;
  type Output = PendingReceipt;

  async fn memory(
    &self,
    context: ToolCallContext,
    input: serde_json::Result<FileInput>,
  ) -> Result<PendingReceipt> {
    self
      .submit(
        context,
        input.map(|file| TaskToolInput::Memory(file.document_id)),
      )
      .await
  }
}

/// Each instance pins only the destinations for one coordination operation.
struct TaskCoordinator {
  workspace: TaskWorkspace,
  targets: Vec<String>,
}

impl TaskCoordinator {
  fn new(workspace: TaskWorkspace, targets: &[String]) -> Self {
    Self {
      workspace,
      targets: targets.to_vec(),
    }
  }
}

impl AgentCoordinator for TaskCoordinator {
  type Output = PendingReceipt;

  fn targets(&self) -> &[String] {
    &self.targets
  }

  async fn coordinate(
    &self,
    context: ToolCallContext,
    input: serde_json::Result<Coordination>,
  ) -> Result<PendingReceipt> {
    let input = input.map(|request| {
      if !self.targets.contains(&request.actor) {
        return TaskToolInput::Forbidden;
      }
      TaskToolInput::Coordinate {
        actor: request.actor,
        prompt: request.prompt,
        name: request.name,
      }
    });
    self.workspace.submit(context, input).await
  }
}
