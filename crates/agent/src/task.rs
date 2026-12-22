use std::sync::Arc;

use acp_tool::{
    AgentCoordinator, AnyAgentTool, ContextReader, Coordination, DocumentReader, DraftStore,
    MemoryForFileTool, MessageTool, PendingReceipt, ProposePatchTool, ReadFileTool, SpawnAgentTool,
    ToolCallContext, ToolRegistry, ToolReply,
};
use anyhow::{Context, Result};
use futures_util::future::BoxFuture;
use protocol::{Actor, Permission};
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::{mpsc, oneshot};

use crate::AgentEvent;
use crate::native_tools::RigSchema;
use crate::thread_environment::ThreadEnvironment;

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
                version: protocol::Version::new(
                    protocol::ThreadId::random(),
                    protocol::Frontiers::new(),
                ),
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

pub(super) struct TaskWorkspace {
    file: protocol::DocumentId,
    events: mpsc::Sender<AgentEvent>,
}

impl TaskWorkspace {
    fn new(file: protocol::DocumentId, events: mpsc::Sender<AgentEvent>) -> Self {
        Self { file, events }
    }

    pub(super) fn bind(
        task: &Task,
        actor: &Actor,
        events: mpsc::Sender<AgentEvent>,
    ) -> Result<ThreadEnvironment> {
        let workspace = Arc::new(Self::new(task.source.pin.uuid, events.clone()));
        let mut tools = ToolRegistry::<RigSchema>::default();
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
            tools.freeze(Some(workspace)),
            Arc::new(events),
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
        self.events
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
        self.submit(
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
        self.submit(context, input.map(TaskToolInput::Propose))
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
        self.submit(
            context,
            input.map(|file| TaskToolInput::Memory(file.document_id)),
        )
        .await
    }
}

/// Each instance pins only the destinations for one coordination operation.
struct TaskCoordinator {
    workspace: Arc<TaskWorkspace>,
    targets: Vec<String>,
}

impl TaskCoordinator {
    fn new(workspace: Arc<TaskWorkspace>, targets: &[String]) -> Self {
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

#[cfg(test)]
mod tests {
    use acp_tool::Call;
    use anyhow::{Result, ensure};
    use protocol::{Actor, Grants, RandomId};
    use serde_json::{Value, json};
    use tokio::sync::mpsc;

    use crate::task::TaskWorkspace;
    use crate::{AgentEvent, Task, TaskToolInput};

    fn task() -> Task {
        Task {
            run_id: protocol::RunId::random(),
            source: crate::TaskSource::fixture(protocol::DocumentId::random(), "file.rs", b"test"),
            turns: 3,
            tools: 2,
            peers: vec![],
            subagents: vec![],
        }
    }

    fn call(id: &str, name: &str, arguments: Value) -> Call {
        Call {
            call_id: id.into(),
            name: name.into(),
            arguments,
        }
    }

    #[test]
    fn grants_filter_provider_schemas_and_assigned_file() -> Result<()> {
        let mut task = task();
        let actor = Actor::agent("owner", "review", None);
        let (events, _receiver) = mpsc::channel(1);
        let tools = TaskWorkspace::bind(&task, &actor, events.clone())?.tools;
        assert_eq!(tools.definitions().count(), 0);
        assert!(
            [
                "read_file",
                "memory_for_file",
                "propose_patch",
                "message",
                "spawn_agent"
            ]
            .iter()
            .all(|name| tools.recognizes(name))
        );
        assert!(task.metadata(&actor).get("document_id").is_none());

        task.peers.push("auditor".into());
        task.subagents.push("writer".into());
        let actor = actor.with_grants(Grants {
            allow_read_context: true,
            ..Grants::default()
        });
        let tools = TaskWorkspace::bind(&task, &actor, events)?.tools;
        assert_eq!(
            task.metadata(&actor)["document_id"],
            json!(task.source.pin.uuid)
        );
        task.peers.clear();
        task.subagents.clear();
        let advertised = tools.definitions().collect::<Vec<_>>();
        let [memory, message, spawn] = advertised.as_slice() else {
            anyhow::bail!("expected only memory, peer and delegation access");
        };
        assert_eq!(memory.name.as_str(), "memory_for_file");
        assert_eq!(
            message.parameters["properties"]["profile_key"]["enum"],
            json!(["auditor"])
        );
        assert_eq!(
            spawn.parameters["properties"]["profile_key"]["enum"],
            json!(["writer"])
        );
        assert_eq!(spawn.parameters["properties"]["name"]["maxLength"], 256);
        assert_eq!(spawn.parameters["required"], json!(["profile_key", "task"]));
        for tool in advertised {
            assert_eq!(tool.parameters["additionalProperties"], false);
            assert!(tool.parameters.get("$schema").is_none());
        }
        Ok(())
    }

    #[tokio::test]
    async fn invalid_batches_have_no_effect_and_do_not_consume_turns_or_capacity() -> Result<()> {
        let (events, mut receiver) = mpsc::channel(2);
        let actor = Actor::agent("owner", "review", None).with_grants(Grants {
            allow_read_file: true,
            ..Grants::default()
        });
        let task = task();
        let tools = TaskWorkspace::bind(&task, &actor, events)?.tools;
        let mut budget = crate::turn_budget::TurnBudget::new(task.turns, task.tools);
        let read = |id: &str| call(id, "read_file", json!({"document_id":task.source.pin.uuid}));
        for (turn, batch) in [
            (1, vec![]),
            (1, vec![read("a"), read("")]),
            (1, vec![read("a"), read(&"x".repeat(257))]),
            (1, vec![read("a"), call("b", "", json!({}))]),
            (0, vec![read("first")]),
            (4, vec![read("future")]),
            (1, vec![read("a"), read("a")]),
            (1, vec![read("a"), read("b"), read("c")]),
        ] {
            assert!(tools.admit_acp(batch, turn, &mut budget).is_err());
            assert_eq!(budget.last_batch(), 0);
            assert!(receiver.is_empty());
        }
        let invalid = json!({"document_id":"file","path":"extra"});
        let result = tools
            .admit_acp(
                vec![read("a"), call("b", "read_file", invalid.clone())],
                1,
                &mut budget,
            )?
            .execute();
        tokio::pin!(result);
        assert!(futures_util::poll!(result.as_mut()).is_pending());
        let AgentEvent::Invoke {
            input: TaskToolInput::Read(file),
            reply: first,
            ..
        } = receiver.try_recv()?
        else {
            anyhow::bail!("expected a typed read");
        };
        let AgentEvent::Invoke {
            call,
            input: TaskToolInput::Invalid,
            reply: second,
            ..
        } = receiver.try_recv()?
        else {
            anyhow::bail!("invalid arguments must still reach the receipt owner");
        };
        assert_eq!(file, task.source.pin.uuid.to_string());
        assert_eq!(call.arguments, invalid);
        ensure!(second.send(Ok(json!("B"))).is_ok());
        ensure!(first.send(Ok(json!("A"))).is_ok());
        assert_eq!(result.await?, [json!("A"), json!("B")]);
        Ok(())
    }

    #[tokio::test]
    async fn peer_can_wait_for_a_sibling_on_a_single_slot_owner_channel() -> Result<()> {
        let (events, mut owner) = mpsc::channel(1);
        let mut task = task();
        task.peers = vec!["first".into(), "second".into()];
        let tools =
            TaskWorkspace::bind(&task, &Actor::agent("owner", "review", None), events)?.tools;
        let mut budget = crate::turn_budget::TurnBudget::new(task.turns, task.tools);
        let ask = |id: &str| call(id, "message", json!({"profile_key":id,"question":"Review"}));
        let batch = tools.admit_acp(vec![ask("first"), ask("second")], 1, &mut budget)?;
        let execution = batch.execute();
        tokio::pin!(execution);
        assert!(futures_util::poll!(execution.as_mut()).is_pending());
        let AgentEvent::Invoke {
            input: TaskToolInput::Coordinate { actor, .. },
            reply: first,
            ..
        } = owner.try_recv()?
        else {
            anyhow::bail!("missing first peer")
        };
        assert_eq!(actor, "first");
        assert!(futures_util::poll!(execution.as_mut()).is_pending());
        let AgentEvent::Invoke {
            input: TaskToolInput::Coordinate { actor, .. },
            reply: second,
            ..
        } = owner.try_recv()?
        else {
            anyhow::bail!("first peer blocked sibling submission")
        };
        assert_eq!(actor, "second");
        ensure!(second.send(Ok(json!("evidence"))).is_ok());
        assert!(futures_util::poll!(execution.as_mut()).is_pending());
        ensure!(first.send(Ok(json!("review"))).is_ok());
        assert_eq!(execution.await?, [json!("review"), json!("evidence")]);
        assert!(tools.admit_acp(vec![ask("third")], 2, &mut budget).is_err());
        assert_eq!(budget.last_batch(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn assigned_file_and_coordination_lists_cannot_be_substituted() -> Result<()> {
        let mut task = task();
        task.peers = vec!["peer".into()];
        task.subagents = vec!["child".into()];
        let actor = Actor::agent("owner", "review", None).with_grants(Grants {
            allow_read_file: true,
            allow_read_context: true,
            ..Grants::default()
        });
        let (tx, mut owner) = mpsc::channel(4);
        let environment = TaskWorkspace::bind(&task, &actor, tx)?;
        let outside = protocol::DocumentId::random();
        let calls = vec![
            call("a", "read_file", json!({"document_id":outside})),
            call("b", "memory_for_file", json!({"document_id":outside})),
            call(
                "c",
                "message",
                json!({"profile_key":"child","question":"Review"}),
            ),
            call(
                "d",
                "spawn_agent",
                json!({"profile_key":"peer","task":"Review"}),
            ),
        ];
        let mut budget = crate::turn_budget::TurnBudget::new(1, 4);
        let execution = environment
            .tools
            .admit_acp(calls, 1, &mut budget)?
            .execute();
        tokio::pin!(execution);
        assert!(futures_util::poll!(execution.as_mut()).is_pending());
        for id in ["a", "b", "c", "d"] {
            let AgentEvent::Invoke {
                call,
                input: TaskToolInput::Forbidden,
                reply,
                ..
            } = owner.try_recv()?
            else {
                anyhow::bail!("out-of-scope operation escaped")
            };
            assert_eq!(call.call_id, id);
            ensure!(reply.send(Ok(json!({"error":"permission_denied"}))).is_ok());
        }
        assert_eq!(execution.await?.len(), 4);
        Ok(())
    }

    #[tokio::test]
    async fn positional_arguments_are_audited_but_never_become_a_read() -> Result<()> {
        let (events, mut receiver) = mpsc::channel(1);
        let actor = Actor::agent("owner", "review", None).with_grants(Grants {
            allow_read_file: true,
            ..Grants::default()
        });
        let tools = TaskWorkspace::bind(&task(), &actor, events)?.tools;
        let mut budget = crate::turn_budget::TurnBudget::new(task().turns, task().tools);
        let arguments = json!(["file"]);
        let result = tools
            .admit_acp(
                vec![call("a", "read_file", arguments.clone())],
                1,
                &mut budget,
            )?
            .execute();
        tokio::pin!(result);
        assert!(futures_util::poll!(result.as_mut()).is_pending());
        let AgentEvent::Invoke {
            call,
            input: TaskToolInput::Invalid,
            reply,
            ..
        } = receiver.try_recv()?
        else {
            anyhow::bail!("positional arguments must be rejected");
        };
        assert_eq!(call.arguments, arguments);
        let denial = json!({"error":"invalid_arguments"});
        ensure!(reply.send(Ok(denial.clone())).is_ok());
        assert_eq!(result.await?, [denial]);
        Ok(())
    }

    #[tokio::test]
    async fn withheld_and_unknown_acp_calls_never_decode_as_operations() -> Result<()> {
        let (events, mut receiver) = mpsc::channel(2);
        let actor = Actor::agent("owner", "review", None);
        let tools = TaskWorkspace::bind(&task(), &actor, events)?.tools;
        let mut budget = crate::turn_budget::TurnBudget::new(task().turns, task().tools);
        assert!(
            [
                "read_file",
                "memory_for_file",
                "propose_patch",
                "message",
                "spawn_agent"
            ]
            .iter()
            .all(|name| tools.recognizes(name))
        );
        assert_eq!(tools.definitions().count(), 0);
        let calls = vec![
            call("read", "read_file", json!({"document_id":"file"})),
            call("other", "unknown", json!({})),
        ];
        let result = tools.admit_acp(calls, 1, &mut budget)?.execute();
        tokio::pin!(result);
        assert!(futures_util::poll!(result.as_mut()).is_pending());
        for id in ["read", "other"] {
            let AgentEvent::Invoke {
                call,
                input: TaskToolInput::Forbidden,
                reply,
                ..
            } = receiver.try_recv()?
            else {
                anyhow::bail!("only a denial may be issued");
            };
            assert_eq!(call.call_id, id);
            ensure!(reply.send(Ok(json!({"error":"permission_denied"}))).is_ok());
        }
        assert_eq!(result.await?.len(), 2);
        Ok(())
    }
}
