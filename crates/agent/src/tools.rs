use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{Context, Result, ensure};
use futures_util::future::BoxFuture;
use rig::{completion::ToolDefinition, message::ToolName, tool::args_schema};
use schemars::JsonSchema;
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Value, json};
use tokio::sync::oneshot;

use crate::{Call, task::TaskWorkspace};
pub(super) use propose_patch_tool::DraftStore;
pub(super) use read_file_tool::DocumentReader;

macro_rules! tools {
    ($($module:ident :: $tool:ident $(<$capability:ty>)?),+ $(,)?) => {
        $(
            mod $module;
            pub(super) use $module::$tool;
        )+

        // A second tool with the same wire name makes its pattern unreachable.
        #[deny(unreachable_patterns)]
        fn built_in(name: &str) -> bool {
            matches!(name, $(<$tool $(<$capability>)? as AgentTool>::NAME)|+)
        }
    };
}

tools! {
    read_file_tool::ReadFileTool<TaskWorkspace>,
    memory_for_file_tool::MemoryForFileTool,
    propose_patch_tool::ProposePatchTool<TaskWorkspace>,
    message_tool::MessageTool,
    spawn_agent_tool::SpawnAgentTool,
}

/// Preserve the provider's arguments for receipt fingerprints. Even a malformed
/// invocation has an identity and needs an owner-issued result in automation.
pub(super) struct ToolCallContext {
    pub call: Call,
    pub turn: usize,
}

pub(super) type PendingReceipt = oneshot::Receiver<Result<Value>>;

pub(super) enum ToolReply {
    Ready(Value),
    Pending(PendingReceipt),
}

impl From<Value> for ToolReply {
    fn from(value: Value) -> Self {
        Self::Ready(value)
    }
}

impl From<PendingReceipt> for ToolReply {
    fn from(receipt: PendingReceipt) -> Self {
        Self::Pending(receipt)
    }
}

impl ToolReply {
    async fn resolve(self) -> Result<Value> {
        match self {
            Self::Ready(value) => Ok(value),
            Self::Pending(receiver) => receiver.await.context("missing tool receipt")?,
        }
    }
}

pub(super) trait AgentTool: Send + Sync + 'static {
    type Input: DeserializeOwned + JsonSchema + Send;
    type Output: Into<ToolReply>;
    const NAME: &'static str;
    const DESCRIPTION: &'static str;

    fn parameters(&self) -> Value {
        args_schema::<Self::Input>()
    }

    fn run(
        &self,
        context: ToolCallContext,
        input: serde_json::Result<Self::Input>,
    ) -> impl Future<Output = Result<Self::Output>> + Send;
}

pub(super) trait AnyAgentTool: Send + Sync {
    fn invoke(&self, context: ToolCallContext) -> BoxFuture<'_, Result<ToolReply>>;
}

impl<T: AgentTool> AnyAgentTool for T {
    fn invoke(&self, context: ToolCallContext) -> BoxFuture<'_, Result<ToolReply>> {
        // Serde also accepts positional arrays for structs, which would bypass
        // the named fields in the advertised object schema.
        let input = if context.call.arguments.is_object() {
            T::Input::deserialize(&context.call.arguments)
        } else {
            Err(serde::de::Error::custom("expected an argument object"))
        };
        Box::pin(async move { self.run(context, input).await.map(Into::into) })
    }
}

/// Rig must recognize withheld names to keep authorized siblings in a mixed
/// batch. Only enabled handlers are retained, so a hidden tool cannot run.
pub(super) struct ToolSet {
    definitions: Vec<Arc<ToolDefinition>>,
    enabled: HashMap<&'static str, Box<dyn AnyAgentTool>>,
    denial: Option<Box<dyn AnyAgentTool>>,
    remaining: usize,
    last_turn: usize,
    max_turns: usize,
}

impl ToolSet {
    pub(super) fn new(budget: usize, max_turns: usize) -> Self {
        Self {
            definitions: Vec::new(),
            enabled: HashMap::new(),
            denial: None,
            remaining: budget,
            last_turn: 0,
            max_turns,
        }
    }

    pub(super) fn add<T: AgentTool>(&mut self, tool: T, enabled: bool) -> Result<()> {
        ensure!(built_in(T::NAME), "unregistered tool: {}", T::NAME);
        ensure!(!self.recognizes(T::NAME), "duplicate tool: {}", T::NAME);
        let definition = ToolDefinition::new(
            ToolName::new(T::NAME).context("invalid_tool")?,
            T::DESCRIPTION,
            tool.parameters(),
        );
        self.definitions.push(Arc::new(definition));
        if enabled {
            self.enabled.insert(T::NAME, Box::new(tool));
        }
        Ok(())
    }

    pub(super) fn definitions(&self) -> Vec<Arc<ToolDefinition>> {
        self.definitions.clone()
    }

    pub(super) fn advertised(&self, name: &str) -> bool {
        self.enabled.contains_key(name)
    }

    pub(super) fn recognizes(&self, name: &str) -> bool {
        self.definitions
            .iter()
            .any(|tool| tool.name.as_str() == name)
    }

    pub(super) fn last_turn(&self) -> usize {
        self.last_turn
    }

    pub(super) fn on_denial(&mut self, handler: impl AnyAgentTool + 'static) {
        self.denial = Some(Box::new(handler));
    }

    pub(super) async fn invoke_batch(
        &mut self,
        calls: Vec<Call>,
        turn: usize,
    ) -> Result<Vec<Value>> {
        ensure!(Call::valid_batch(&calls), "invalid tool calls");
        ensure!(
            self.last_turn < turn && turn <= self.max_turns,
            "budget_exceeded"
        );
        self.remaining = self
            .remaining
            .checked_sub(calls.len())
            .context("budget_exceeded")?;
        self.last_turn = turn;

        // A peer may wait for a sibling. Submit all task requests before waiting
        // for receipts. Delegated callbacks complete inline in submission order.
        let mut replies = Vec::with_capacity(calls.len());
        for call in calls {
            let handler = self
                .enabled
                .get(call.name.as_str())
                .or(self.denial.as_ref());
            let reply = match handler {
                Some(tool) => tool.invoke(ToolCallContext { call, turn }).await?,
                None => ToolReply::Ready(json!({"error":"permission_denied"})),
            };
            replies.push(reply);
        }
        let mut results = Vec::with_capacity(replies.len());
        for reply in replies {
            results.push(reply.resolve().await?);
        }
        Ok(results)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{AgentEvent, Task, TaskToolInput, task};
    use futures_util::FutureExt;
    use protocol::{Actor, Grants, RandomId};
    use tokio::sync::mpsc;

    fn task() -> Task {
        Task {
            run_id: protocol::RunId::random(),
            file_id: protocol::DocumentId::random(),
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
        let tools = task::tools(&task, &actor, events.clone())?;
        let definitions = tools.definitions();
        assert_eq!(
            definitions
                .iter()
                .map(|tool| tool.name.as_str())
                .collect::<Vec<_>>(),
            [
                "read_file",
                "memory_for_file",
                "propose_patch",
                "message",
                "spawn_agent"
            ]
        );
        assert!(
            definitions
                .iter()
                .all(|tool| !tools.advertised(tool.name.as_str()))
        );
        assert!(task.metadata(&actor).get("file_id").is_none());

        task.peers.push("auditor".into());
        task.subagents.push("writer".into());
        let actor = actor.with_grants(Grants {
            allow_read_context: true,
            ..Grants::default()
        });
        let tools = task::tools(&task, &actor, events)?;
        assert_eq!(task.metadata(&actor)["file_id"], json!(task.file_id));
        let advertised = tools
            .definitions()
            .into_iter()
            .filter(|tool| tools.advertised(tool.name.as_str()))
            .collect::<Vec<_>>();
        let [memory, message, spawn] = advertised.as_slice() else {
            anyhow::bail!("expected only memory, peer and delegation access");
        };
        assert_eq!(memory.name.as_str(), "memory_for_file");
        assert_eq!(
            message.parameters["properties"]["actor_id"]["enum"],
            json!(["auditor"])
        );
        assert_eq!(
            spawn.parameters["properties"]["actor_id"]["enum"],
            json!(["writer"])
        );
        assert_eq!(spawn.parameters["properties"]["name"]["maxLength"], 256);
        assert_eq!(spawn.parameters["required"], json!(["actor_id", "task"]));
        for tool in definitions {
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
        let mut tools = task::tools(&task(), &actor, events)?;
        let read = |id| call(id, "read_file", json!({"file_id":"file"}));
        for (turn, batch) in [
            (0, vec![read("first")]),
            (4, vec![read("future")]),
            (1, vec![read("a"), read("a")]),
            (1, vec![read("a"), read("b"), read("c")]),
        ] {
            assert!(
                tools
                    .invoke_batch(batch, turn)
                    .now_or_never()
                    .context("preflight waited for a receipt")?
                    .is_err()
            );
            assert!(receiver.is_empty());
        }
        let invalid = json!({"file_id":"file","path":"extra"});
        let result =
            tools.invoke_batch(vec![read("a"), call("b", "read_file", invalid.clone())], 1);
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
        assert_eq!(file, "file");
        assert_eq!(call.arguments, invalid);
        ensure!(second.send(Ok(json!("B"))).is_ok());
        ensure!(first.send(Ok(json!("A"))).is_ok());
        assert_eq!(result.await?, [json!("A"), json!("B")]);
        Ok(())
    }

    #[tokio::test]
    async fn positional_arguments_are_audited_but_never_become_a_read() -> Result<()> {
        let (events, mut receiver) = mpsc::channel(1);
        let actor = Actor::agent("owner", "review", None).with_grants(Grants {
            allow_read_file: true,
            ..Grants::default()
        });
        let mut tools = task::tools(&task(), &actor, events)?;
        let arguments = json!(["file"]);
        let result = tools.invoke_batch(vec![call("a", "read_file", arguments.clone())], 1);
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
    async fn withheld_tools_cannot_be_replaced_and_never_decode_as_operations() -> Result<()> {
        let (events, mut receiver) = mpsc::channel(2);
        let actor = Actor::agent("owner", "review", None);
        let mut tools = task::tools(&task(), &actor, events.clone())?;
        assert!(
            tools
                .add(ReadFileTool(TaskWorkspace::new(events)), true)
                .is_err()
        );
        assert!(!tools.advertised("read_file"));
        let calls = vec![
            call("read", "read_file", json!({"file_id":"file"})),
            call("other", "unknown", json!({})),
        ];
        let result = tools.invoke_batch(calls, 1);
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
