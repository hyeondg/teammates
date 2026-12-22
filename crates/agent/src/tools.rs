mod tool_batch;

use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{Context, Result, ensure};
use futures_util::future::BoxFuture;
use rig::{completion::ToolDefinition, message::ToolName, tool::args_schema};
use schemars::JsonSchema;
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::Value;
use tokio::sync::oneshot;

use crate::Call;
pub(super) use tool_batch::NativeCalls;

macro_rules! tools {
    ($($module:ident :: $tool:ident),+ $(,)?) => {
        $(
            mod $module;
            pub(super) use $module::$tool;
        )+

        const ORDER: &[&str] = &[$($module::WIRE_NAME),+];

        // A second tool with the same wire name makes its pattern unreachable.
        #[deny(unreachable_patterns)]
        fn built_in(name: &str) -> bool {
            matches!(name, $($module::WIRE_NAME)|+)
        }
    };
}

tools! {
    read_file_tool::ReadFileTool,
    memory_for_file_tool::MemoryForFileTool,
    propose_patch_tool::ProposePatchTool,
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

/// The static catalogue fixes order. Schema parameters and capabilities
/// belong to one submission and may differ even for adjacent queue entries.
#[derive(Default)]
pub(super) struct ToolRegistry {
  definitions: Vec<Arc<ToolDefinition>>,
  bindings: HashMap<&'static str, Option<Box<dyn AnyAgentTool>>>,
}

impl ToolRegistry {
  pub fn register<T: AgentTool>(&mut self, tool: T, enabled: bool) -> Result<()> {
    ensure!(built_in(T::NAME), "unregistered tool: {}", T::NAME);
    ensure!(
      !self.bindings.contains_key(T::NAME),
      "duplicate tool: {}",
      T::NAME
    );
    let handler = if enabled {
      let name = ToolName::new(T::NAME).context("invalid_tool")?;
      self.definitions.push(Arc::new(ToolDefinition::new(
        name,
        T::DESCRIPTION,
        tool.parameters(),
      )));
      Some(Box::new(tool) as Box<dyn AnyAgentTool>)
    } else {
      None
    };
    self.bindings.insert(T::NAME, handler);
    Ok(())
  }

  pub fn freeze(mut self, denial: Option<Box<dyn AnyAgentTool>>) -> ToolSet {
    self
      .definitions
      .sort_by_key(|tool| ORDER.iter().position(|name| *name == tool.name.as_str()));
    ToolSet {
      definitions: self.definitions,
      bindings: self.bindings,
      denial,
    }
  }
}

/// A withheld name has a binding but no handler or advertised definition.
/// No caller can replace a binding once the turn starts.
pub(super) struct ToolSet {
  definitions: Vec<Arc<ToolDefinition>>,
  bindings: HashMap<&'static str, Option<Box<dyn AnyAgentTool>>>,
  denial: Option<Box<dyn AnyAgentTool>>,
}

impl ToolSet {
  pub fn definitions(&self) -> impl Iterator<Item = Arc<ToolDefinition>> + '_ {
    self.definitions.iter().cloned()
  }

  fn recognizes(&self, name: &str) -> bool {
    self.bindings.contains_key(name)
  }

  fn handler(&self, name: &str) -> Option<&dyn AnyAgentTool> {
    self
      .bindings
      .get(name)
      .and_then(Option::as_deref)
      .or(self.denial.as_deref())
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use crate::task::TaskWorkspace;
  use crate::{AgentEvent, Task, TaskToolInput};
  use protocol::{Actor, Grants, RandomId};
  use serde_json::json;
  use tokio::sync::mpsc;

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
    assert!(ORDER.iter().all(|name| tools.recognizes(name)));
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

  #[test]
  fn catalogue_order_survives_reverse_binding_and_repeated_projection() -> Result<()> {
    let (events, _) = mpsc::channel(1);
    let workspace = TaskWorkspace::new(task().source.pin.uuid, events);
    let mut registry = ToolRegistry::default();
    registry.register(ProposePatchTool(workspace.clone()), true)?;
    registry.register(MemoryForFileTool(workspace.clone()), false)?;
    assert!(
      registry
        .register(MemoryForFileTool(workspace.clone()), true)
        .is_err()
    );
    registry.register(ReadFileTool(workspace), true)?;
    let tools = registry.freeze(None);
    let definitions = tools.definitions().collect::<Vec<_>>();
    assert_eq!(
      definitions
        .iter()
        .map(|tool| tool.name.as_str())
        .collect::<Vec<_>>(),
      ["read_file", "propose_patch"]
    );
    assert!(
      tools
        .definitions()
        .zip(&definitions)
        .all(|(a, b)| Arc::ptr_eq(&a, b))
    );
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
    let tools = TaskWorkspace::bind(&task, &Actor::agent("owner", "review", None), events)?.tools;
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
    assert!(tools.recognizes("read_file"));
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
