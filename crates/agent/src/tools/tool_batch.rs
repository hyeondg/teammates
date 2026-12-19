use crate::{
  Call,
  execution::ExecutionError,
  tools::{ToolCallContext, ToolReply, ToolSet},
  turn_budget::TurnBudget,
};
use anyhow::{Context, Result, ensure};
use futures_util::{StreamExt, stream::FuturesUnordered};
use rig::{
  completion::CompletionResponse,
  message::{Message, ToolCall, ToolResultContent},
};
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};

fn validate(calls: &[Call]) -> Result<()> {
  ensure!(
    calls.iter().all(|call| !call.name.is_empty()),
    ExecutionError::InvalidToolCall
  );
  let mut ids = HashSet::new();
  ensure!(
    !calls.is_empty()
      && calls.iter().all(|call| {
        !call.call_id.is_empty() && call.call_id.len() <= 256 && ids.insert(&call.call_id)
      }),
    ExecutionError::InvalidToolId
  );
  Ok(())
}

fn provider_id(call: &ToolCall) -> Result<&str> {
  // Rig also mints local IDs for missing or repeated provider IDs.
  Ok(
    call
      .id
      .provider()
      .context(ExecutionError::InvalidToolId)?
      .as_str(),
  )
}

/// The audit and dispatch use the same arguments. Preserve Rig's original
/// identity and provider metadata separately for the continuation.
pub(crate) struct NativeCalls {
  originals: Vec<ToolCall>,
  calls: Vec<Call>,
}

impl NativeCalls {
  pub fn parse(response: &CompletionResponse) -> Result<Self> {
    let mut originals = Vec::new();
    let mut calls = Vec::new();
    for call in response.tool_calls() {
      let id = provider_id(call)?;
      let arguments = call.function.arguments_value();
      ensure!(
        call.function.invalid_arguments.is_none() && arguments.is_object(),
        ExecutionError::InvalidToolCall
      );
      calls.push(Call {
        call_id: id.to_owned(),
        name: call.function.name.as_str().to_owned(),
        arguments,
      });
      originals.push(call.clone());
    }
    if !calls.is_empty() {
      validate(&calls)?;
    }
    Ok(Self { originals, calls })
  }

  pub fn as_slice(&self) -> &[Call] {
    &self.calls
  }
}

/// Only admission can construct a batch. It borrows the exact bindings checked
/// before reservation and consumes its dispatch right even on cancellation.
pub(crate) struct ToolBatch<'a, T> {
  tools: &'a ToolSet,
  turn: usize,
  calls: Vec<Call>,
  order: Vec<T>,
}

impl ToolSet {
  pub fn admit_native(
    &self,
    native: NativeCalls,
    turn: usize,
    budget: &mut TurnBudget,
  ) -> Result<ToolBatch<'_, ToolCall>> {
    ensure!(
      !native.calls.is_empty() && native.calls.iter().all(|call| self.recognizes(&call.name)),
      "invalid_tool_call"
    );
    budget.reserve_batch(turn, native.calls.len())?;
    Ok(ToolBatch {
      tools: self,
      turn,
      calls: native.calls,
      order: native.originals,
    })
  }

  pub fn admit_acp(
    &self,
    calls: Vec<Call>,
    turn: usize,
    budget: &mut TurnBudget,
  ) -> Result<ToolBatch<'_, String>> {
    // The external batch contract requires owner denials for unknown names.
    validate(&calls)?;
    let order = calls.iter().map(|call| call.call_id.clone()).collect();
    budget.reserve_batch(turn, calls.len())?;
    Ok(ToolBatch {
      tools: self,
      turn,
      calls,
      order,
    })
  }
}

impl<T> ToolBatch<'_, T> {
  async fn dispatch(self) -> Result<(Vec<T>, HashMap<String, Value>)> {
    let mut pending = FuturesUnordered::new();
    for call in self.calls {
      let id = call.call_id.clone();
      // Delegated operations complete inline. Task operations only submit
      // here since a peer may require a later sibling before it can reply.
      let reply = match self.tools.handler(&call.name) {
        Some(tool) => {
          tool
            .invoke(ToolCallContext {
              call,
              turn: self.turn,
            })
            .await?
        }
        None => ToolReply::Ready(json!({"error":"permission_denied"})),
      };
      pending.push(async move { (id, reply.resolve().await) });
    }
    let mut results = HashMap::with_capacity(self.order.len());
    while let Some((id, reply)) = pending.next().await {
      results.insert(id, reply?);
    }
    Ok((self.order, results))
  }
}

impl ToolBatch<'_, ToolCall> {
  pub async fn execute(self) -> Result<Message> {
    let (order, mut results) = self.dispatch().await?;
    let mut content = Vec::with_capacity(order.len());
    for call in order {
      let value = results
        .remove(provider_id(&call)?)
        .context("invalid_tool_results")?;
      content.push(call.result(vec![ToolResultContent::text(value.to_string())]));
    }
    Ok(Message::tool_results(content))
  }
}

impl ToolBatch<'_, String> {
  pub async fn execute(self) -> Result<Vec<Value>> {
    let (order, mut results) = self.dispatch().await?;
    order
      .into_iter()
      .map(|id| results.remove(&id).context("invalid_tool_results"))
      .collect()
  }
}
