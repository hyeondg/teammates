use std::collections::{HashMap, HashSet};

use anyhow::{Context, Result, ensure};
use futures_util::StreamExt;
use futures_util::stream::FuturesUnordered;
use serde_json::{Value, json};

use crate::{Call, ToolCallContext, ToolReply, ToolSet};

/// Reserve a complete round atomically. An admitted batch consumes capacity
/// even if dropped before dispatch or cancelled while waiting for receipts.
pub trait BatchBudget {
    fn reserve_batch(&mut self, round: usize, count: usize) -> Result<()>;
}

#[derive(Debug, PartialEq, Eq)]
pub enum InvalidBatch {
    Name,
    Id,
}

impl std::fmt::Display for InvalidBatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Name => "invalid_tool_call",
            Self::Id => "invalid_tool_id",
        })
    }
}
impl std::error::Error for InvalidBatch {}

/// The same immutable arguments are available for audit and later admission.
pub struct ValidatedCalls(Vec<Call>);

impl ValidatedCalls {
    pub fn new(calls: Vec<Call>) -> std::result::Result<Self, InvalidBatch> {
        if calls.iter().any(|call| call.name.is_empty()) {
            return Err(InvalidBatch::Name);
        }
        let mut ids = HashSet::new();
        if calls.is_empty()
            || calls.iter().any(|call| {
                call.call_id.is_empty() || call.call_id.len() > 256 || !ids.insert(&call.call_id)
            })
        {
            return Err(InvalidBatch::Id);
        }
        Ok(Self(calls))
    }

    pub fn as_slice(&self) -> &[Call] {
        &self.0
    }
}

/// Admission pins the exact bindings checked before reservation. Execution
/// consumes the batch, so an admitted call cannot be dispatched twice.
pub struct ToolBatch<'a, D> {
    tools: &'a ToolSet<D>,
    turn: usize,
    calls: Vec<Call>,
}

impl<D> ToolSet<D> {
    pub fn admit_native(
        &self,
        calls: ValidatedCalls,
        turn: usize,
        budget: &mut impl BatchBudget,
    ) -> Result<ToolBatch<'_, D>> {
        ensure!(
            calls
                .as_slice()
                .iter()
                .all(|call| call.arguments.is_object() && self.recognizes(&call.name)),
            InvalidBatch::Name
        );
        self.admit(calls, turn, budget)
    }

    /// Unknown external names still require owner-issued denial receipts.
    pub fn admit_acp(
        &self,
        calls: Vec<Call>,
        turn: usize,
        budget: &mut impl BatchBudget,
    ) -> Result<ToolBatch<'_, D>> {
        self.admit(ValidatedCalls::new(calls)?, turn, budget)
    }

    fn admit(
        &self,
        calls: ValidatedCalls,
        turn: usize,
        budget: &mut impl BatchBudget,
    ) -> Result<ToolBatch<'_, D>> {
        budget.reserve_batch(turn, calls.0.len())?;
        Ok(ToolBatch {
            tools: self,
            turn,
            calls: calls.0,
        })
    }
}

impl<D> ToolBatch<'_, D> {
    /// Submit every sibling before waiting for deferred receipts. A peer can
    /// depend on a later call. Return exactly one value per call in input order.
    pub async fn execute(self) -> Result<Vec<Value>> {
        let order: Vec<_> = self.calls.iter().map(|call| call.call_id.clone()).collect();
        let mut pending = FuturesUnordered::new();
        for call in self.calls {
            let id = call.call_id.clone();
            // Delegated operations complete inline. Task operations only submit
            // here since a peer may require a later sibling before it can reply.
            let reply = match self.tools.handler(&call.name) {
                Some(tool) => {
                    tool.invoke(ToolCallContext {
                        call,
                        turn: self.turn,
                    })
                    .await?
                }
                None => ToolReply::Ready(json!({"error":"permission_denied"})),
            };
            pending.push(async move { (id, reply.resolve().await) });
        }
        let mut results = HashMap::with_capacity(order.len());
        while let Some((id, reply)) = pending.next().await {
            results.insert(id, reply?);
        }
        order
            .into_iter()
            .map(|id| results.remove(&id).context("invalid_tool_results"))
            .collect()
    }
}
