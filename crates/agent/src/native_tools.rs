//! Rig schema projection and continuation metadata stay at the provider boundary.
use acp_tool::{Call, InvalidBatch, ToolSchema, ToolSet, ValidatedCalls};
use anyhow::{Context, Result, ensure};
use rig::completion::{CompletionResponse, ToolDefinition};
use rig::message::{Message, ToolCall, ToolName, ToolResultContent};
use rig::tool::args_schema;
use schemars::JsonSchema;
use serde_json::Value;

use crate::execution::ExecutionError;
use crate::turn_budget::TurnBudget;

pub(super) struct RigSchema;
impl ToolSchema for RigSchema {
    type Definition = ToolDefinition;
    fn parameters<T: JsonSchema>() -> Value {
        args_schema::<T>()
    }
    fn definition(
        name: &'static str,
        description: &'static str,
        parameters: Value,
    ) -> Result<ToolDefinition> {
        Ok(ToolDefinition::new(
            ToolName::new(name).context("invalid_tool")?,
            description,
            parameters,
        ))
    }
}
fn provider_id(call: &ToolCall) -> Result<&str> {
    // Rig also mints local IDs for missing or repeated provider IDs.
    Ok(call
        .id
        .provider()
        .context(ExecutionError::InvalidToolId)?
        .as_str())
}

/// The audit and dispatch use the same arguments. Preserve Rig's original
/// identity and provider metadata separately for the continuation.
pub(crate) struct NativeCalls {
    originals: Vec<ToolCall>,
    calls: Option<ValidatedCalls>,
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
        let calls = if calls.is_empty() {
            None
        } else {
            Some(ValidatedCalls::new(calls).map_err(|err| match err {
                InvalidBatch::Id => ExecutionError::InvalidToolId,
                InvalidBatch::Name => ExecutionError::InvalidToolCall,
            })?)
        };
        Ok(Self { originals, calls })
    }

    pub fn as_slice(&self) -> &[Call] {
        self.calls.as_ref().map_or(&[], ValidatedCalls::as_slice)
    }

    pub async fn execute(
        self,
        tools: &ToolSet<ToolDefinition>,
        turn: usize,
        budget: &mut TurnBudget,
    ) -> Result<Message, ExecutionError> {
        let calls = self.calls.ok_or(ExecutionError::InvalidToolCall)?;
        let batch = tools
            .admit_native(calls, turn, budget)
            .map_err(|e| ExecutionError::at(e, ExecutionError::InvalidToolCall))?;
        let results = batch
            .execute()
            .await
            .map_err(|e| ExecutionError::at(e, ExecutionError::ReceiptRejected))?;
        if results.len() != self.originals.len() {
            return Err(ExecutionError::ReceiptRejected);
        }
        let content = self
            .originals
            .into_iter()
            .zip(results)
            .map(|(call, value)| call.result(vec![ToolResultContent::text(value.to_string())]))
            .collect::<Vec<_>>();
        Ok(Message::tool_results(content))
    }
}
