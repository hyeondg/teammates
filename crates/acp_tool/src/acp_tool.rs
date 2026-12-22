//! ACP v2 tool state and wire contracts. Only the host can admit or execute a call.
//! A streamed tool update can never be converted into a callback.
pub mod callback;
pub mod permission;
mod tool_call;

use serde::{Deserialize, Serialize};
use serde_json::Value;
pub use tool_call::{ToolCall, ToolCalls};

/// A request for an owner-issued result. Keep the original arguments for
/// fingerprinting. This provider call ID is separate from ACP's display ID.
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Call {
  pub call_id: String,
  pub name: String,
  pub arguments: Value,
}
