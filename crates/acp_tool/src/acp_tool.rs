//! Typed tool catalogue and execution framework shared by native and ACP v2 hosts.
//! Hosts supply bindings, grant decisions, budget reservations and durable receipts.
//! A streamed tool update can never be converted into an executable callback.
pub mod callback;
mod capability;
pub mod permission;
mod registry;
mod tool_batch;
mod tool_call;

pub use capability::{AgentCoordinator, ContextReader, Coordination, DocumentReader, DraftStore};
pub use registry::{
    AgentTool, AnyAgentTool, PendingReceipt, ToolCallContext, ToolRegistry, ToolReply, ToolSchema,
    ToolSet,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
pub use tool_batch::{BatchBudget, InvalidBatch, ToolBatch, ValidatedCalls};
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

macro_rules! tools {
    ($($module:ident :: $tool:ident),+ $(,)?) => {
        $(
            mod $module;
            pub use $module::$tool;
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
