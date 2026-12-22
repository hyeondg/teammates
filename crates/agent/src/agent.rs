//! Native Rig sessions and snapshot-scoped automation over ACP v2.
//!
//! The execution store owns each run independently of the provider's ACP conversation.
//!
//! ```compile_fail
//! use agent_client_protocol::v2::schema::SessionId;
//! use protocol::{RunId, RandomId};
//! let _: SessionId = RunId::random().into();
//! ```
//!
//! ```compile_fail
//! use agent_client_protocol::v2::schema::SessionId;
//! let _: protocol::RunId = SessionId::new("provider/opaque").into();
//! ```
pub mod acp_server;
mod compaction;
mod db;
mod delegated_workspace;
mod execution;
mod external_agent;
mod language_models;
mod model_config;
mod model_execution_loop;
mod native_agent;
mod native_agent_connection;
mod native_tools;
mod prompt;
mod registry;
pub mod runner;
mod session;
mod task;
mod thread;
mod thread_environment;
mod thread_event;
mod thread_store;
mod transport;
mod turn_budget;

use acp_tool::Call;
use anyhow::Result;
pub use db::SESSION_SCHEMA;
use protocol::{Actor, Permission};
pub use registry::{Profile, Registry};
use serde_json::Value;
pub use task::{Task, TaskSource, TaskToolInput};
use tokio::sync::oneshot;

#[derive(Debug)]
pub struct AgentInput {
    pub task: Task,
    pub actor: Actor,
    pub prompt: String,
    pub execution_label: protocol::ExecutionLabel,
    /// Immutable annotation and symbol projections at one retained frontier.
    pub workspace_context: Value,
}

#[derive(Debug)]
pub struct AgentOutput {
    pub answer: String,

    /// The prompt and final reply appended to the session history.
    pub messages: Value,
}

#[derive(Debug)]
pub enum AgentEvent {
    Invoke {
        call: Call,
        input: TaskToolInput,
        turn: usize,
        reply: oneshot::Sender<Result<Value>>,
    },
    Confirm {
        permission: Permission,
        target: String,
        detail: String,
        reply: oneshot::Sender<bool>,
    },
    Durable {
        kind: String,
        payload: Value,
        acknowledgement: oneshot::Sender<Result<String>>,
    },
}
