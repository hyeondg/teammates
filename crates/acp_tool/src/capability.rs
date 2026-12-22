use anyhow::Result;
use schemars::JsonSchema;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

use crate::{ToolCallContext, ToolReply};

pub trait DocumentReader: Send + Sync + 'static {
    type Input: DeserializeOwned + JsonSchema + Send;
    type Output: Into<ToolReply>;
    const DESCRIPTION: &'static str;

    fn read(
        &self,
        context: ToolCallContext,
        input: serde_json::Result<Self::Input>,
    ) -> impl Future<Output = Result<Self::Output>> + Send;
}

pub trait DraftStore: Send + Sync + 'static {
    type Input: DeserializeOwned + JsonSchema + Send;
    type Output: Into<ToolReply>;
    const DESCRIPTION: &'static str;

    fn propose(
        &self,
        context: ToolCallContext,
        input: serde_json::Result<Self::Input>,
    ) -> impl Future<Output = Result<Self::Output>> + Send;
}

pub trait ContextReader: Send + Sync + 'static {
    type Input: DeserializeOwned + JsonSchema + Send;
    type Output: Into<ToolReply>;
    fn memory(
        &self,
        context: ToolCallContext,
        input: serde_json::Result<Self::Input>,
    ) -> impl Future<Output = Result<Self::Output>> + Send;
}

pub struct Coordination {
    pub actor: String,
    pub prompt: String,
    pub name: Option<String>,
}

pub trait AgentCoordinator: Send + Sync + 'static {
    type Output: Into<ToolReply>;
    fn targets(&self) -> &[String];

    fn constrain_targets(&self, schema: &mut Value) {
        schema["properties"]["profile_key"]["enum"] = json!(self.targets());
    }

    fn coordinate(
        &self,
        context: ToolCallContext,
        input: serde_json::Result<Coordination>,
    ) -> impl Future<Output = Result<Self::Output>> + Send;
}
