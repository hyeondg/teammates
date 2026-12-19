use super::{AgentTool, ToolCallContext, PendingReceipt};
use crate::task::{AgentCoordinator, TaskToolInput};
use anyhow::Result;
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::Value;

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct SpawnInput {
    actor_id: String,
    task: String,
    #[schemars(length(min = 1, max = 256))]
    name: Option<String>,
}

pub(crate) struct SpawnAgentTool(pub AgentCoordinator);

impl AgentTool for SpawnAgentTool {
    type Input = SpawnInput;
    type Output = PendingReceipt;
    const NAME: &'static str = "spawn_agent";
    const DESCRIPTION: &'static str =
        "Delegate a narrower task in an isolated child Thread. Give the subagent a readable name.";

    fn parameters(&self) -> Value {
        self.0.parameters::<Self::Input>()
    }

    async fn run(
        &self,
        context: ToolCallContext,
        input: serde_json::Result<Self::Input>,
    ) -> Result<Self::Output> {
        self.0
            .submit(
                context,
                input.map(|input| TaskToolInput::Coordinate {
                    actor: input.actor_id,
                    prompt: input.task,
                    name: input.name,
                }),
            )
            .await
    }
}
