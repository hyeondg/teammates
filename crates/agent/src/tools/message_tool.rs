use super::{AgentTool, ToolCallContext, PendingReceipt};
use crate::task::{AgentCoordinator, TaskToolInput};
use anyhow::Result;
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::Value;

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct MessageInput {
    actor_id: String,
    question: String,
}

pub(crate) struct MessageTool(pub AgentCoordinator);

impl AgentTool for MessageTool {
    type Input = MessageInput;
    type Output = PendingReceipt;
    const NAME: &'static str = "message";
    const DESCRIPTION: &'static str = "Ask a read-only peer the same question on this file.";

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
                    prompt: input.question,
                    name: None,
                }),
            )
            .await
    }
}
