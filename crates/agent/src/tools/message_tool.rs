use super::{AgentTool, ToolCallContext};
use crate::thread_environment::{AgentCoordinator, Coordination};
use anyhow::Result;
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::Value;

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct MessageInput {
  profile_key: String,
  question: String,
}

pub(super) const WIRE_NAME: &str = "message";
pub(crate) struct MessageTool<C>(pub C);

impl<C: AgentCoordinator> AgentTool for MessageTool<C> {
  type Input = MessageInput;
  type Output = C::Output;
  const NAME: &'static str = WIRE_NAME;
  const DESCRIPTION: &'static str = "Ask a read-only peer the same question on this file.";

  fn parameters(&self) -> Value {
    self.0.parameters::<Self::Input>()
  }

  async fn run(
    &self,
    context: ToolCallContext,
    input: serde_json::Result<Self::Input>,
  ) -> Result<Self::Output> {
    self
      .0
      .coordinate(
        context,
        input.map(|input| Coordination {
          actor: input.profile_key,
          prompt: input.question,
          name: None,
        }),
      )
      .await
  }
}
