use super::{AgentTool, ToolCallContext};
use crate::{AgentCoordinator, Coordination};
use anyhow::Result;
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::Value;

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SpawnInput {
  profile_key: String,
  task: String,
  #[schemars(length(min = 1, max = 256))]
  name: Option<String>,
}

pub(super) const WIRE_NAME: &str = "spawn_agent";
pub struct SpawnAgentTool<C>(pub C);

impl<C: AgentCoordinator> AgentTool for SpawnAgentTool<C> {
  type Input = SpawnInput;
  type Output = C::Output;
  const NAME: &'static str = WIRE_NAME;
  const DESCRIPTION: &'static str =
    "Delegate a narrower task in an isolated child Thread. Give the subagent a readable name.";

  fn configure_parameters(&self, schema: &mut Value) {
    self.0.constrain_targets(schema);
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
          prompt: input.task,
          name: input.name,
        }),
      )
      .await
  }
}
