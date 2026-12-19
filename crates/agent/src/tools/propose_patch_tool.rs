use super::{AgentTool, ToolCallContext};
use crate::thread_environment::DraftStore;
use anyhow::Result;

pub(super) const WIRE_NAME: &str = "propose_patch";

pub(crate) struct ProposePatchTool<R>(pub R);

impl<R: DraftStore> AgentTool for ProposePatchTool<R> {
  type Input = R::Input;
  type Output = R::Output;
  const NAME: &'static str = WIRE_NAME;
  const DESCRIPTION: &'static str = R::DESCRIPTION;

  async fn run(
    &self,
    context: ToolCallContext,
    input: serde_json::Result<Self::Input>,
  ) -> Result<Self::Output> {
    self.0.propose(context, input).await
  }
}
