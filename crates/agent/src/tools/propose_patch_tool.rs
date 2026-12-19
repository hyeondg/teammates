use super::{AgentTool, ToolCallContext, ToolReply};
use anyhow::Result;
use schemars::JsonSchema;
use serde::de::DeserializeOwned;

pub(crate) trait DraftStore: Send + Sync + 'static {
    type Input: DeserializeOwned + JsonSchema + Send;
    type Output: Into<ToolReply>;
    const DESCRIPTION: &'static str;

    fn propose(
        &self,
        context: ToolCallContext,
        input: serde_json::Result<Self::Input>,
    ) -> impl Future<Output = Result<Self::Output>> + Send;
}

pub(crate) struct ProposePatchTool<R>(pub R);

impl<R: DraftStore> AgentTool for ProposePatchTool<R> {
    type Input = R::Input;
    type Output = R::Output;
    const NAME: &'static str = "propose_patch";
    const DESCRIPTION: &'static str = R::DESCRIPTION;

    async fn run(
        &self,
        context: ToolCallContext,
        input: serde_json::Result<Self::Input>,
    ) -> Result<Self::Output> {
        self.0.propose(context, input).await
    }
}
