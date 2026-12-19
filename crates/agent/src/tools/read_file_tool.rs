use super::{AgentTool, ToolCallContext, ToolReply};
use anyhow::Result;
use schemars::JsonSchema;
use serde::de::DeserializeOwned;

pub(crate) trait DocumentReader: Send + Sync + 'static {
    type Input: DeserializeOwned + JsonSchema + Send;
    type Output: Into<ToolReply>;
    const DESCRIPTION: &'static str;

    fn read(
        &self,
        context: ToolCallContext,
        input: serde_json::Result<Self::Input>,
    ) -> impl Future<Output = Result<Self::Output>> + Send;
}

pub(crate) struct ReadFileTool<R>(pub R);

impl<R: DocumentReader> AgentTool for ReadFileTool<R> {
    type Input = R::Input;
    type Output = R::Output;
    const NAME: &'static str = "read_file";
    const DESCRIPTION: &'static str = R::DESCRIPTION;

    async fn run(
        &self,
        context: ToolCallContext,
        input: serde_json::Result<Self::Input>,
    ) -> Result<Self::Output> {
        self.0.read(context, input).await
    }
}
