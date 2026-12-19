use super::{AgentTool, ToolCallContext, PendingReceipt};
use crate::task::{FileInput, TaskToolInput, TaskWorkspace};
use anyhow::Result;

pub(crate) struct MemoryForFileTool(pub TaskWorkspace);

impl AgentTool for MemoryForFileTool {
    type Input = FileInput;
    type Output = PendingReceipt;
    const NAME: &'static str = "memory_for_file";
    const DESCRIPTION: &'static str = "Read edit provenance and discussion IDs for this file.";

    async fn run(
        &self,
        context: ToolCallContext,
        input: serde_json::Result<FileInput>,
    ) -> Result<Self::Output> {
        self.0
            .submit(
                context,
                input.map(|file| TaskToolInput::Memory(file.file_id)),
            )
            .await
    }
}
