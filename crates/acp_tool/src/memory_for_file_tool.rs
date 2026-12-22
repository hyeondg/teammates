use std::sync::Arc;
use super::{AgentTool, ToolCallContext};
use crate::ContextReader;
use anyhow::Result;

pub(super) const WIRE_NAME: &str = "memory_for_file";
pub struct MemoryForFileTool<C>(pub Arc<C>);

impl<C: ContextReader> AgentTool for MemoryForFileTool<C> {
  type Input = C::Input;
  type Output = C::Output;
  const NAME: &'static str = WIRE_NAME;
  const DESCRIPTION: &'static str = "Read edit provenance and discussion IDs for this file.";

  async fn run(
    &self,
    context: ToolCallContext,
    input: serde_json::Result<C::Input>,
  ) -> Result<Self::Output> {
    self.0.memory(context, input).await
  }
}
