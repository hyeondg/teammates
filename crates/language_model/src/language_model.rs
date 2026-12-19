//! Provider boundary. A client performs exactly one request. The caller owns
//! history, tool authority, retries, cancellation and the decision to continue.
mod transport;
use anyhow::{Context, Result};
use futures_util::{StreamExt, stream::BoxStream};
use rig::streaming::{Item, StreamEvent};
use rig::{DynModel, operation::Completion, providers::openai::OpenAIConfig};
pub use rig::{
    completion::{CompletionRequest, CompletionResponse, FinishReason, ToolDefinition, Usage},
    message::{Message, ToolCall, ToolName, ToolResultContent},
    tool::args_schema,
};
#[cfg(feature = "test-utils")]
pub use rig::{
    message::AssistantContent,
    test_utils::{MockCompletionModel, MockTurn},
};

/// Fragments are provisional. Only the final envelope carries executable calls.
pub enum CompletionEvent {
    Text(String),
    Reasoning(String),
    Arguments(String),
    Finished(Box<CompletionResponse>),
}

pub type CompletionStream<'a> = BoxStream<'a, Result<CompletionEvent>>;

pub trait LanguageModelClient: Send + Sync {
    fn stream_completion(&self, request: CompletionRequest) -> CompletionStream<'_>;
}

pub struct RigLanguageModel(DynModel<Completion>);

impl RigLanguageModel {
    pub fn new(key: String, url: String, name: String) -> Result<Self> {
        let http = transport::Transport::new().context("transport_error")?;
        Ok(Self(
            OpenAIConfig::new(key)
                .with_base_url(url)
                .connect(http)
                .chat(name)
                .erase(),
        ))
    }
}

impl LanguageModelClient for RigLanguageModel {
    fn stream_completion(&self, request: CompletionRequest) -> CompletionStream<'_> {
        Box::pin(async_stream::try_stream! {
            let mut stream = self.0.stream(request)?;
            while let Some(item) = stream.next().await {
                let Item::Event(event) = item? else { continue };
                match event {
                    StreamEvent::Text { text, .. } => yield CompletionEvent::Text(text),
                    StreamEvent::Arguments { json, .. } => yield CompletionEvent::Arguments(json),
                    StreamEvent::Reasoning { text, .. } => yield CompletionEvent::Reasoning(text),
                    _ => {}
                }
            }
            // finish checks the provider terminator and preserves native metadata.
            yield CompletionEvent::Finished(Box::new(stream.finish().await?));
        })
    }
}

#[cfg(feature = "test-utils")]
impl LanguageModelClient for MockCompletionModel {
    fn stream_completion(&self, request: CompletionRequest) -> CompletionStream<'_> {
        Box::pin(futures_util::stream::once(async move {
            Ok(CompletionEvent::Finished(Box::new(
                self.call(request).await?,
            )))
        }))
    }
}
