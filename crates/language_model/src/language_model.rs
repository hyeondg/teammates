//! Headless model interfaces following Zed's language_model crate.
//! Providers own transport and authentication. Callers own history, retries,
//! cancellation and tool authority. A request never selects another model.
#[cfg(feature = "test-utils")]
mod fake_provider;
mod language_model_config;
mod rig_provider;
mod transport;

use anyhow::{Result, ensure};
use futures_util::stream::BoxStream;
pub use language_model_config::LanguageModelConfig;
pub use rig::{
    completion::{
        CompletionRequest as LanguageModelRequest, CompletionResponse, FinishReason,
        ToolDefinition, Usage,
    },
    message::{Message, ToolCall, ToolName, ToolResultContent},
    tool::args_schema,
};
#[cfg(feature = "test-utils")]
pub use {
    fake_provider::FakeProvider,
    rig::{message::AssistantContent, test_utils::MockTurn},
};

/// Model IDs are scoped to a provider. The descriptor carries no credentials.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LanguageModel {
    pub id: String,
    pub provider_id: String,
}

/// Fragments are provisional. Only the final envelope carries executable calls.
pub enum LanguageModelCompletionEvent {
    Text(String),
    Reasoning(String),
    Arguments(String),
    Finished(Box<CompletionResponse>),
}

pub type LanguageModelCompletionStream<'a> = BoxStream<'a, Result<LanguageModelCompletionEvent>>;

pub trait LanguageModelClient: Send + Sync {
    /// Open one request. Dropping its stream cancels local work.
    fn stream_completion(
        &self,
        model: &LanguageModel,
        request: LanguageModelRequest,
    ) -> Result<LanguageModelCompletionStream<'_>>;
}

/// A resolved native profile exposes exactly one authenticated or anonymous model.
/// Listing models never queries a remote catalog or widens the profile's scope.
pub trait LanguageModelProvider: LanguageModelClient {
    fn default_model(&self) -> &LanguageModel;

    fn id(&self) -> &str {
        let LanguageModel { provider_id, .. } = self.default_model();
        provider_id
    }

    fn provided_models(&self) -> &[LanguageModel] {
        std::slice::from_ref(self.default_model())
    }
}

fn validate_selection(
    provider: &dyn LanguageModelProvider,
    model: &LanguageModel,
    request: &LanguageModelRequest,
) -> Result<()> {
    ensure!(
        provider.id() == model.provider_id && provider.provided_models().contains(model),
        "model outside provider selection"
    );
    ensure!(
        request.model.is_none(),
        "request cannot override the selected model"
    );
    Ok(())
}
