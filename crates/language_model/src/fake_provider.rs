use crate::{
    LanguageModel, LanguageModelClient, LanguageModelCompletionEvent,
    LanguageModelCompletionStream, LanguageModelProvider, LanguageModelRequest, MockTurn,
    validate_selection,
};
use anyhow::Result;
use rig::test_utils::MockCompletionModel;

#[derive(Clone)]
pub struct FakeProvider {
    descriptor: LanguageModel,
    script: MockCompletionModel,
}

impl FakeProvider {
    pub fn from_turns(turns: Vec<MockTurn>) -> Self {
        Self {
            descriptor: LanguageModel {
                provider_id: "fake".into(),
                id: "scripted".into(),
            },
            script: MockCompletionModel::from_turns(turns),
        }
    }

    pub fn requests(&self) -> Vec<LanguageModelRequest> {
        self.script.requests()
    }

    pub fn request_count(&self) -> usize {
        self.script.request_count()
    }
}

impl LanguageModelProvider for FakeProvider {
    fn default_model(&self) -> &LanguageModel {
        &self.descriptor
    }
}

impl LanguageModelClient for FakeProvider {
    fn stream_completion(
        &self,
        model: &LanguageModel,
        request: LanguageModelRequest,
    ) -> Result<LanguageModelCompletionStream<'_>> {
        validate_selection(self, model, &request)?;
        Ok(Box::pin(futures_util::stream::once(async move {
            Ok(LanguageModelCompletionEvent::Finished(Box::new(
                self.script.call(request).await?,
            )))
        })))
    }
}
