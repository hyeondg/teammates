use crate::{
    LanguageModel, LanguageModelClient, LanguageModelCompletionEvent as Event,
    LanguageModelCompletionStream, LanguageModelProvider, LanguageModelRequest, validate_selection,
};
use anyhow::Result;
use futures_util::StreamExt;
use rig::{
    DynModel,
    operation::Completion,
    streaming::{Item, StreamEvent},
};

pub(crate) struct RigProvider {
    pub descriptor: LanguageModel,
    pub model: DynModel<Completion>,
    pub max_tokens: Option<u64>,
    pub temperature: Option<f64>,
}

impl LanguageModelProvider for RigProvider {
    fn default_model(&self) -> &LanguageModel {
        &self.descriptor
    }
}

impl LanguageModelClient for RigProvider {
    fn stream_completion(
        &self,
        model: &LanguageModel,
        request: LanguageModelRequest,
    ) -> Result<LanguageModelCompletionStream<'_>> {
        validate_selection(self, model, &request)?;
        let request = request
            .max_tokens(self.max_tokens)
            .temperature(self.temperature);
        let mut stream = self.model.stream(request)?;
        Ok(Box::pin(async_stream::try_stream! {
            while let Some(item) = stream.next().await {
                let Item::Event(event) = item? else { continue };
                match event {
                    StreamEvent::Text { text, .. } => yield Event::Text(text),
                    StreamEvent::Arguments { json, .. } => yield Event::Arguments(json),
                    StreamEvent::Reasoning { text, .. } => yield Event::Reasoning(text),
                    _ => {}
                }
            }
            // Only finish validates the terminator and preserves provider metadata.
            yield Event::Finished(Box::new(stream.finish().await?));
        }))
    }
}
