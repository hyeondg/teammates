//! Live conversational state. Only the committed text prefix comes from
//! storage. A provider round adds exactly one assistant and one result message.
use crate::thread_store::ThreadStore;
use agent_client_protocol::{
    schema::MaybeUndefined,
    v2::schema::{ContentBlock, IdempotencyKey, SessionUpdate},
};
use anyhow::{Result, bail};
use futures_util::future::{AbortHandle, AbortRegistration};
use protocol::{MessageId, SessionId};

use crate::{
    PromptPlan, model_events::ModelEvents, model_execution_loop::ModelExecutionLoop,
    native_agent::LanguageModels, tools::ToolSet,
};
use language_model::{LanguageModelProvider, LanguageModelRequest, Message};
use std::sync::Arc;

pub(super) struct TurnContext {
    pub provider: Arc<dyn LanguageModelProvider>,
    pub tools: ToolSet,
    pub messages: Vec<Arc<Message>>,
    pub preamble: String,
}

impl TurnContext {
    /// Bound provisional content as it arrives. No partial fragment may
    /// mutate the transcript or trigger a workspace callback.
    pub async fn stream_completion(
        &self,
        request: LanguageModelRequest,
    ) -> Result<Box<language_model::CompletionResponse>> {
        use anyhow::Context;
        use futures_util::StreamExt;
        use language_model::LanguageModelCompletionEvent::*;
        let model = self.provider.default_model();
        let mut stream = self
            .provider
            .stream_completion(model, request)
            .context("provider_error")?;
        let mut remaining = protocol::MAX_BUFFER_BYTES;
        while let Some(event) = stream.next().await {
            match event.context("provider_error")? {
                Text(fragment) | Reasoning(fragment) | Arguments(fragment) => {
                    remaining = remaining
                        .checked_sub(fragment.len())
                        .context("response_too_large")?;
                }
                Finished(response) => return Ok(response),
            }
        }
        bail!("incomplete_response")
    }

    pub fn build_completion_request(&mut self, prompt: Message) -> LanguageModelRequest {
        let request = LanguageModelRequest::new(prompt.clone())
            .messages(self.messages.iter().cloned())
            .preamble(self.preamble.clone())
            .tools(
                self.tools
                    .definitions()
                    .into_iter()
                    .filter(|tool| self.tools.advertised(tool.name.as_str())),
            );
        self.messages.push(Arc::new(prompt));
        request
    }
}

/// A thread retains the identity and cancellation authority for its active
/// turn. The endpoint polls the owned future without borrowing the directory.
pub(super) struct Thread {
    pub id: SessionId,
    messages: Option<Vec<Arc<Message>>>,
    active: Option<RunningTurn>,
}

/// The endpoint polls the future. This conversation controls its lifetime,
/// including any pending provider requests, permissions and tool callbacks.
struct RunningTurn {
    message: MessageId,
    handle: AbortHandle,
}

impl Drop for RunningTurn {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

impl Thread {
    pub fn new(id: SessionId) -> Self {
        Self {
            id,
            messages: None,
            active: None,
        }
    }

    /// The working transcript belongs to this future alone. Dropping it
    /// cannot publish incomplete messages into a later submission.
    pub async fn run_turn(
        models: &LanguageModels,
        plan: PromptPlan,
        history: Vec<Arc<Message>>,
        tools: ToolSet,
        events: ModelEvents,
    ) -> Result<String> {
        let context = TurnContext {
            provider: models.resolve().await?,
            messages: history,
            tools,
            preamble: format!("{}{}", models.instructions(), plan.preamble_suffix()),
        };
        let turns = plan.turns;
        ModelExecutionLoop::new(context, plan.message()?, turns, events)
            .drive()
            .await
    }

    /// Load once after resume. SQLite remains the only durable authority.
    pub fn history(&mut self, database: &ThreadStore) -> Result<Vec<Arc<Message>>> {
        if let Some(messages) = &self.messages {
            return Ok(messages.clone());
        }

        let mut history = Vec::new();
        for update in database.messages(self.id)? {
            if let Some(message) = project(&update)? {
                history.push(message)
            }
        }
        let messages: Vec<_> = history.into_iter().map(Arc::new).collect();
        self.messages = Some(messages.clone());
        Ok(messages)
    }

    /// Only update the in-memory projection after a successful insert.
    pub fn append(
        &mut self,
        store: &ThreadStore,
        id: MessageId,
        key: Option<&IdempotencyKey>,
        update: &SessionUpdate,
    ) -> Result<()> {
        store.append(self.id, id, key, update)?;
        if let Some(messages) = &mut self.messages
            && let Some(message) = project(update)?
        {
            messages.push(Arc::new(message))
        }
        Ok(())
    }

    pub fn start(&mut self, message: MessageId) -> AbortRegistration {
        assert!(self.active.is_none());
        let (handle, registration) = AbortHandle::new_pair();
        self.active = Some(RunningTurn { message, handle });
        registration
    }

    pub fn finish(&mut self, message: MessageId) -> bool {
        self.active
            .take_if(|turn| turn.message == message)
            .is_some()
    }

    pub fn is_running(&self) -> bool {
        self.active.is_some()
    }

    pub fn cancel(&mut self) -> bool {
        self.active.take().is_some()
    }
}

fn project(update: &SessionUpdate) -> Result<Option<Message>> {
    Ok(match update {
        SessionUpdate::UserMessage(message) => {
            Some(Message::user(recorded_text(&message.content)?))
        }
        SessionUpdate::AgentMessage(message) => {
            Some(Message::assistant(recorded_text(&message.content)?))
        }
        _ => None,
    })
}

fn recorded_text(content: &MaybeUndefined<Vec<ContentBlock>>) -> Result<String> {
    let MaybeUndefined::Value(blocks) = content else {
        bail!("Missing recorded message body")
    };
    Ok(text(blocks))
}

pub(super) fn text(blocks: &[ContentBlock]) -> String {
    blocks
        .iter()
        .filter_map(|block| match block {
            ContentBlock::Text(value) => Some(value.text.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;
    use protocol::RandomId;

    #[test]
    fn cached_and_reloaded_history_exclude_failed_inserts() -> Result<()> {
        let store = ThreadStore::new(rusqlite::Connection::open_in_memory()?, "profile".into())?;
        let id = SessionId::random();
        store.create(id, std::path::Path::new("/"))?;
        let mut thread = Thread::new(id);
        assert!(thread.history(&store)?.is_empty());
        let message = MessageId::random();
        let update = SessionUpdate::UserMessage(
            agent_client_protocol::v2::schema::UserMessage::new(message.to_string())
                .content(vec!["accepted".into()]),
        );
        thread.append(&store, message, None, &update)?;
        assert!(thread.append(&store, message, None, &update).is_err());
        let cached = thread.history(&store)?;
        assert_eq!(cached.len(), 1);
        assert_eq!(cached, Thread::new(id).history(&store)?);
        Ok(())
    }
}
