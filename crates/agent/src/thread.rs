//! SQLite owns the committed records. The cached and working Rig conversations
//! share immutable messages, never entry identities, mutation logs or effects.
use crate::thread_store::ThreadStore;
use agent_client_protocol::{
  schema::MaybeUndefined,
  v2::schema::{ContentBlock, IdempotencyKey, SessionUpdate},
};
use anyhow::{Context, Result, bail, ensure};
use protocol::{MessageId, SessionId};

use crate::{
  PromptPlan, model_events::ModelEvents, model_execution_loop::ModelExecutionLoop,
  native_agent::NativeProfile, tools::ToolSet,
};
use rig::{
  DynModel,
  completion::{CompletionRequest, CompletionResponse},
  conversation::{Conversation, pairing},
  message::Message,
  operation::Completion,
  streaming::{Item, StreamEvent},
};

pub(super) struct TurnContext {
  pub model: DynModel<Completion>,
  pub max_tokens: Option<u64>,
  pub temperature: Option<f64>,
  pub tools: ToolSet,
  pub conversation: Conversation,
  pub preamble: String,
}

impl TurnContext {
  /// Bound provisional content as it arrives. No partial fragment may
  /// mutate the transcript or trigger a workspace callback.
  pub async fn stream_completion(&self, request: CompletionRequest) -> Result<CompletionResponse> {
    use futures_util::StreamExt;
    // Rig binds model identity to the handle, outside CompletionRequest.
    let mut stream = self.model.stream(request).context("provider_error")?;
    let mut remaining = protocol::MAX_BUFFER_BYTES;
    while let Some(item) = stream.next().await {
      let Item::Event(event) = item.context("provider_error")? else {
        continue;
      };
      let bytes = match event {
        StreamEvent::Text { text, .. } | StreamEvent::Reasoning { text, .. } => text.len(),
        StreamEvent::Arguments { json, .. } => json.len(),
        _ => continue,
      };
      remaining = remaining.checked_sub(bytes).context("response_too_large")?;
    }
    // End closes one part. Only finish validates the provider terminator.
    stream.finish().await.context("provider_error")
  }

  /// Rig inserts history before the final prompt. Split the snapshot without
  /// editing it. Never repair missing results on behalf of the tool owner.
  pub fn build_completion_request(&self) -> Result<CompletionRequest> {
    let messages = self.conversation.messages();
    pairing::validate(messages).map_err(|_| anyhow::anyhow!("invalid_tool_pairing"))?;
    let (prompt, prefix) = messages.split_last().context("empty_conversation")?;
    ensure!(
      matches!(prompt.as_ref(), Message::User { .. }),
      "invalid_prompt"
    );
    Ok(
      CompletionRequest::new(prompt.as_ref().clone())
        .messages(prefix.iter().cloned())
        .preamble(self.preamble.clone())
        .max_tokens(self.max_tokens)
        .temperature(self.temperature)
        .tools(
          self
            .tools
            .definitions()
            .into_iter()
            .filter(|tool| self.tools.advertised(tool.name.as_str())),
        ),
    )
  }
}

/// Only committed messages belong to the history projection.
pub(super) struct Thread {
  pub id: SessionId,
  committed: Option<Conversation>,
}

impl Thread {
  pub fn new(id: SessionId) -> Self {
    Self {
      id,
      committed: None,
    }
  }

  /// The working transcript belongs to this future alone. Dropping it
  /// cannot publish incomplete messages into a later submission.
  pub async fn run_turn(
    profile: &NativeProfile,
    plan: PromptPlan,
    conversation: Conversation,
    tools: ToolSet,
    events: ModelEvents,
  ) -> Result<String> {
    let context = TurnContext {
      model: profile.model.connect()?,
      max_tokens: profile.max_tokens,
      temperature: profile.temperature,
      conversation,
      tools,
      preamble: format!("{}{}", profile.instructions, plan.preamble_suffix()),
    };
    let turns = plan.turns;
    ModelExecutionLoop::new(context, plan.message()?, turns, events)
      .drive()
      .await
  }

  /// Snapshot the committed prefix before inserting the next user message.
  /// Rig entry IDs are local to each projection. Only protocol::MessageId
  /// identifies a persisted message or an accepted submission.
  pub fn working_copy(&mut self, database: &ThreadStore) -> Result<Conversation> {
    let committed = match &mut self.committed {
      Some(conversation) => conversation,
      slot @ None => {
        let messages = database
          .messages(self.id)?
          .iter()
          .filter_map(|update| project(update).transpose())
          .collect::<Result<Vec<_>>>()?;
        let mut conversation = Conversation::from_messages(messages);
        // These records already committed in SQLite. Rig's change log
        // must not accumulate a second copy of every session mutation.
        drop(conversation.take_unsaved());
        slot.insert(conversation)
      }
    };
    Ok(Conversation::from_messages(
      committed.messages().iter().cloned(),
    ))
  }

  /// Only update the in-memory projection after a successful insert.
  pub fn append(
    &mut self,
    store: &ThreadStore,
    id: MessageId,
    key: Option<&IdempotencyKey>,
    update: &SessionUpdate,
  ) -> Result<()> {
    let message = project(update)?;
    store.append(self.id, id, key, update)?;
    if let (Some(committed), Some(message)) = (&mut self.committed, message) {
      committed.push(message);
      drop(committed.take_unsaved());
    }
    Ok(())
  }
}

fn project(update: &SessionUpdate) -> Result<Option<Message>> {
  Ok(match update {
    SessionUpdate::UserMessage(message) => Some(Message::user(recorded_text(&message.content)?)),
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
    store.create(id, std::path::Path::new("/"), None)?;
    let mut thread = Thread::new(id);
    assert!(thread.working_copy(&store)?.messages().is_empty());
    let message = MessageId::random();
    let update = SessionUpdate::UserMessage(
      agent_client_protocol::v2::schema::UserMessage::new(message.to_string())
        .content(vec!["accepted".into()]),
    );
    thread.append(&store, message, None, &update)?;
    assert!(thread.append(&store, message, None, &update).is_err());
    let mut speculative = thread.working_copy(&store)?;
    speculative.push(Message::assistant("private intermediate answer"));
    let cached = thread.working_copy(&store)?;
    assert!(std::sync::Arc::ptr_eq(
      &speculative.messages()[0],
      &cached.messages()[0]
    ));
    assert_eq!(cached.messages()[0].as_ref(), &Message::user("accepted"));
    assert!(
      thread
        .committed
        .as_ref()
        .context("missing projection")?
        .unsaved()
        .is_empty()
    );
    assert_eq!(cached.messages().len(), 1);
    assert_eq!(
      cached.messages(),
      Thread::new(id).working_copy(&store)?.messages()
    );
    Ok(())
  }
}
