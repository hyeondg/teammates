//! SQLite owns the committed records. The cached and working Rig conversations
//! share immutable messages, never entry identities, mutation logs or effects.
use agent_client_protocol::schema::MaybeUndefined;
use agent_client_protocol::v2::schema::{ContentBlock, IdempotencyKey, SessionId, SessionUpdate};
use anyhow::{Result, bail};
use protocol::MessageId;
use rig::DynModel;
use rig::completion::CompletionRequest;
use rig::conversation::{Conversation, pairing};
use rig::message::Message;
use rig::operation::Completion;

use crate::execution::ExecutionError;
use crate::model_execution_loop::{ModelExecutionLoop, TurnUsage};
use crate::native_agent::NativeProfile;
use crate::prompt::PromptPlan;
use crate::thread_environment::ThreadEnvironment;
use crate::thread_store::ThreadStore;
use crate::turn_budget::TurnBudget;

pub(super) struct RunningTurn {
    pub scope: crate::compaction::Scope,
    pub instructions: String,
    pub checkpoint: Option<crate::compaction::CompactionCheckpoint>,
    pub message_id: MessageId,
    pub model: DynModel<Completion>,
    pub budget: TurnBudget,
    pub policy: crate::execution::ExecutionPolicy,
    pub environment: ThreadEnvironment,
    pub max_tokens: Option<u64>,
    pub temperature: Option<f64>,
    pub conversation: Conversation,
    pub preamble_suffix: String,
}

impl RunningTurn {
    /// Rig inserts history before the final prompt. Split the snapshot without
    /// editing it. Never repair missing results on behalf of the tool owner.
    pub fn build_completion_request(&self) -> Result<CompletionRequest, ExecutionError> {
        let messages = self.conversation.messages();
        let projection;
        let messages = if let Some(checkpoint) = &self.checkpoint {
            projection = checkpoint.project(&self.scope, messages)?;
            projection.as_slice()
        } else {
            messages
        };
        pairing::validate(messages).map_err(|_| ExecutionError::InvalidPairing)?;
        let (prompt, prefix) = messages
            .split_last()
            .ok_or(ExecutionError::InvalidRequest)?;
        if !matches!(prompt.as_ref(), Message::User { .. }) {
            return Err(ExecutionError::InvalidRequest);
        }
        let request = CompletionRequest::new(prompt.as_ref().clone())
            .messages(prefix.iter().cloned())
            .preamble(format!("{}{}", self.instructions, self.preamble_suffix))
            .max_tokens(self.max_tokens)
            .temperature(self.temperature)
            .tools(self.environment.tools.definitions());
        self.admit(&request)?;
        Ok(request)
    }
}

/// Only committed messages belong to the history projection.
pub(super) struct Thread {
    pub id: SessionId,
    committed: Option<Conversation>,
    pub turn_usage: TurnUsage,
}

impl Thread {
    pub fn new(id: SessionId) -> Self {
        Self {
            id,
            committed: None,
            turn_usage: TurnUsage::default(),
        }
    }

    /// The working transcript belongs to this future alone. Dropping it
    /// cannot publish incomplete messages into a later submission.
    pub fn start_turn(
        profile: &NativeProfile,
        message_id: MessageId,
        plan: PromptPlan,
        conversation: Conversation,
        checkpoint: Option<crate::compaction::CompactionCheckpoint>,
        environment: ThreadEnvironment,
    ) -> Result<ModelExecutionLoop> {
        let turn = RunningTurn {
            scope: crate::compaction::Scope {
                revision: profile.revision.clone(),
                model: profile.model.id,
            },
            instructions: profile.instructions.clone(),
            checkpoint,
            message_id,
            environment,
            policy: crate::execution::ExecutionPolicy::new(plan.deadline),
            budget: TurnBudget::new(plan.turns, plan.tools),
            model: profile.model.connect()?,
            max_tokens: profile.max_tokens,
            temperature: profile.temperature,
            conversation,
            preamble_suffix: plan.preamble_suffix(),
        };
        Ok(ModelExecutionLoop::new(turn, plan.message()?))
    }

    /// Snapshot the committed prefix before inserting the next user message.
    /// Rig entry IDs are local to each projection. Only protocol::MessageId
    /// identifies a persisted message or an accepted submission.
    pub fn working_copy(&mut self, database: &ThreadStore) -> Result<Conversation> {
        let committed = match &mut self.committed {
            Some(conversation) => conversation,
            slot @ None => {
                let messages = database
                    .messages(&self.id)?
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
        store.append(&self.id, id, key, update)?;
        self.remember(message);
        Ok(())
    }

    pub fn remember(&mut self, message: Option<Message>) {
        if let (Some(committed), Some(message)) = (&mut self.committed, message) {
            committed.push(message);
            drop(committed.take_unsaved());
        }
    }
}

pub(super) fn project(update: &SessionUpdate) -> Result<Option<Message>> {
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
    use anyhow::Context;
    use protocol::RandomId;

    use super::*;

    #[test]
    fn cached_and_reloaded_history_exclude_failed_inserts() -> Result<()> {
        let store = ThreadStore::new(rusqlite::Connection::open_in_memory()?, "profile".into())?;
        let id =
            agent_client_protocol::v2::schema::SessionId::new(protocol::new_native_session_id());
        store.create(&id, std::path::Path::new("/"), None)?;
        let mut thread = Thread::new(id.clone());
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
