//! One native conversation owns its FIFO queue and at most one model turn.
//! SQLite is the sole durable transcript. Replaying it never schedules work.
use std::collections::VecDeque;

use crate::thread::{Thread, text};
use crate::thread_store::ThreadStore;
use agent_client_protocol::{self as sdk, v2::Responder};
use anyhow::Result;
use futures_util::future::AbortRegistration;
use language_model::Message;
use protocol::{MessageId, RandomId, SessionId};
use sdk::v2::schema::{
    self, ContentBlock, IdempotencyKey, PromptRequest, PromptResponse, SessionUpdate,
};
use serde_json::Value;

use crate::prompt::PromptPlan;

const MAX_QUEUED: usize = 64;
const MAX_WAITERS: usize = 64;

/// A standalone submission contains user text and optional delegated source
/// metadata. No task, instructions, policy or limits can enter through ACP.
pub(super) struct Submission {
    key: Option<IdempotencyKey>,
    blocks: Vec<ContentBlock>,
    source: Value,
}

impl Submission {
    pub fn from_request(request: PromptRequest) -> Option<Self> {
        if request
            .prompt
            .iter()
            .any(|block| !matches!(block, ContentBlock::Text(_)))
            || text(&request.prompt).trim().is_empty()
        {
            return None;
        }
        let source = request
            .meta
            .and_then(|mut meta| meta.remove("teammates"))
            .and_then(|mut data| data.get_mut("source").map(Value::take))
            .unwrap_or_default();
        Some(Self {
            key: request.idempotency_key,
            blocks: request.prompt,
            source,
        })
    }
}

struct Pending {
    submission: Submission,
    replies: Vec<Responder>,
}

pub(super) struct AcceptedPrompt {
    pub message: MessageId,
    pub update: SessionUpdate,
    pub plan: PromptPlan,
    pub history: Vec<std::sync::Arc<Message>>,
    pub source: Value,
    pub registration: AbortRegistration,
}

pub(super) struct Session {
    thread: Thread,
    held: VecDeque<Pending>,
}

impl Session {
    pub fn new(id: SessionId) -> Self {
        Self {
            thread: Thread::new(id),
            held: VecDeque::new(),
        }
    }

    pub fn is_running(&self) -> bool {
        self.thread.is_running()
    }

    /// An accepted key always returns its original receipt. Retries of a
    /// queued key share its FIFO position, even when the queue is full.
    pub fn enqueue(
        &mut self,
        database: &ThreadStore,
        submission: Submission,
        responder: Responder,
    ) -> Result<()> {
        if let Some(key) = &submission.key {
            if let Some(message) = database.receipt(self.thread.id, key)? {
                return Ok(responder.respond(serde_json::to_value(PromptResponse::new(message))?)?);
            }
            if let Some(held) = self
                .held
                .iter_mut()
                .find(|held| held.submission.key == submission.key)
            {
                if held.replies.len() >= MAX_WAITERS {
                    return Ok(responder.respond_with_error(sdk::Error::new(
                        -32000,
                        "Too many pending retries",
                    ))?);
                }
                held.replies.push(responder);
                return Ok(());
            }
        }
        if self.held.len() >= MAX_QUEUED {
            return Ok(responder.respond_with_error(sdk::Error::new(-32000, "Session queue full"))?);
        }
        self.held.push_back(Pending {
            submission,
            replies: vec![responder],
        });
        Ok(())
    }

    /// Only the queue head may be inserted. Read prior history first, then
    /// persist the message and key together before sending any receipt.
    pub fn start_next(&mut self, database: &ThreadStore) -> Result<Option<AcceptedPrompt>> {
        if self.is_running() {
            return Ok(None);
        }
        let Some(Pending {
            submission,
            replies,
        }) = self.held.pop_front()
        else {
            return Ok(None);
        };
        let history = self.thread.history(database)?;
        let plan = PromptPlan::standalone(text(&submission.blocks));
        let message = MessageId::random();
        let update = SessionUpdate::UserMessage(
            schema::UserMessage::new(message.to_string()).content(submission.blocks),
        );
        self.thread
            .append(database, message, submission.key.as_ref(), &update)?;
        let response = serde_json::to_value(PromptResponse::new(message.to_string()))?;
        for reply in replies {
            reply.respond(response.clone())?;
        }
        let registration = self.thread.start(message);
        Ok(Some(AcceptedPrompt {
            message,
            update,
            plan,
            history,
            source: submission.source,
            registration,
        }))
    }

    /// A cancelled turn can never complete a subsequent prompt.
    pub fn finish(&mut self, message: MessageId) -> bool {
        self.thread.finish(message)
    }

    pub fn record_answer(
        &mut self,
        database: &ThreadStore,
        answer: String,
    ) -> Result<SessionUpdate> {
        let message = MessageId::random();
        let update = SessionUpdate::AgentMessage(
            schema::AgentMessage::new(message.to_string()).content(vec![answer.into()]),
        );
        self.thread.append(database, message, None, &update)?;
        Ok(update)
    }

    /// Request cancellation only withdraws one waiter before insertion.
    pub fn withdraw(&mut self, id: &schema::RequestId) -> Result<bool> {
        for held in &mut self.held {
            if let Some(index) = held.replies.iter().position(|reply| reply.id() == id) {
                held.replies
                    .remove(index)
                    .respond_with_error(sdk::Error::request_cancelled())?;
                self.held.retain(|held| !held.replies.is_empty());
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Session cancellation drops all unaccepted work. The active user
    /// message and its submission key remain committed across restarts.
    pub fn cancel(&mut self) -> Result<bool> {
        let running = self.thread.cancel();
        for pending in self.held.drain(..) {
            for reply in pending.replies {
                reply.respond_with_error(sdk::Error::request_cancelled())?;
            }
        }
        Ok(running)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::future::Abortable;
    use serde_json::json;

    fn session() -> Result<(ThreadStore, Session)> {
        let database = ThreadStore::new(rusqlite::Connection::open_in_memory()?, "profile".into())?;
        let id = SessionId::random();
        database.create(id, std::path::Path::new("/"))?;
        Ok((database, Session::new(id)))
    }

    fn queue(conversation: &mut Session, key: &str) -> Result<()> {
        let mut meta = schema::Meta::new();
        meta.insert(
            "teammates".into(),
            json!({
                "source": {"path":"src/secret"},
                "task": {"limits":{"max_model_calls":64}},
                "access": {"admin":true}
            }),
        );
        let request = PromptRequest::new(
            conversation.thread.id.to_string(),
            vec!["question".into(), key.to_owned().into()],
        )
        .idempotency_key(IdempotencyKey::new(key)?)
        .meta(meta);
        conversation.held.push_back(Pending {
            submission: Submission::from_request(request).unwrap(),
            replies: Vec::new(),
        });
        Ok(())
    }

    #[test]
    fn standalone_turns_use_only_prior_committed_text() -> Result<()> {
        let (database, mut session) = session()?;
        queue(&mut session, "one")?;
        queue(&mut session, "two")?;
        let first = session.start_next(&database)?.unwrap();
        assert!(first.history.is_empty());
        assert_eq!(first.source, json!({"path":"src/secret"}));
        assert_eq!(first.plan.turns, 8);
        assert_eq!(first.plan.message()?, Message::user("question\none"));
        assert!(session.start_next(&database)?.is_none());
        assert_eq!(database.messages(session.thread.id)?.len(), 1);

        assert!(session.finish(first.message));
        session.record_answer(&database, "answer".into())?;
        let second = session.start_next(&database)?.unwrap();
        assert_eq!(
            second
                .history
                .into_iter()
                .map(|m| (*m).clone())
                .collect::<Vec<_>>(),
            vec![Message::user("question\none"), Message::assistant("answer")]
        );
        let transcript = serde_json::to_string(&database.messages(session.thread.id)?)?;
        assert!(!transcript.contains("src/secret"));
        assert!(!transcript.contains("max_model_calls"));
        Ok(())
    }

    #[tokio::test]
    async fn cancelled_turn_retains_its_receipt_and_cannot_finish_the_next_turn() -> Result<()> {
        let (database, mut session) = session()?;
        queue(&mut session, "one")?;
        queue(&mut session, "two")?;
        let first = session.start_next(&database)?.unwrap();
        assert!(session.cancel()?);
        assert!(
            Abortable::new(
                async { panic!("cancelled task polled") },
                first.registration
            )
            .await
            .is_err()
        );
        assert!(session.start_next(&database)?.is_none());

        let mut resumed = Session::new(session.thread.id);
        assert_eq!(
            database.receipt(resumed.thread.id, &IdempotencyKey::new("one")?)?,
            Some(first.message.to_string())
        );
        assert_eq!(
            database.receipt(resumed.thread.id, &IdempotencyKey::new("two")?)?,
            None
        );
        assert!(resumed.start_next(&database)?.is_none());
        queue(&mut resumed, "two")?;
        let second = resumed.start_next(&database)?.unwrap();
        assert!(!resumed.finish(first.message));
        assert!(resumed.is_running());
        assert!(resumed.finish(second.message));
        assert!(!resumed.is_running());
        Ok(())
    }
}
