//! One native conversation owns its FIFO queue and at most one model turn.
//! SQLite owns standalone insertions. The automation owner commits task insertions.
use std::collections::VecDeque;

use agent_client_protocol::v2::schema::SessionId;

use crate::model_execution_loop::TurnOutcome;
use crate::thread::Thread;
pub(super) mod acp;
use anyhow::{Result, ensure};
use futures_util::future::{AbortHandle, AbortRegistration};
use protocol::{MessageId, RandomId};
use rig::conversation::Conversation;

use crate::language_models::ThreadModel;
use crate::prompt::PromptPlan;

const MAX_QUEUED: usize = 64;
#[derive(Debug)]
pub(super) enum Rejection {
    ModelUnavailable,
    QueueFull,
}
impl std::error::Error for Rejection {}
impl std::fmt::Display for Rejection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::ModelUnavailable => "Select a configured model before inference",
            Self::QueueFull => "Session queue full",
        })
    }
}

/// Only the queue head receives an identity. The host must commit this
/// identity before installing the execution or releasing any reply.
pub(super) struct Admission<P> {
    session: SessionId,
    pub message: MessageId,
    submission: P,
}

pub(super) struct CommittedPrompt {
    pub session: SessionId,
    pub message: MessageId,
    pub plan: PromptPlan,
    pub conversation: Conversation,
    pub checkpoint: Option<crate::compaction::CompactionCheckpoint>,
}

impl Admission<PromptPlan> {
    /// A task starts a private, single-use conversation. Only the owner
    /// acknowledges its insertion. No session store participates.
    pub async fn commit(
        self,
        events: &tokio::sync::mpsc::Sender<crate::AgentEvent>,
    ) -> Result<CommittedPrompt> {
        crate::runner::record(
            events,
            "acp.prompt_accepted",
            serde_json::json!({
              "session_id":self.session,"message_id":self.message
            }),
        )
        .await?;
        Ok(CommittedPrompt {
            session: self.session,
            message: self.message,
            plan: self.submission,
            conversation: Conversation::new(),
            checkpoint: None,
        })
    }
}

struct NativeExecution {
    message: MessageId,
    handle: AbortHandle,
}

impl Drop for NativeExecution {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

pub(super) struct Session<P> {
    thread: Thread,
    pub model: ThreadModel,
    held: VecDeque<P>,
    active: Option<NativeExecution>,
}

impl<P> Session<P> {
    pub fn new(id: SessionId, model: ThreadModel) -> Self {
        Self {
            model,
            thread: Thread::new(id),
            held: VecDeque::new(),
            active: None,
        }
    }

    pub fn is_running(&self) -> bool {
        self.active.is_some()
    }

    // Only the host knows how to report a rejection or attach a waiter.
    pub fn enqueue(&mut self, submission: P) -> Result<&mut P, Rejection> {
        if self.model.ready().is_err() {
            return Err(Rejection::ModelUnavailable);
        }
        if self.held.len() >= MAX_QUEUED {
            return Err(Rejection::QueueFull);
        }
        Ok(self.held.push_back_mut(submission))
    }

    pub fn next_admission(&mut self) -> Option<Admission<P>> {
        if self.is_running() {
            return None;
        }
        let pending = self.held.pop_front()?;
        Some(Admission {
            session: self.thread.id.clone(),
            message: MessageId::random(),
            submission: pending,
        })
    }

    pub fn install(&mut self, prompt: &CommittedPrompt) -> Result<AbortRegistration> {
        ensure!(
            self.thread.id == prompt.session && self.active.is_none(),
            "invalid execution admission"
        );
        let (handle, registration) = AbortHandle::new_pair();
        self.active = Some(NativeExecution {
            message: prompt.message,
            handle,
        });
        Ok(registration)
    }

    /// Only a matching, live submission may publish usage or an answer.
    /// Taking the execution fences every subsequent completion for this ID.
    pub fn finish(&mut self, message: MessageId, outcome: TurnOutcome) -> Option<TurnOutcome> {
        self.active.take_if(|turn| turn.message == message)?;
        self.thread.turn_usage = outcome.usage;
        Some(outcome)
    }

    pub fn active_message(&self) -> Option<MessageId> {
        self.active.as_ref().map(|turn| turn.message)
    }
}

#[cfg(test)]
mod tests {
    use agent_client_protocol::v2::schema::{self, IdempotencyKey, PromptRequest};
    use futures_util::future::Abortable;
    use rig::message::Message;
    use serde_json::json;

    use super::acp::Submission;
    use super::*;
    use crate::model_execution_loop::Terminal;
    use crate::thread_store::ThreadStore;

    fn completed() -> TurnOutcome {
        TurnOutcome {
            usage: Default::default(),
            checkpoint: None,
            disposition: Terminal::Completed("answer".into()),
        }
    }

    fn session() -> Result<(ThreadStore, Session<Submission>)> {
        let database = ThreadStore::new(rusqlite::Connection::open_in_memory()?, "profile".into())?;
        let id =
            agent_client_protocol::v2::schema::SessionId::new(protocol::new_native_session_id());
        database.create(&id, std::path::Path::new("/"), None)?;
        let config = serde_json::from_value(json!({"provider":"ollama/openai","model":"test"}))?;
        let model = crate::language_models::LanguageModels::default().register("test", &config)?;
        Ok((database, Session::new(id, ThreadModel::Ready(model))))
    }

    fn queue(conversation: &mut Session<Submission>, key: &str) -> Result<()> {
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
        conversation.enqueue(Submission::from_request(request).unwrap())?;
        Ok(())
    }

    #[test]
    fn wrong_session_or_failed_commit_never_installs_an_execution() -> Result<()> {
        let (database, mut original) = session()?;
        let (other_store, mut other) = session()?;
        queue(&mut original, "one")?;
        let head = original.next_admission().unwrap();
        assert!(other.commit(&other_store, head).is_err());
        queue(&mut original, "one")?;
        let head = original.next_admission().unwrap();
        assert!(original.commit(&other_store, head).is_err());
        assert!(!original.is_running());
        assert!(database.messages(&original.thread.id)?.is_empty());
        assert!(other_store.messages(&other.thread.id)?.is_empty());
        queue(&mut original, "one")?;
        let head = original.next_admission().unwrap();
        let (prompt, _, _) = original.commit(&database, head)?;
        assert!(other.install(&prompt).is_err());
        assert!(!other.is_running());
        let _registration = original.install(&prompt)?;
        assert!(original.is_running());
        Ok(())
    }

    #[tokio::test]
    async fn rejected_task_commit_cannot_start_a_turn() -> Result<()> {
        let (_, fixture) = session()?;
        let mut task = Session::new(
            agent_client_protocol::v2::schema::SessionId::new(protocol::new_native_session_id()),
            fixture.model,
        );
        task.enqueue(PromptPlan::standalone("test".into()))?;
        let head = task.next_admission().unwrap();
        let (sender, mut events) = tokio::sync::mpsc::channel(1);
        let reject = async {
            let Some(crate::AgentEvent::Durable {
                kind,
                acknowledgement,
                ..
            }) = events.recv().await
            else {
                anyhow::bail!("missing owner acknowledgement");
            };
            assert_eq!(kind, "acp.prompt_accepted");
            assert!(
                acknowledgement
                    .send(Err(anyhow::anyhow!("generation fenced")))
                    .is_ok()
            );
            Ok::<_, anyhow::Error>(())
        };
        let (result, rejected) = tokio::join!(head.commit(&sender), reject);
        rejected?;
        assert!(result.is_err());
        assert!(!task.is_running());
        assert!(task.next_admission().is_none());
        Ok(())
    }

    #[test]
    fn standalone_turns_use_only_prior_committed_text() -> Result<()> {
        let (database, mut session) = session()?;
        queue(&mut session, "one")?;
        queue(&mut session, "two")?;
        let head = session.next_admission().unwrap();
        let (first, _, source) = session.commit(&database, head)?;
        let _registration = session.install(&first)?;
        assert!(first.conversation.messages().is_empty());
        assert_eq!(source, json!({"path":"src/secret"}));
        assert_eq!(first.plan.turns, 8);
        assert_eq!(first.plan.message()?, Message::user("question\none"));
        assert!(session.next_admission().is_none());
        assert_eq!(database.messages(&session.thread.id)?.len(), 1);

        let Terminal::Completed(answer) = session
            .finish(first.message, completed())
            .unwrap()
            .disposition
        else {
            anyhow::bail!("missing answer")
        };
        session.record_answer(&database, first.message, answer, None)?;
        let head = session.next_admission().unwrap();
        let (second, _, _) = session.commit(&database, head)?;
        let _second_registration = session.install(&second)?;
        assert_eq!(
            second
                .conversation
                .into_messages()
                .into_iter()
                .map(|m| (*m).clone())
                .collect::<Vec<_>>(),
            vec![Message::user("question\none"), Message::assistant("answer")]
        );
        let transcript = serde_json::to_string(&database.messages(&session.thread.id)?)?;
        assert!(!transcript.contains("src/secret"));
        assert!(!transcript.contains("max_model_calls"));
        Ok(())
    }

    #[tokio::test]
    async fn cancelled_turn_retains_its_receipt_and_cannot_finish_the_next_turn() -> Result<()> {
        let (database, mut session) = session()?;
        queue(&mut session, "one")?;
        queue(&mut session, "two")?;
        let head = session.next_admission().unwrap();
        let (first, _, _) = session.commit(&database, head)?;
        let registration = session.install(&first)?;
        database.stop(&session.thread.id, first.message, "cancelled", None)?;
        assert!(session.cancel()?);
        assert!(
            Abortable::new(async { panic!("cancelled task polled") }, registration)
                .await
                .is_err()
        );
        assert!(session.next_admission().is_none());

        let mut resumed = Session::new(session.thread.id, session.model.clone());
        assert_eq!(
            database.receipt(&resumed.thread.id, &IdempotencyKey::new("one")?)?,
            Some(first.message.to_string())
        );
        assert_eq!(
            database.receipt(&resumed.thread.id, &IdempotencyKey::new("two")?)?,
            None
        );
        assert!(resumed.next_admission().is_none());
        queue(&mut resumed, "two")?;
        let head = resumed.next_admission().unwrap();
        let (second, _, _) = resumed.commit(&database, head)?;
        let _second_registration = resumed.install(&second)?;
        let mut stale = completed();
        stale.usage.totals.calls = 3;
        assert!(resumed.finish(first.message, stale).is_none());
        assert_eq!(resumed.thread.turn_usage.totals.calls, 0);
        assert!(resumed.is_running());
        let mut current = completed();
        current.usage.totals.calls = 2;
        assert!(resumed.finish(second.message, current).is_some());
        assert!(resumed.finish(second.message, completed()).is_none());
        assert_eq!(resumed.thread.turn_usage.totals.calls, 2);
        assert!(!resumed.is_running());
        Ok(())
    }
}
