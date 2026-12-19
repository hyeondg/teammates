//! One native conversation owns its FIFO queue and at most one model turn.
//! SQLite owns standalone insertions. The automation owner commits task insertions.
use std::collections::VecDeque;

use crate::model_execution_loop::{Terminal, TurnOutcome};
use crate::thread::{Thread, text};
use crate::thread_store::ThreadStore;
use agent_client_protocol::{self as sdk, v2::Responder};
use anyhow::{Result, ensure};
use futures_util::future::{AbortHandle, AbortRegistration};
use protocol::{MessageId, RandomId, SessionId};
use rig::conversation::Conversation;
use sdk::v2::schema::{
  self, ContentBlock, IdempotencyKey, PromptRequest, PromptResponse, SessionUpdate,
};
use serde_json::Value;

use crate::language_models::ThreadModel;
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
      blocks: request
        .prompt
        .into_iter()
        .filter_map(|block| match block {
          ContentBlock::Text(value) => Some(value.text.to_string().into()),
          _ => None,
        })
        .collect(),
      source,
    })
  }
}

struct Pending<P> {
  submission: P,
  replies: Vec<Responder>,
}

/// Only the queue head receives an identity. The host must commit this
/// identity before installing the execution or releasing any reply.
pub(super) struct Admission<P> {
  session: SessionId,
  pub message: MessageId,
  submission: P,
  replies: Vec<Responder>,
}

pub(super) struct CommittedPrompt {
  pub session: SessionId,
  pub message: MessageId,
  pub plan: PromptPlan,
  pub conversation: Conversation,
  pub checkpoint: Option<crate::compaction::CompactionCheckpoint>,
  replies: Vec<Responder>,
}

impl Admission<PromptPlan> {
  /// A task starts a private, single-use conversation. Only the owner
  /// acknowledges its insertion. No session store participates.
  pub async fn commit(
    self,
    thread: &mut crate::AcpThread,
    events: &tokio::sync::mpsc::Sender<crate::AgentEvent>,
  ) -> Result<CommittedPrompt> {
    thread
      .accept(
        &schema::SessionId::new(self.session.to_string()),
        PromptResponse::new(self.message.to_string()),
        events,
      )
      .await?;
    Ok(CommittedPrompt {
      session: self.session,
      message: self.message,
      plan: self.submission,
      conversation: Conversation::new(),
      checkpoint: None,
      replies: self.replies,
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
  held: VecDeque<Pending<P>>,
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

  // A task has no ACP responder. Both hosts enforce the same admission limits.
  pub fn enqueue(&mut self, submission: P, responder: Option<Responder>) -> Result<()> {
    let rejection = if self.model.ready().is_err() {
      Some(sdk::Error::new(
        -32602,
        "Select a configured model before inference",
      ))
    } else if self.held.len() >= MAX_QUEUED {
      Some(sdk::Error::new(-32000, "Session queue full"))
    } else {
      None
    };
    if let Some(error) = rejection {
      return match responder {
        Some(reply) => Ok(reply.respond_with_error(error)?),
        None => Err(error.into()),
      };
    }
    self.held.push_back(Pending {
      submission,
      replies: responder.into_iter().collect(),
    });
    Ok(())
  }

  pub fn next_admission(&mut self) -> Option<Admission<P>> {
    if self.is_running() {
      return None;
    }
    let pending = self.held.pop_front()?;
    Some(Admission {
      session: self.thread.id,
      message: MessageId::random(),
      submission: pending.submission,
      replies: pending.replies,
    })
  }

  pub fn install(&mut self, prompt: &mut CommittedPrompt) -> Result<AbortRegistration> {
    ensure!(
      self.thread.id == prompt.session && self.active.is_none(),
      "invalid execution admission"
    );
    let (handle, registration) = AbortHandle::new_pair();
    self.active = Some(NativeExecution {
      message: prompt.message,
      handle,
    });
    if !prompt.replies.is_empty() {
      let response = serde_json::to_value(PromptResponse::new(prompt.message.to_string()))?;
      for reply in prompt.replies.drain(..) {
        reply.respond(response.clone())?;
      }
    }
    Ok(registration)
  }

  /// Only a matching, live submission may publish usage or an answer.
  /// Taking the execution fences every subsequent completion for this ID.
  pub fn finish(&mut self, message: MessageId, outcome: TurnOutcome) -> Option<Result<String>> {
    self.active.take_if(|turn| turn.message == message)?;
    self.thread.turn_usage = outcome.usage;
    Some(match outcome.disposition {
      Terminal::Completed(text) => Ok(text),
      Terminal::Failed(error) => Err(error.into()),
    })
  }

  pub fn active_message(&self) -> Option<MessageId> {
    self.active.as_ref().map(|turn| turn.message)
  }

  pub fn cancel(&mut self) -> Result<bool> {
    let running = self.active.take().is_some();
    for pending in self.held.drain(..) {
      for reply in pending.replies {
        reply.respond_with_error(sdk::Error::request_cancelled())?;
      }
    }
    Ok(running)
  }
}

impl Session<Submission> {
  /// An accepted key always returns its original receipt. Retries of a
  /// queued key share its FIFO position, even when the queue is full.
  pub fn submit(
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
          return Ok(
            responder.respond_with_error(sdk::Error::new(-32000, "Too many pending retries"))?,
          );
        }
        held.replies.push(responder);
        return Ok(());
      }
    }
    self.enqueue(submission, Some(responder))
  }

  /// The history snapshot must exclude this insertion, even on cold resume.
  pub fn commit(
    &mut self,
    database: &ThreadStore,
    admission: Admission<Submission>,
  ) -> Result<(CommittedPrompt, SessionUpdate, Value)> {
    let Admission {
      session,
      message,
      submission,
      replies,
    } = admission;
    ensure!(self.thread.id == session, "wrong admission session");
    let conversation = self.thread.working_copy(database)?;
    let checkpoint = database.checkpoint(self.thread.id)?;
    let plan = PromptPlan::standalone(text(&submission.blocks));
    let update = SessionUpdate::UserMessage(
      schema::UserMessage::new(message.to_string()).content(submission.blocks),
    );
    self
      .thread
      .append(database, message, submission.key.as_ref(), &update)?;
    Ok((
      CommittedPrompt {
        session,
        message,
        plan,
        conversation,
        checkpoint,
        replies,
      },
      update,
      submission.source,
    ))
  }

  pub fn fail(&self, database: &ThreadStore, active: MessageId, code: &str) -> Result<()> {
    database.stop(self.thread.id, active, code, Some(&self.thread.turn_usage))
  }

  pub fn record_answer(
    &mut self,
    database: &ThreadStore,
    active: MessageId,
    answer: String,
    checkpoint: Option<&crate::compaction::CompactionCheckpoint>,
  ) -> Result<SessionUpdate> {
    let message = MessageId::random();
    let update = SessionUpdate::AgentMessage(
      schema::AgentMessage::new(message.to_string()).content(vec![answer.into()]),
    );
    let projected = crate::thread::project(&update)?;
    database.complete(
      self.thread.id,
      active,
      message,
      &update,
      &self.thread.turn_usage,
      checkpoint,
    )?;
    self.thread.remember(projected);
    Ok(update)
  }

  /// Request cancellation only withdraws one waiter before insertion.
  pub fn withdraw(&mut self, id: &schema::RequestId) -> Result<bool> {
    for held in &mut self.held {
      if let Some(index) = held.replies.iter().position(|reply| reply.id() == id) {
        held
          .replies
          .remove(index)
          .respond_with_error(sdk::Error::request_cancelled())?;
        self.held.retain(|held| !held.replies.is_empty());
        return Ok(true);
      }
    }
    Ok(false)
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use futures_util::future::Abortable;
  use rig::message::Message;
  use serde_json::json;

  fn completed() -> TurnOutcome {
    TurnOutcome {
      usage: Default::default(),
      checkpoint: None,
      disposition: Terminal::Completed("answer".into()),
    }
  }

  fn session() -> Result<(ThreadStore, Session<Submission>)> {
    let database = ThreadStore::new(rusqlite::Connection::open_in_memory()?, "profile".into())?;
    let id = SessionId::random();
    database.create(id, std::path::Path::new("/"), None)?;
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
    conversation.enqueue(Submission::from_request(request).unwrap(), None)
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
    assert!(database.messages(original.thread.id)?.is_empty());
    assert!(other_store.messages(other.thread.id)?.is_empty());
    queue(&mut original, "one")?;
    let head = original.next_admission().unwrap();
    let (mut prompt, _, _) = original.commit(&database, head)?;
    assert!(other.install(&mut prompt).is_err());
    assert!(!other.is_running());
    let _registration = original.install(&mut prompt)?;
    assert!(original.is_running());
    Ok(())
  }

  #[tokio::test]
  async fn rejected_task_commit_cannot_start_a_turn() -> Result<()> {
    let (_, fixture) = session()?;
    let mut task = Session::new(SessionId::random(), fixture.model);
    task.enqueue(PromptPlan::standalone("test".into()), None)?;
    let head = task.next_admission().unwrap();
    let (sender, mut events) = tokio::sync::mpsc::channel(1);
    let mut host = crate::AcpThread::default();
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
    let (result, rejected) = tokio::join!(head.commit(&mut host, &sender), reject);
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
    let (mut first, _, source) = session.commit(&database, head)?;
    let _registration = session.install(&mut first)?;
    assert!(first.conversation.messages().is_empty());
    assert_eq!(source, json!({"path":"src/secret"}));
    assert_eq!(first.plan.turns, 8);
    assert_eq!(first.plan.message()?, Message::user("question\none"));
    assert!(session.next_admission().is_none());
    assert_eq!(database.messages(session.thread.id)?.len(), 1);

    let answer = session.finish(first.message, completed()).unwrap()?;
    session.record_answer(&database, first.message, answer, None)?;
    let head = session.next_admission().unwrap();
    let (mut second, _, _) = session.commit(&database, head)?;
    let _second_registration = session.install(&mut second)?;
    assert_eq!(
      second
        .conversation
        .into_messages()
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
    let head = session.next_admission().unwrap();
    let (mut first, _, _) = session.commit(&database, head)?;
    let registration = session.install(&mut first)?;
    database.stop(session.thread.id, first.message, "cancelled", None)?;
    assert!(session.cancel()?);
    assert!(
      Abortable::new(async { panic!("cancelled task polled") }, registration)
        .await
        .is_err()
    );
    assert!(session.next_admission().is_none());

    let mut resumed = Session::new(session.thread.id, session.model.clone());
    assert_eq!(
      database.receipt(resumed.thread.id, &IdempotencyKey::new("one")?)?,
      Some(first.message.to_string())
    );
    assert_eq!(
      database.receipt(resumed.thread.id, &IdempotencyKey::new("two")?)?,
      None
    );
    assert!(resumed.next_admission().is_none());
    queue(&mut resumed, "two")?;
    let head = resumed.next_admission().unwrap();
    let (mut second, _, _) = resumed.commit(&database, head)?;
    let _second_registration = resumed.install(&mut second)?;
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
