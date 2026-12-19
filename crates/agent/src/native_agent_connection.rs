//! A connection is the sole poller. Dropping it drops every future, including
//! acknowledgement, permission and provider waits. No detached turn can publish.
use crate::{
  AcpThread, AgentEvent, PromptPlan,
  delegated_workspace::DelegatedWorkspace,
  model_execution_loop::TurnOutcome,
  native_agent::{NativeAgent, NativeProfile},
  session::{CommittedPrompt, Submission},
  stdio::{Input, Standalone},
  thread::Thread,
  thread_environment::ThreadEnvironment,
};
use agent_client_protocol::v2::schema::{self, SessionUpdate, StateUpdate, StopReason};
use anyhow::{Context, Result};
use futures_util::{
  FutureExt, StreamExt,
  future::{Abortable, BoxFuture},
  stream::FuturesUnordered,
};
use protocol::{MessageId, RandomId, SessionId};
use tokio::sync::mpsc;

struct Completion {
  session: SessionId,
  message: MessageId,
  outcome: TurnOutcome,
}

pub(super) struct NativeAgentConnection<P, H> {
  pub native: NativeAgent<P>,
  pub host: H,
  running: FuturesUnordered<BoxFuture<'static, Option<Completion>>>,
}

impl<P, H> NativeAgentConnection<P, H> {
  pub fn new(profile: NativeProfile, host: H) -> Self {
    Self {
      native: NativeAgent::new(profile),
      host,
      running: FuturesUnordered::new(),
    }
  }

  /// Both hosts hand over a committed queue head. Only owned data crosses
  /// the await boundary. Even delegated tool setup runs under the abort handle.
  fn start(
    &mut self,
    mut prompt: CommittedPrompt,
    bind: impl FnOnce() -> Result<ThreadEnvironment> + Send + 'static,
  ) -> Result<()> {
    let id = prompt.session;
    let registration = self
      .native
      .session(id)
      .context("missing session")?
      .install(&mut prompt)?;
    let profile = self.native.profile.clone();
    self.running.push(
      async move {
        let work = async move {
          let driver = bind().and_then(|environment| {
            Thread::start_turn(
              &profile,
              prompt.message,
              prompt.plan,
              prompt.conversation,
              prompt.checkpoint,
              environment,
            )
          });
          match driver {
            Ok(driver) => driver.drive().await,
            Err(error) => TurnOutcome::failed(error),
          }
        };
        let outcome = Abortable::new(work, registration).await.ok()?;
        Some(Completion {
          session: id,
          message: prompt.message,
          outcome,
        })
      }
      .boxed(),
    );
    Ok(())
  }

  /// Completion is consumed once. A detached or cancelled A cannot append
  /// to B, emit its idle state or advance its queue, even after a resume.
  fn finish(&mut self, completion: Completion) -> Option<(SessionId, Result<String>)> {
    let session = self.native.session(completion.session)?;
    session
      .finish(completion.message, completion.outcome)
      .map(|result| (completion.session, result))
  }
}

impl NativeAgentConnection<PromptPlan, AcpThread> {
  pub async fn submit(
    &mut self,
    id: SessionId,
    plan: PromptPlan,
    environment: ThreadEnvironment,
    events: &mpsc::Sender<AgentEvent>,
  ) -> Result<String> {
    let session = self.native.session(id).context("missing task session")?;
    session.enqueue(plan, None)?;
    let head = session.next_admission().context("task session busy")?;
    // The owner is the only durable authority. The admission owns its
    // payload while waiting, with no outstanding session borrow.
    let prompt = head.commit(&mut self.host, events).await?;
    self.start(prompt, move || Ok(environment))?;
    self
      .host
      .update(SessionUpdate::StateUpdate(StateUpdate::Running(
        schema::RunningStateUpdate::new(),
      )))?;
    let completion = self.running.next().await.flatten().context("cancelled")?;
    let (_, result) = self.finish(completion).context("stale task completion")?;
    let answer = result?;
    self.host.update(SessionUpdate::AgentMessage(
      schema::AgentMessage::new(MessageId::random().to_string()).content(vec![answer.into()]),
    ))?;
    self
      .host
      .update(SessionUpdate::StateUpdate(StateUpdate::Idle(
        schema::IdleStateUpdate::new().stop_reason(StopReason::EndTurn),
      )))?;
    std::mem::take(&mut self.host).finish()
  }
}

impl NativeAgentConnection<Submission, Standalone> {
  pub async fn drive(mut self, mut inbox: mpsc::Receiver<Input>) -> Result<()> {
    loop {
      tokio::select! {
        _ = self.host.client.incoming_closed() => break,
        input = inbox.recv() => match input {
          Some(Input::Request(message, responder)) => self.request(message, *responder)?,
          Some(Input::Cancel(id)) => self.cancel(id)?,
          Some(Input::Withdraw(id)) => self.native.withdraw(&id)?,
          None => break,
        },
        Some(output) = self.running.next(), if !self.running.is_empty() => {
          if let Some(completion) = output {
            self.publish(completion)?;
          }
        }
      }
    }
    Ok(())
  }

  fn publish(&mut self, mut completion: Completion) -> Result<()> {
    let active = completion.message;
    let checkpoint = completion.outcome.checkpoint.take();
    let Some((id, result)) = self.finish(completion) else {
      return Ok(());
    };
    let session = self.native.session(id).context("missing session")?;
    let committed = result.and_then(|answer| {
      session
        .record_answer(&self.host.store, active, answer, checkpoint.as_ref())
        .context("answer_commit_failed")
    });
    if let Err(error) = &committed {
      session.fail(&self.host.store, active, &error.to_string())?;
    }
    let reason = match committed {
      Ok(update) => {
        self.update(&id, update)?;
        StopReason::EndTurn
      }
      Err(error) => StopReason::Error(
        schema::ErrorStopReason::new().error(schema::Error::new(-32603, error.to_string())),
      ),
    };
    self.state(&id, Some(reason))?;
    self.advance(id)
  }

  pub fn advance(&mut self, id: SessionId) -> Result<()> {
    let session = self.native.session(id).context("missing session")?;
    let Some(head) = session.next_admission() else {
      return Ok(());
    };
    let (prompt, update, source) = session.commit(&self.host.store, head)?;
    let grants = self.host.grants.clone();
    let client = self.host.client.clone();
    let capabilities = self
      .host
      .capabilities
      .clone()
      .context("missing initialization")?;
    let journal = self.host.store.journal(id, prompt.message);
    self.start(prompt, move || {
      DelegatedWorkspace::bind(id, client, &source, &capabilities, grants, journal)
    })?;
    self.update(&id, update)?;
    self.state(&id, None)
  }

  pub fn cancel(&mut self, id: SessionId) -> Result<()> {
    if let Some(session) = self.native.session(id) {
      if let Some(message) = session.active_message() {
        self.host.store.stop(id, message, "cancelled", None)?;
      }
      if session.cancel()? {
        self.state(&id, Some(StopReason::Cancelled))?;
      }
    }
    Ok(())
  }
}
