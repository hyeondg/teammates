//! A connection is the sole poller. Dropping it drops every future, including
//! acknowledgement, permission and provider waits. No detached turn can publish.
use agent_client_protocol::v2::schema::SessionId;
use anyhow::{Context, Result};
use futures_util::future::{Abortable, BoxFuture};
use futures_util::stream::FuturesUnordered;
use futures_util::{FutureExt, StreamExt};
use protocol::MessageId;
use tokio::sync::mpsc;

use crate::AgentEvent;
use crate::model_execution_loop::TurnOutcome;
use crate::native_agent::{NativeAgent, NativeProfile};
use crate::prompt::PromptPlan;
use crate::session::CommittedPrompt;
use crate::thread::Thread;
use crate::thread_environment::ThreadEnvironment;

pub(super) struct Completion {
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
    pub(super) fn start(
        &mut self,
        prompt: CommittedPrompt,
        bind: impl FnOnce() -> Result<ThreadEnvironment> + Send + 'static,
    ) -> Result<()> {
        let id = prompt.session.clone();
        let registration = self
            .native
            .session(&id)
            .context("missing session")?
            .install(&prompt)?;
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
    pub(super) fn finish(
        &mut self,
        completion: Completion,
    ) -> Option<(SessionId, MessageId, TurnOutcome)> {
        let session = self.native.session(&completion.session)?;
        session
            .finish(completion.message, completion.outcome)
            .map(|result| (completion.session, completion.message, result))
    }

    pub(super) async fn next_completion(&mut self) -> Option<Completion> {
        loop {
            if let Some(completion) = self.running.next().await? {
                return Some(completion);
            }
        }
    }
}

impl NativeAgentConnection<PromptPlan, ()> {
    pub async fn submit(
        &mut self,
        id: SessionId,
        plan: PromptPlan,
        environment: ThreadEnvironment,
        events: &mpsc::Sender<AgentEvent>,
    ) -> Result<TurnOutcome> {
        let session = self.native.session(&id).context("missing task session")?;
        session.enqueue(plan)?;
        let head = session.next_admission().context("task session busy")?;
        let prompt = head.commit(events).await?;
        self.start(prompt, move || Ok(environment))?;
        let completion = self.next_completion().await.context("cancelled")?;
        let (_, _, outcome) = self.finish(completion).context("stale task completion")?;
        Ok(outcome)
    }
}
