//! Standalone ACP admission. Only this host has retries and protocol waiters.
use agent_client_protocol::v2::Responder;
use agent_client_protocol::{self as sdk};
use anyhow::{Result, ensure};
use protocol::{MessageId, RandomId};
use sdk::v2::schema::{
    self, ContentBlock, IdempotencyKey, PromptRequest, PromptResponse, SessionUpdate,
};
use serde_json::Value;

use super::{Admission, CommittedPrompt, Rejection, Session};
use crate::prompt::PromptPlan;
use crate::thread::text;
use crate::thread_store::ThreadStore;

const MAX_WAITERS: usize = 64;

/// A standalone submission contains user text and optional delegated source
/// metadata. No task, instructions, policy or limits can enter through ACP.
pub(crate) struct Submission {
    replies: Vec<Responder>,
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
            replies: Vec::new(),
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

impl Admission<Submission> {
    pub fn take_replies(&mut self) -> Vec<Responder> {
        std::mem::take(&mut self.submission.replies)
    }
}

impl Session<Submission> {
    pub fn cancel(&mut self) -> Result<bool> {
        let running = self.active.take().is_some();
        for pending in self.held.drain(..) {
            for reply in pending.replies {
                reply.respond_with_error(sdk::Error::request_cancelled())?;
            }
        }
        Ok(running)
    }

    /// An accepted key always returns its original receipt. Retries of a
    /// queued key share its FIFO position, even when the queue is full.
    pub fn submit(
        &mut self,
        database: &ThreadStore,
        submission: Submission,
        responder: Responder,
    ) -> Result<()> {
        if let Some(key) = &submission.key {
            if let Some(message) = database.receipt(&self.thread.id, key)? {
                return Ok(responder.respond(serde_json::to_value(PromptResponse::new(message))?)?);
            }
            if let Some(held) = self.held.iter_mut().find(|held| held.key == submission.key) {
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
        match self.enqueue(submission) {
            Ok(queued) => queued.replies.push(responder),
            Err(error) => responder.respond_with_error(sdk::Error::new(
                match error {
                    Rejection::ModelUnavailable => -32602,
                    Rejection::QueueFull => -32000,
                },
                error.to_string(),
            ))?,
        }
        Ok(())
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
        } = admission;
        ensure!(self.thread.id == session, "wrong admission session");
        let conversation = self.thread.working_copy(database)?;
        let checkpoint = database.checkpoint(&self.thread.id)?;
        let plan = PromptPlan::standalone(text(&submission.blocks));
        let update = SessionUpdate::UserMessage(
            schema::UserMessage::new(message.to_string()).content(submission.blocks),
        );
        self.thread
            .append(database, message, submission.key.as_ref(), &update)?;
        Ok((
            CommittedPrompt {
                session,
                message,
                plan,
                conversation,
                checkpoint,
            },
            update,
            submission.source,
        ))
    }

    pub fn fail(&self, database: &ThreadStore, active: MessageId, code: &str) -> Result<()> {
        database.stop(&self.thread.id, active, code, Some(&self.thread.turn_usage))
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
            &self.thread.id,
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
                held.replies
                    .remove(index)
                    .respond_with_error(sdk::Error::request_cancelled())?;
                self.held.retain(|held| !held.replies.is_empty());
                return Ok(true);
            }
        }
        Ok(false)
    }
}
