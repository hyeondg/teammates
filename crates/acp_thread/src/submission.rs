use agent_client_protocol::v2::schema::{self, StateUpdate, StopReason};
use anyhow::{Context, Result, bail, ensure};

/// One prompt per automation session. The insertion receipt and the terminal
/// idle notification are independent and can arrive in either order.
#[derive(Default)]
pub(super) struct Submission {
  receipt: Option<schema::MessageId>,
  active: bool,
  idle: Option<schema::IdleStateUpdate>,
}

impl Submission {
  pub(super) fn state(&mut self, state: StateUpdate) {
    match state {
      StateUpdate::Running(_) | StateUpdate::RequiresAction(_) => {
        self.idle = None;
        self.active = true;
      }
      StateUpdate::Idle(idle) if self.active => self.idle = Some(idle),
      _ => (),
    }
  }

  pub(super) async fn accept(
    &mut self,
    receipt: schema::PromptResponse,
    acknowledgement: impl Future<Output = Result<()>>,
  ) -> Result<()> {
    ensure!(self.receipt.is_none(), "duplicate prompt receipt");
    acknowledgement.await?;
    self.receipt = Some(receipt.message_id);
    Ok(())
  }

  pub(super) fn complete(&self) -> bool {
    self.receipt.is_some() && self.idle.is_some()
  }

  pub(super) fn finish(self) -> Result<()> {
    ensure!(self.receipt.is_some(), "missing prompt receipt");
    let idle = self.idle.context("missing ACP completion")?;
    match idle.stop_reason {
      Some(StopReason::EndTurn) | None => Ok(()),
      Some(StopReason::Error(failure)) => {
        let message = failure
          .error
          .as_ref()
          .map_or("agent error", |error| error.message.as_str());
        bail!("ACP session/prompt failed: {message}")
      }
      Some(reason) => bail!("agent stopped: {reason:?}"),
    }
  }
}
