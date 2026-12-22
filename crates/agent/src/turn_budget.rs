//! One submission owns all reservations. A provider attempt and an admitted
//! invocation consume different limits. Neither is refunded after dispatch.
use anyhow::{Context, Result, ensure};

pub(super) struct TurnBudget {
    max_attempts: usize,
    attempts: usize,
    remaining_tools: usize,
    last_batch: usize,
}

impl TurnBudget {
    pub fn new(max_attempts: usize, max_tools: usize) -> Self {
        Self {
            max_attempts,
            attempts: 0,
            remaining_tools: max_tools,
            last_batch: 0,
        }
    }

    /// Attempts are submission-wide. The caller advances the logical round
    /// only after applying a complete batch, never when reserving an attempt.
    pub fn can_attempt(&self) -> bool {
        self.attempts < self.max_attempts
    }

    /// A summary must leave at least one attempt for the answer.
    pub fn can_compact(&self) -> bool {
        self.max_attempts.saturating_sub(self.attempts) >= 2
    }

    pub fn reserve_attempt(&mut self) -> Result<usize> {
        ensure!(
            self.attempts < self.max_attempts,
            crate::execution::ExecutionError::Budget
        );
        self.attempts += 1;
        Ok(self.attempts)
    }

    pub fn last_batch(&self) -> usize {
        self.last_batch
    }
}

impl acp_tool::BatchBudget for TurnBudget {
    /// Also used by the external ACP host, whose provider attempts are opaque.
    fn reserve_batch(&mut self, round: usize, count: usize) -> Result<()> {
        ensure!(
            self.last_batch < round && round <= self.max_attempts,
            crate::execution::ExecutionError::Budget
        );
        self.remaining_tools = self
            .remaining_tools
            .checked_sub(count)
            .context(crate::execution::ExecutionError::Budget)?;
        self.last_batch = round;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use acp_tool::BatchBudget;

    use super::*;

    #[test]
    fn attempt_reservations_do_not_advance_rounds_or_refund_invocations() -> Result<()> {
        let mut budget = TurnBudget::new(2, 2);
        assert_eq!(budget.reserve_attempt()?, 1);
        assert_eq!(budget.reserve_attempt()?, 2);
        assert!(budget.reserve_attempt().is_err());
        assert_eq!(budget.last_batch(), 0);
        assert!(budget.reserve_batch(1, 3).is_err());
        budget.reserve_batch(1, 2)?;
        assert!(budget.reserve_batch(1, 1).is_err());
        assert!(budget.reserve_batch(2, 1).is_err());
        Ok(())
    }
}
