use anyhow::Result;
use clap::Subcommand;
use protocol::ExecutionSessionId;
use serde_json::json;
use store::Archive;

#[derive(Subcommand)]
pub enum Action {
  /// List historical sessions for this workspace.
  Sessions,
  /// Page through the transcript in sequence order.
  Events {
    #[arg(value_parser = crate::execution_session_id)]
    session_id: ExecutionSessionId,
    #[arg(long, default_value_t = 0)]
    after: u64,
    #[arg(long, default_value_t = 50)]
    limit: usize,
  },
  /// Read the evidence captured for a historical run.
  Context { run_id: String },
  /// Search historical events for literal terms.
  Search {
    query: String,
    #[arg(long, default_value_t = 50)]
    limit: usize,
  },
}

impl Action {
  pub fn run(self, archive: Archive) -> Result<()> {
    let value = match self {
      Self::Sessions => json!({"sessions": archive.sessions()?}),
      Self::Events {
        session_id,
        after,
        limit,
      } => archive.events(&session_id, &after.to_string(), limit)?,
      Self::Context { run_id } => archive.context(&run_id)?,
      Self::Search { query, limit } => json!({"events": archive.search(&query, limit)?}),
    };
    println!("{value}");
    Ok(())
  }
}
