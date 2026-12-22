use anyhow::Result;
use clap::Subcommand;
use protocol::RunId;
use serde_json::json;
use store::Archive;

#[derive(Subcommand)]
pub enum Action {
    /// List historical runs for this workspace.
    Runs,
    /// Page through the transcript in sequence order.
    Events {
        #[arg(value_parser = crate::parse_run_id)]
        run_id: RunId,
        #[arg(long, default_value_t = 0)]
        after: u64,
        #[arg(long, default_value_t = 50)]
        limit: usize,
    },
    /// Read the evidence captured for a historical run.
    Context {
        #[arg(value_parser = crate::parse_run_id)]
        run_id: RunId,
    },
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
            Self::Runs => json!({"runs": archive.runs()?}),
            Self::Events {
                run_id,
                after,
                limit,
            } => archive.events(&run_id, &after.to_string(), limit)?,
            Self::Context { run_id } => archive.context(&run_id)?,
            Self::Search { query, limit } => json!({"events": archive.search(&query, limit)?}),
        };
        println!("{value}");
        Ok(())
    }
}
