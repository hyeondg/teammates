use std::path::PathBuf;

use anyhow::Result;
use clap::Parser;

#[derive(Parser)]
#[command(version, about = "Run a Rig profile as a standalone ACP v2 endpoint")]
struct Options {
    #[arg(long)]
    profile_key: String,
    /// Private transcript database, separate from the workspace.
    #[arg(long)]
    state: PathBuf,
}

#[tokio::main]
async fn main() -> Result<()> {
    let options = Options::parse();
    agent::acp_server::serve(&options.profile_key, &options.state).await
}
