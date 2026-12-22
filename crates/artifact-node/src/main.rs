//! The Radicle Artifact node: see `artifact-node.example.toml`.
use std::path::PathBuf;

use anyhow::Result;
use clap::Parser;
use ghostrack_artifact_node::{LOG_FILTER, config::Config, run};

#[derive(Parser)]
#[command(
    version,
    about = "Radicle Artifact node: a local cache before an optional backing store, served over HTTP behind the platform's proxy and over iroh"
)]
struct Args {
    /// TOML configuration file.
    #[arg(long, default_value = "/etc/ghostrack/artifact-node.toml")]
    config: PathBuf,
    /// Only check that this binary reads the configuration, then exit.
    #[arg(long)]
    check_config: bool,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        // No colour codes where the output is no terminal (journald).
        .with_ansi(std::io::IsTerminal::is_terminal(&std::io::stdout()))
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new(LOG_FILTER)),
        )
        .init();
    let args = Args::parse();
    let config = Config::load(&args.config)?;
    if args.check_config {
        return Ok(());
    }
    run(config).await
}
