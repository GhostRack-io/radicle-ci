use std::path::PathBuf;

use anyhow::Context as _;
use clap::Parser;

#[derive(Parser)]
struct Args {
    #[arg(long, default_value = "/etc/ghostrack/ci-source.toml")]
    config: PathBuf,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt::init();
    let args = Args::parse();
    let config = std::fs::read_to_string(&args.config).context("read CI source node config")?;
    ghostrack_ci_source_node::run(toml::from_str(&config)?).await
}
