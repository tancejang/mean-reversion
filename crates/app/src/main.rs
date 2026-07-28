use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use domain::config::AppConfig;

mod backtest_runner;
mod indicators;
mod live_runner;
mod sim;

#[derive(Debug, Parser)]
#[command(name = "mean-reversion")]
#[command(about = "BTCUSDT layered mean-reversion engine")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    ValidateConfig,
    Backtest {
        #[arg(long, default_value_t = 30)]
        days: i64,
    },
    Live,
}

#[tokio::main]
async fn main() -> Result<()> {
    dotenvy::dotenv().ok();
    let cli = Cli::parse();
    let cfg = AppConfig::from_env().context("config load failed")?;
    tracing_subscriber::fmt()
        .with_env_filter(cfg.runtime.log_level.clone())
        .init();

    match cli.command {
        Command::ValidateConfig => {
            backtest_runner::validate_config(&cfg).await?;
            tracing::info!("configuration is valid");
        }
        Command::Backtest { days } => backtest_runner::run(cfg, days).await?,
        Command::Live => live_runner::run(cfg).await?,
    }
    Ok(())
}
