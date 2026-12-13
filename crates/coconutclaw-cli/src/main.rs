use anyhow::Result;
use clap::{Args, Parser, Subcommand};
use coconutclaw_config::CliOverrides;
use std::path::PathBuf;

mod approval;
mod cancel;
mod commands;
mod context;
mod delivery;
mod loops;
mod machine;
mod markers;
mod recovery;
mod scheduler;
mod scheduling;
mod service;
mod session;
mod store;
mod telegram;
mod telegram_ui;
#[cfg(test)]
mod test_runtime;
mod turn;
mod types;
mod util;
mod wording;

pub(crate) use types::*;

// Re-exports from sub-modules for backward compatibility
#[allow(unused_imports)]
pub(crate) use cancel::{CancelRouter, cancel_marker_path, clear_cancel_marker};
pub(crate) use util::{command_exists, iso_now, resolve_instance_path, shorten_log_text};

use crate::store::Store;

#[derive(Parser, Debug)]
#[command(
    name = "coconutclaw",
    version,
    about = "Run CoconutClaw and manage local tasks"
)]
struct Cli {
    #[arg(long, global = true)]
    data_dir: Option<PathBuf>,
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand, Debug)]
enum Commands {
    /// Process one request, then exit.
    Once(TurnArgs),
    /// Listen for Telegram requests and scheduled tasks.
    Run(TurnArgs),
    /// Check local setup without contacting Telegram or Codex.
    Doctor(DoctorArgs),
    /// Manage the background service for this user.
    Service(ServiceArgs),
    /// Create and manage scheduled tasks.
    Schedule(commands::schedule::ScheduleArgs),
    /// Join this machine to a Worker and run the tasks it sends.
    Machine(machine::Args),
}

#[derive(Args, Debug, Clone)]
struct DoctorArgs {
    #[arg(long)]
    json: bool,
}

#[derive(Args, Debug, Clone)]
struct TurnArgs {
    #[arg(long)]
    inject_text: Option<String>,
    #[arg(long)]
    inject_file: Option<PathBuf>,
    #[arg(long)]
    chat_id: Option<String>,
}

#[derive(Args, Debug, Clone)]
struct ServiceArgs {
    #[command(subcommand)]
    action: ServiceAction,
}

#[derive(Subcommand, Debug, Clone)]
enum ServiceAction {
    Install,
    Start,
    Stop,
    Status,
    Uninstall,
}

fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .with_writer(std::io::stderr)
        .init();

    let cli = Cli::parse();
    let overrides = CliOverrides {
        data_dir: cli.data_dir.clone(),
    };

    if let Commands::Machine(args) = &cli.command {
        return machine::run(&overrides, args);
    }
    if let Commands::Doctor(args) = &cli.command {
        let cfg = coconutclaw_config::preview_runtime_config(&overrides)?;
        return commands::run_doctor(&cfg, args);
    }
    let cfg = coconutclaw_config::load_runtime_config(&overrides)?;
    let command = cli.command;

    // Administrative calendar edits use SQLite transactions, not execution
    // ownership. They must remain available while the single core is running.
    if let Commands::Schedule(args) = &command {
        let store = Store::open(&cfg)?;
        println!(
            "{}",
            commands::schedule::run(&cfg, &store, args, chrono::Utc::now())?
        );
        return Ok(());
    }
    if let Commands::Service(args) = &command {
        return service::run_service(&cfg, &overrides, args.clone());
    }

    let _instance_lock = cfg.acquire_instance_lock()?;
    let mut store = Store::open(&cfg)?;

    match command {
        Commands::Once(args) => commands::run_once(&cfg, &mut store, &args),
        Commands::Run(args) => commands::run_run(&cfg, &mut store, &args),
        Commands::Doctor(_) => unreachable!("doctor handled before layout/lock/store setup"),
        Commands::Service(_) => unreachable!("service command handled before lock/store setup"),
        Commands::Schedule(_) => unreachable!("calendar command handled before execution lock"),
        Commands::Machine(_) => unreachable!("machine commands run without the local runtime"),
    }
}
#[cfg(test)]
#[path = "main_integration_test.rs"]
mod tests;
