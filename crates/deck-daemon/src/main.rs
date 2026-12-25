use std::io;
use std::path::PathBuf;

use anyhow::Result;
use clap::Parser;
use deck_discord_deck::runtime::{
    DaemonOptions,
    run_daemon,
};
use directories::ProjectDirs;
use tracing_subscriber::EnvFilter;

#[derive(Debug, Parser)]
#[command(
    name = "deck-discord-deck",
    about = "Steam Deck daemon for the Discord activity relay"
)]
struct Cli {
    /// Directory containing persistent `settings.json`.
    #[arg(long)]
    settings_dir: Option<PathBuf>,
    /// Decky plugin installation root directory (used to locate `bin/deck-discord-pipe-bridge.exe`).
    #[arg(long)]
    plugin_dir: Option<PathBuf>,
    /// Reserved diagnostic log directory accepted for Decky supervisor compatibility.
    #[arg(long)]
    log_dir: Option<PathBuf>,
    /// Override runtime directory for `discord-ipc-0`.
    #[arg(long)]
    runtime_dir: Option<PathBuf>,
    /// Run without reading NDJSON RPC commands from stdin.
    #[arg(long)]
    standalone: bool,
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    // Always write tracing logs to stderr so stdout stays pure NDJSON for Decky.
    tracing_subscriber::fmt()
        .with_writer(io::stderr)
        .with_env_filter(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| EnvFilter::new("info,deck_discord_deck=debug")),
        )
        .init();

    let cli = Cli::parse();
    let _ = cli.log_dir;
    let project_dirs = ProjectDirs::from("dev", "deck-discord-presence", "deck-discord-presence");
    let settings_dir = cli.settings_dir.unwrap_or_else(|| {
        project_dirs.as_ref().map_or_else(
            || PathBuf::from(".config/deck-discord-presence"),
            |dirs| dirs.config_dir().to_path_buf(),
        )
    });
    let data_dir = project_dirs.as_ref().map_or_else(
        || settings_dir.clone(),
        |dirs| dirs.data_local_dir().to_path_buf(),
    );

    run_daemon(DaemonOptions {
        settings_dir,
        plugin_dir: cli.plugin_dir,
        runtime_dir: cli.runtime_dir,
        data_dir,
        standalone: cli.standalone,
    })
    .await
}
