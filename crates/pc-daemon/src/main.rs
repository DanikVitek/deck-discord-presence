use std::path::{
    Path,
    PathBuf,
};

use anyhow::{
    Context,
    Result,
};
use clap::{
    Parser,
    Subcommand,
};
use deck_discord_pc::autostart::{
    self,
    AutostartMode,
};
use deck_discord_pc::config::PcConfig;
use deck_discord_pc::control::{
    ControlCommand,
    ControlReply,
    send_command,
};
use deck_discord_pc::detectable::DetectableDb;
use deck_discord_pc::runtime::run_daemon;
use deck_discord_pc::tray::format_pin;
use deck_discord_protocol::auth;
use tokio::runtime::Builder;
use tracing_subscriber::EnvFilter;

#[derive(Debug, Parser)]
#[command(
    name = "deck-discord-pc",
    about = "PC daemon for the Steam Deck → PC Discord activity relay"
)]
struct Cli {
    /// Override path to `config.toml`.
    #[arg(long, global = true)]
    config: Option<PathBuf>,

    #[command(subcommand)]
    command: Option<Commands>,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Run the background relay daemon (default when no subcommand is given).
    Run {
        /// Immediately open a 5-minute 6-digit pairing window on startup.
        #[arg(long)]
        pair: bool,
        /// Disable the system tray icon (headless mode).
        #[arg(long)]
        no_tray: bool,
    },
    /// Open a temporary 6-digit pairing window on the running daemon.
    Pair {
        /// Duration of the pairing window in minutes (1–30).
        #[arg(long, default_value_t = 5)]
        minutes: u64,
    },
    /// Configure OS login auto-start.
    Autostart {
        #[command(subcommand)]
        action: AutostartAction,
    },
    /// Force-refresh the cached Discord detectable applications database.
    RefreshDb,
    /// Show status of the running daemon.
    Status,
    /// Inspect or rotate configuration values.
    Config {
        #[command(subcommand)]
        action: ConfigAction,
    },
}

#[derive(Debug, Clone, Copy, Subcommand)]
enum AutostartAction {
    Enable {
        /// Linux login startup backend (`systemd` or `xdg`). Ignored on Windows.
        #[arg(long, value_enum, default_value_t = AutostartMode::Systemd)]
        mode: AutostartMode,
    },
    Disable {
        #[arg(long, value_enum, default_value_t = AutostartMode::Systemd)]
        mode: AutostartMode,
    },
    Status {
        #[arg(long, value_enum, default_value_t = AutostartMode::Systemd)]
        mode: AutostartMode,
    },
}

#[derive(Debug, Clone, Copy, Subcommand)]
enum ConfigAction {
    Path,
    ShowToken,
    ResetToken,
}

fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| EnvFilter::new("info,deck_discord_pc=debug")),
        )
        .init();

    let cli = Cli::parse();
    let config_path = match cli.config {
        Some(path) => path,
        None => PcConfig::default_config_path()?,
    };
    let command = cli.command.unwrap_or(Commands::Run {
        pair: false,
        no_tray: false,
    });

    match command {
        Commands::Autostart { action } => return handle_autostart(action),
        Commands::Config {
            action: ConfigAction::Path,
        } => {
            println!("{}", config_path.display());
            return Ok(());
        }
        _ => {}
    }

    let runtime = Builder::new_current_thread()
        .enable_all()
        .build()
        .context("failed to initialize async runtime")?;
    runtime.block_on(run_async_command(command, &config_path))
}

async fn run_async_command(command: Commands, config_path: &Path) -> Result<()> {
    let runtime_dir = PcConfig::default_runtime_dir()?;

    match command {
        Commands::Run { pair, no_tray } => {
            run_daemon(config_path, &runtime_dir, pair, no_tray).await
        }
        Commands::Pair { minutes } => {
            let reply = send_command(&runtime_dir, &ControlCommand::Pair { minutes }).await?;
            match reply {
                ControlReply::PairingOpened { pin, minutes } => {
                    println!(
                        "Pairing window open for {minutes} min — PIN: {}",
                        format_pin(&pin)
                    );
                }
                ControlReply::Error { message } => anyhow::bail!("{message}"),
                _ => anyhow::bail!("unexpected daemon reply"),
            }
            Ok(())
        }
        Commands::RefreshDb => match send_command(&runtime_dir, &ControlCommand::RefreshDb).await {
            Ok(ControlReply::DbRefreshed { count }) => {
                println!("Refreshed Discord detectable DB ({count} entries).");
                Ok(())
            }
            Ok(ControlReply::Error { message }) => anyhow::bail!("{message}"),
            Ok(_) => anyhow::bail!("unexpected daemon reply"),
            Err(_) => {
                let data_dir = PcConfig::default_data_dir()?;
                let db = DetectableDb::fetch_and_save(&data_dir).await?;
                println!(
                    "No running daemon; refreshed disk cache directly ({} entries).",
                    db.len()
                );
                Ok(())
            }
        },
        Commands::Status => {
            let reply = send_command(&runtime_dir, &ControlCommand::Status).await?;
            match reply {
                ControlReply::Status { snapshot } => {
                    println!("{}", serde_json::to_string_pretty(&snapshot)?);
                }
                ControlReply::Error { message } => anyhow::bail!("{message}"),
                _ => anyhow::bail!("unexpected daemon reply"),
            }
            Ok(())
        }
        Commands::Config { action } => handle_config(config_path, action).await,
        Commands::Autostart { .. } => Ok(()),
    }
}

fn handle_autostart(action: AutostartAction) -> Result<()> {
    match action {
        AutostartAction::Enable { mode } => {
            autostart::enable(mode)?;
            println!("Auto-start enabled.");
        }
        AutostartAction::Disable { mode } => {
            autostart::disable(mode)?;
            println!("Auto-start disabled.");
        }
        AutostartAction::Status { mode } => {
            let enabled = autostart::is_enabled(mode);
            println!("Auto-start enabled: {enabled}");
        }
    }
    Ok(())
}

async fn handle_config(config_path: &Path, action: ConfigAction) -> Result<()> {
    match action {
        ConfigAction::Path => {
            println!("{}", config_path.display());
        }
        ConfigAction::ShowToken => {
            let cfg = PcConfig::load_or_create(config_path).await?;
            println!("{}", cfg.auth_token.as_str());
        }
        ConfigAction::ResetToken => {
            let mut cfg = PcConfig::load_or_create(config_path).await?;
            cfg.auth_token = auth::generate_token();
            cfg.save(config_path).await?;
            println!("Auth token rotated. Re-pair your Steam Deck to reconnect.");
        }
    }
    Ok(())
}
