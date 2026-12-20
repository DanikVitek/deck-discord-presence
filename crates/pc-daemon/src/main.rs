use core::net::{
    IpAddr,
    SocketAddr,
};
use core::time::Duration;
use std::path::{
    Path,
    PathBuf,
};
use std::sync::Arc;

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
    ControlAction,
    ControlCommand,
    ControlReply,
    run_control_server,
    send_command,
};
use deck_discord_pc::detectable::DetectableDb;
use deck_discord_pc::discovery::run_discovery_responder;
use deck_discord_pc::rpc_presence::RpcPresenceManager;
use deck_discord_pc::server::{
    ServerContext,
    run_tcp_server,
};
use deck_discord_pc::state::DaemonState;
use deck_discord_pc::stub_manager::StubManager;
use deck_discord_pc::tray::{
    TrayAction,
    format_pin,
    send_pin_notification,
    spawn_tray,
};
use deck_discord_protocol::auth;
use parking_lot::RwLock;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::{
    error,
    info,
    warn,
};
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

#[tokio::main]
async fn main() -> Result<()> {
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
    let runtime_dir = PcConfig::default_runtime_dir()?;

    match cli.command.unwrap_or(Commands::Run {
        pair: false,
        no_tray: false,
    }) {
        Commands::Run { pair, no_tray } => {
            run_daemon(&config_path, &runtime_dir, pair, no_tray).await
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
        Commands::Autostart { action } => handle_autostart(action),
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
        Commands::Config { action } => handle_config(&config_path, action).await,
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
            println!("{}", cfg.auth_token);
        }
        ConfigAction::ResetToken => {
            let mut cfg = PcConfig::load_or_create(config_path).await?;
            cfg.auth_token = auth::generate_token_hex();
            cfg.save(config_path).await?;
            println!("Auth token rotated. Re-pair your Steam Deck to reconnect.");
        }
    }
    Ok(())
}

fn notify_pin_in_background(pin: String, minutes: u64) {
    tokio::spawn(async move {
        send_pin_notification(&pin, minutes).await;
    });
}

#[expect(
    clippy::too_many_lines,
    reason = "daemon startup wiring and main shutdown select loop"
)]
async fn run_daemon(
    config_path: &Path,
    runtime_dir: &Path,
    open_pair_on_start: bool,
    no_tray: bool,
) -> Result<()> {
    let config = PcConfig::load_or_create(config_path).await?;
    let data_dir = PcConfig::default_data_dir()?;
    let stubs_root = data_dir.join("stubs");
    let db = DetectableDb::load_or_fetch(&data_dir, config.detectable_db_ttl_hours).await?;
    let initial_db_count = db.len();
    let autostart_enabled = tokio::task::spawn_blocking(autostart::is_any_enabled)
        .await
        .unwrap_or(false);
    let hostname = config.effective_hostname().await;

    let state = DaemonState::new(
        config.pc_id.clone(),
        hostname.clone(),
        config.tcp_port,
        config.auth_token.clone(),
        initial_db_count,
        autostart_enabled,
    );

    if open_pair_on_start {
        let pin = state.open_pairing_window(Duration::from_mins(5));
        info!(pin = %format_pin(&pin), "pairing window open for 5 minutes");
        println!("Pairing window open for 5 min — PIN: {}", format_pin(&pin));
        notify_pin_in_background(pin, 5);
    }

    let db = Arc::new(RwLock::new(db));
    let stub_manager = Arc::new(tokio::sync::Mutex::new(StubManager::new(
        stubs_root,
        config.stub_mode.clone(),
        config.stub_binary_override.clone(),
    )));
    let rpc_presence = Arc::new(tokio::sync::Mutex::new(RpcPresenceManager::new()));

    let bind_ip: IpAddr = config
        .bind_addr
        .parse()
        .with_context(|| format!("invalid bind_addr `{}`", config.bind_addr))?;
    let tcp_addr = SocketAddr::new(bind_ip, config.tcp_port);

    let shutdown = CancellationToken::new();
    let server_ctx = Arc::new(ServerContext {
        state: Arc::clone(&state),
        db: Arc::clone(&db),
        stub_manager: Arc::clone(&stub_manager),
        rpc_presence: Arc::clone(&rpc_presence),
        custom_mappings: config.custom_mappings.clone(),
        discord_ipc_override: config.discord_ipc_override.clone(),
        heartbeat_timeout: Duration::from_secs(config.heartbeat_timeout_secs),
        cache_dir: data_dir.clone(),
    });

    let (tray_tx, mut tray_rx) = mpsc::channel::<TrayAction>(16);
    let (ctrl_tx, mut ctrl_rx) = mpsc::channel::<ControlAction>(16);

    if config.enable_tray && !no_tray {
        spawn_tray(Arc::clone(&state), tray_tx, shutdown.child_token()).await;
    }

    let discovery_task = if config.enable_discovery {
        let st = Arc::clone(&state);
        let tok = shutdown.child_token();
        let port = config.discovery_port;
        Some(tokio::spawn(async move {
            if let Err(err) = run_discovery_responder(port, st, tok).await {
                warn!(error = %err, "UDP discovery responder exited");
            }
        }))
    } else {
        None
    };

    let control_task = {
        let st = Arc::clone(&state);
        let rdir = runtime_dir.to_path_buf();
        let tok = shutdown.child_token();
        tokio::spawn(async move {
            if let Err(err) = run_control_server(&rdir, st, ctrl_tx, tok).await {
                warn!(error = %err, "control server exited");
            }
        })
    };

    let server_task = {
        let tok = shutdown.child_token();
        tokio::spawn(async move {
            if let Err(err) = run_tcp_server(tcp_addr, server_ctx, tok).await {
                error!(error = %err, "TCP relay server failed");
            }
        })
    };

    info!(
        hostname = %hostname,
        config = %config_path.display(),
        tcp_port = config.tcp_port,
        discovery_port = config.discovery_port,
        "deck-discord-pc started"
    );

    let mut pairing_tick = tokio::time::interval(Duration::from_secs(5));
    pairing_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        tokio::select! {
            ctrl_c = tokio::signal::ctrl_c() => {
                if ctrl_c.is_ok() {
                    info!("received shutdown signal");
                }
                break;
            },
            _ = pairing_tick.tick() => {
                state.refresh_pairing_countdown();
            },
            Some(action) = tray_rx.recv() => {
                match action {
                    TrayAction::OpenPairing => {
                        let pin = state.open_pairing_window(Duration::from_mins(5));
                        info!(pin = %format_pin(&pin), "pairing window opened from tray");
                        notify_pin_in_background(pin, 5);
                    },
                    TrayAction::RefreshDb => {
                        if let Err(err) = DetectableDb::refresh_shared(&data_dir, &db, &state).await {
                            warn!(error = %err, "failed refreshing Discord detectable DB");
                        }
                    },
                    TrayAction::ToggleAutostart => {
                        let outcome = tokio::task::spawn_blocking(|| {
                            let current = autostart::is_any_enabled();
                            let res = if current {
                                autostart::disable_all()
                            } else {
                                autostart::enable(AutostartMode::Systemd)
                            };
                            (current, res)
                        })
                        .await;
                        match outcome {
                            Ok((current, Ok(()))) => {
                                state.update_snapshot(|s| s.autostart_enabled = !current);
                            }
                            Ok((_current, Err(err))) => {
                                warn!(error = %err, "failed toggling auto-start from tray");
                            }
                            Err(err) => {
                                warn!(error = %err, "auto-start toggle task failed");
                            }
                        }
                    },
                    TrayAction::Quit => {
                        info!("quit requested from tray");
                        break;
                    },
                }
            },
            Some(ctrl) = ctrl_rx.recv() => {
                match ctrl {
                    ControlAction::RefreshDb { reply } => {
                        let res = DetectableDb::refresh_shared(&data_dir, &db, &state).await;
                        let _ = reply.send(res);
                    },
                    ControlAction::PairingOpened { pin, minutes } => {
                        info!(pin = %format_pin(&pin), minutes, "pairing window opened via CLI");
                        notify_pin_in_background(pin, minutes);
                    },
                }
            },
        }
    }

    shutdown.cancel();
    stub_manager.lock().await.stop_stub().await;
    rpc_presence.lock().await.stop().await;
    let _ = server_task.await;
    let _ = control_task.await;
    if let Some(task) = discovery_task {
        let _ = task.await;
    }
    Ok(())
}
