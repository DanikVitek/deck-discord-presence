use std::net::{
    IpAddr,
    SocketAddr,
};
use std::path::{
    Path,
    PathBuf,
};
use std::sync::Arc;
use std::time::Duration;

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
use parking_lot::{
    Mutex,
    RwLock,
};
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
    about = "PC daemon for the Steam Deck → PC Discord activity relay (Options 2 + 3)"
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
            if let ControlReply::Status { snapshot } = reply {
                println!("{}", serde_json::to_string_pretty(&snapshot)?);
            }
            Ok(())
        }
        Commands::Config { action } => handle_config(&config_path, action),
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

fn handle_config(config_path: &Path, action: ConfigAction) -> Result<()> {
    match action {
        ConfigAction::Path => {
            println!("{}", config_path.display());
        }
        ConfigAction::ShowToken => {
            let cfg = PcConfig::load_or_create(config_path)?;
            println!("{}", cfg.auth_token);
        }
        ConfigAction::ResetToken => {
            let mut cfg = PcConfig::load_or_create(config_path)?;
            cfg.auth_token = auth::generate_token_hex();
            cfg.save(config_path)?;
            println!("Auth token rotated. Re-pair your Steam Deck to reconnect.");
        }
    }
    Ok(())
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
    let config = PcConfig::load_or_create(config_path)?;
    let data_dir = PcConfig::default_data_dir()?;
    let stubs_root = data_dir.join("stubs");
    let db = DetectableDb::load_or_fetch(&data_dir, config.detectable_db_ttl_hours).await?;
    let initial_db_count = db.len();
    let autostart_enabled = autostart::is_enabled(AutostartMode::Systemd);

    let state = DaemonState::new(
        config.pc_id.clone(),
        config.effective_hostname(),
        config.tcp_port,
        config.auth_token.clone(),
        initial_db_count,
        autostart_enabled,
    );

    if open_pair_on_start {
        let pin = state.open_pairing_window(Duration::from_mins(5));
        info!(pin = %format_pin(&pin), "pairing window open for 5 minutes");
        println!("Pairing window open for 5 min — PIN: {}", format_pin(&pin));
        send_pin_notification(&pin, 5);
    }

    let db = Arc::new(RwLock::new(db));
    let stub_manager = Arc::new(Mutex::new(StubManager::new(
        stubs_root,
        config.stub_mode.clone(),
        config.stub_binary_override.clone(),
    )));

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
        hostname = %config.effective_hostname(),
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
                if state.snapshot().pairing_pin.is_some() {
                    state.update_snapshot(|_| {});
                }
            },
            Some(action) = tray_rx.recv() => {
                match action {
                    TrayAction::OpenPairing => {
                        let pin = state.open_pairing_window(Duration::from_mins(5));
                        info!(pin = %format_pin(&pin), "pairing window opened from tray");
                        send_pin_notification(&pin, 5);
                    },
                    TrayAction::RefreshDb => {
                        refresh_db_into(&data_dir, &db, &state).await;
                    },
                    TrayAction::ToggleAutostart => {
                        let current = autostart::is_enabled(AutostartMode::Systemd);
                        let res = if current {
                            autostart::disable(AutostartMode::Systemd)
                        } else {
                            autostart::enable(AutostartMode::Systemd)
                        };
                        match res {
                            Ok(()) => {
                                state.update_snapshot(|s| s.autostart_enabled = !current);
                            },
                            Err(err) => {
                                warn!(error = %err, "failed toggling auto-start from tray");
                            },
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
                        let res = DetectableDb::fetch_and_save(&data_dir).await.map(|new_db| {
                            let count = new_db.len();
                            *db.write() = new_db;
                            state.update_snapshot(|s| s.detectable_db_count = count);
                            count
                        });
                        let _ = reply.send(res);
                    },
                    ControlAction::PairingOpened { pin, minutes } => {
                        info!(pin = %format_pin(&pin), minutes, "pairing window opened via CLI");
                        send_pin_notification(&pin, minutes);
                    },
                }
            },
        }
    }

    shutdown.cancel();
    stub_manager.lock().stop_stub();
    let _ = server_task.await;
    let _ = control_task.await;
    if let Some(task) = discovery_task {
        let _ = task.await;
    }
    Ok(())
}

async fn refresh_db_into(
    data_dir: &Path,
    db: &Arc<RwLock<DetectableDb>>,
    state: &Arc<DaemonState>,
) {
    match DetectableDb::fetch_and_save(data_dir).await {
        Ok(new_db) => {
            let count = new_db.len();
            *db.write() = new_db;
            state.update_snapshot(|s| s.detectable_db_count = count);
        }
        Err(err) => {
            warn!(error = %err, "failed refreshing Discord detectable DB");
        }
    }
}
