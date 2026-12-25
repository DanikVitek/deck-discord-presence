use core::net::SocketAddr;
use core::time::Duration;
use std::path::{
    Path,
    PathBuf,
};
use std::sync::Arc;

use anyhow::Result;
use parking_lot::RwLock;
use tokio::sync::mpsc;
use tokio::task::{
    self,
    JoinHandle,
};
use tokio::time;
use tokio_util::sync::CancellationToken;
use tracing::{
    error,
    info,
    warn,
};

use crate::autostart::{
    self,
    AutostartMode,
};
use crate::config::PcConfig;
use crate::control::{
    ControlAction,
    run_control_server,
};
use crate::detectable::DetectableDb;
use crate::discovery::run_discovery_responder;
use crate::err_chain;
use crate::server::{
    ServerContext,
    run_tcp_server,
};
use crate::state::DaemonState;
use crate::stub_manager::StubManager;
use crate::tray::{
    self,
    TrayAction,
    format_pin,
    send_pin_notification,
};

struct BackgroundServices {
    discovery: Option<JoinHandle<()>>,
    control: JoinHandle<()>,
    server: JoinHandle<()>,
}

impl BackgroundServices {
    async fn join_all(self) {
        if let Err(err) = self.server.await {
            warn!(error = %err, "TCP relay server task ended abnormally");
        }
        if let Err(err) = self.control.await {
            warn!(error = %err, "control server task ended abnormally");
        }
        if let Some(task) = self.discovery
            && let Err(err) = task.await
        {
            warn!(error = %err, "discovery responder task ended abnormally");
        }
    }
}

fn notify_pin_in_background(pin: String, minutes: u64) {
    tokio::spawn(async move {
        send_pin_notification(&pin, minutes).await;
    });
}

async fn init_daemon_state(
    config: &PcConfig,
    data_dir: &Path,
    open_pair_on_start: bool,
) -> Result<(Arc<DaemonState>, Arc<RwLock<DetectableDb>>, String)> {
    let db = DetectableDb::load_or_fetch(data_dir, config.detectable_db_ttl_hours).await?;
    let initial_db_count = db.len();
    let autostart_enabled = task::spawn_blocking(autostart::is_any_enabled)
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

    Ok((state, Arc::new(RwLock::new(db)), hostname))
}

fn spawn_background_services(
    discovery_port: Option<u16>,
    tcp_addr: SocketAddr,
    runtime_dir: &Path,
    server_ctx: Arc<ServerContext>,
    stub_manager: StubManager,
    ctrl_tx: mpsc::Sender<ControlAction>,
    shutdown: &CancellationToken,
) -> BackgroundServices {
    let discovery = discovery_port.map(|port| {
        let st = Arc::clone(&server_ctx.state);
        let tok = shutdown.child_token();
        tokio::spawn(async move {
            if let Err(err) = run_discovery_responder(port, st, tok).await {
                warn!(error = %err_chain(&err), "UDP discovery responder exited");
            }
        })
    });

    let control = {
        let st = Arc::clone(&server_ctx.state);
        let rdir: PathBuf = runtime_dir.to_path_buf();
        let tok = shutdown.child_token();
        tokio::spawn(async move {
            if let Err(err) = run_control_server(&rdir, st, ctrl_tx, tok).await {
                warn!(error = %err_chain(&err), "control server exited");
            }
        })
    };

    let server = {
        let tok = shutdown.child_token();
        tokio::spawn(async move {
            if let Err(err) = run_tcp_server(tcp_addr, server_ctx, stub_manager, tok).await {
                error!(error = %err_chain(&err), "TCP relay server failed");
            }
        })
    };

    BackgroundServices {
        discovery,
        control,
        server,
    }
}

async fn toggle_autostart(state: &DaemonState) {
    let outcome = task::spawn_blocking(|| {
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
            state.update_snapshot(|s| {
                if s.autostart_enabled == current {
                    s.autostart_enabled = !current;
                    true
                } else {
                    false
                }
            });
        }
        Ok((_current, Err(err))) => {
            warn!(error = %err_chain(&err), "failed toggling auto-start from tray");
        }
        Err(err) => {
            warn!(error = %err, "auto-start toggle task failed");
        }
    }
}

async fn handle_tray_action(
    action: TrayAction,
    data_dir: &Path,
    db: &RwLock<DetectableDb>,
    state: &DaemonState,
) -> bool {
    match action {
        TrayAction::OpenPairing => {
            let pin = state.open_pairing_window(Duration::from_mins(5));
            info!(pin = %format_pin(&pin), "pairing window opened from tray");
            notify_pin_in_background(pin, 5);
            false
        }
        TrayAction::RefreshDb => {
            if let Err(err) = DetectableDb::refresh_shared(data_dir, db, state).await {
                warn!(error = %err_chain(&err), "failed refreshing Discord detectable DB");
            }
            false
        }
        TrayAction::ToggleAutostart => {
            toggle_autostart(state).await;
            false
        }
        TrayAction::Quit => {
            info!("quit requested from tray");
            true
        }
    }
}

async fn handle_control_action(
    ctrl: ControlAction,
    data_dir: &Path,
    db: &RwLock<DetectableDb>,
    state: &DaemonState,
) {
    match ctrl {
        ControlAction::RefreshDb { reply } => {
            let res = DetectableDb::refresh_shared(data_dir, db, state).await;
            let _ = reply.send(res);
        }
        ControlAction::PairingOpened { pin, minutes } => {
            info!(pin = %format_pin(&pin), minutes, "pairing window opened via CLI");
            notify_pin_in_background(pin, minutes);
        }
    }
}

async fn run_event_loop(
    data_dir: &Path,
    db: &RwLock<DetectableDb>,
    state: &DaemonState,
    tray_rx: &mut mpsc::Receiver<TrayAction>,
    ctrl_rx: &mut mpsc::Receiver<ControlAction>,
) {
    let mut pairing_tick = time::interval(Duration::from_secs(5));
    pairing_tick.set_missed_tick_behavior(time::MissedTickBehavior::Skip);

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
                if handle_tray_action(action, data_dir, db, state).await {
                    break;
                }
            },
            Some(ctrl) = ctrl_rx.recv() => {
                handle_control_action(ctrl, data_dir, db, state).await;
            },
        }
    }
}

/// Runs the PC relay daemon until interrupted or quit from the system tray.
pub async fn run_daemon(
    config_path: &Path,
    runtime_dir: &Path,
    open_pair_on_start: bool,
    no_tray: bool,
) -> Result<()> {
    let config = PcConfig::load_or_create(config_path).await?;
    let data_dir = PcConfig::default_data_dir()?;
    let (state, db, hostname) = init_daemon_state(&config, &data_dir, open_pair_on_start).await?;

    let tcp_port = config.tcp_port;
    let discovery_port = config.discovery_port;
    let enable_discovery = config.enable_discovery;
    let enable_tray = config.enable_tray;
    let tcp_addr = SocketAddr::new(config.bind_addr, tcp_port);

    let stub_manager = StubManager::new(
        data_dir.join("stubs"),
        config.stub_mode,
        config.stub_binary_override,
    );
    let server_ctx = Arc::new(ServerContext {
        state: Arc::clone(&state),
        db: Arc::clone(&db),
        custom_mappings: config.custom_mappings,
        discord_ipc_override: config.discord_ipc_override,
        heartbeat_timeout: Duration::from_secs(config.heartbeat_timeout_secs),
        cache_dir: data_dir,
    });
    let cache_dir_ctx = Arc::clone(&server_ctx);

    let shutdown = CancellationToken::new();
    let (tray_tx, mut tray_rx) = mpsc::channel::<TrayAction>(16);
    let (ctrl_tx, mut ctrl_rx) = mpsc::channel::<ControlAction>(16);

    if enable_tray
        && !no_tray
        && let Err(err) = cfg_select! {
            target_os = "linux" => {
                tray::linux::spawn(Arc::clone(&state), tray_tx, shutdown.child_token()).await
            }
            target_os = "windows" => {
                tray::windows::spawn(&state, tray_tx, shutdown.child_token()).await
            }
            _ => {{
                let _ = (&tray_tx, &shutdown);
                Ok(())
            }}
        }
    {
        warn!(error = %err_chain(&err), "system tray unavailable; continuing headless");
    }

    let services = spawn_background_services(
        enable_discovery.then_some(discovery_port),
        tcp_addr,
        runtime_dir,
        server_ctx,
        stub_manager,
        ctrl_tx,
        &shutdown,
    );

    info!(
        hostname = %hostname,
        config = %config_path.display(),
        tcp_port,
        discovery_port,
        "deck-discord-pc started"
    );

    run_event_loop(
        &cache_dir_ctx.cache_dir,
        &db,
        &state,
        &mut tray_rx,
        &mut ctrl_rx,
    )
    .await;

    shutdown.cancel();
    services.join_all().await;
    Ok(())
}
