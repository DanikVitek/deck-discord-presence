use core::time::Duration;
use std::path::{
    Path,
    PathBuf,
};
use std::sync::Arc;

use anyhow::Result;
use clap::Parser;
use deck_discord_deck::config::DeckConfig;
use deck_discord_deck::control::{
    RpcOutbound,
    RpcRequest,
};
use deck_discord_deck::ipc_listener::{
    IpcRegistry,
    default_unix_socket_path,
    run_ipc_listeners,
};
use deck_discord_deck::lan_client::{
    discover_pcs,
    pair_with_pc,
    run_connection_loop,
};
use deck_discord_deck::proc_watcher::scan_running_game;
use deck_discord_deck::proton_bridge::ProtonBridgeManager;
use deck_discord_deck::state::{
    ConfigView,
    ConnectionState,
    DeckState,
};
use deck_discord_deck::steam::SteamLibraryIndex;
use deck_discord_protocol::{
    ClientMessage,
    Frame,
};
use parking_lot::Mutex;
use serde::Deserialize;
use serde_json::json;
use tokio::io::{
    AsyncBufReadExt,
    AsyncWriteExt,
    BufReader,
};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::{
    info,
    warn,
};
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
    /// Directory for diagnostic log files (keeps stdout strictly clean NDJSON).
    #[arg(long)]
    log_dir: Option<PathBuf>,
    /// Override runtime directory for `discord-ipc-0`.
    #[arg(long)]
    runtime_dir: Option<PathBuf>,
    /// Run without reading NDJSON RPC commands from stdin.
    #[arg(long)]
    standalone: bool,
}

#[derive(Debug, Default, Deserialize)]
struct ConfigPatch {
    enabled: Option<bool>,
    stub_relay_enabled: Option<bool>,
    ipc_tunnel_enabled: Option<bool>,
    proton_auto_bridge: Option<bool>,
    poll_interval_ms: Option<u64>,
    ipc_bridge_port: Option<u16>,
    device_name: Option<String>,
}

#[derive(Debug, Deserialize)]
struct PairParams {
    host: String,
    port: u16,
    pin: String,
}

#[derive(Debug, Deserialize)]
struct ManualConnectParams {
    host: String,
    port: u16,
    token: String,
}

#[expect(
    clippy::too_many_lines,
    reason = "CLI initialization, worker startup, and NDJSON RPC event loop"
)]
#[tokio::main]
async fn main() -> Result<()> {
    // Always write tracing logs to stderr so stdout stays pure NDJSON for Decky.
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| EnvFilter::new("info,deck_discord_deck=debug")),
        )
        .init();

    let cli = Cli::parse();
    let project_dirs =
        directories::ProjectDirs::from("dev", "deck-discord-presence", "deck-discord-presence");
    let settings_dir = cli.settings_dir.unwrap_or_else(|| {
        project_dirs.as_ref().map_or_else(
            || PathBuf::from(".config/deck-discord-presence"),
            |d| d.config_dir().to_path_buf(),
        )
    });
    let data_dir = project_dirs.as_ref().map_or_else(
        || settings_dir.clone(),
        |d| d.data_local_dir().to_path_buf(),
    );
    let _ = cli.log_dir;

    let config = DeckConfig::load_or_create(&settings_dir)?;
    let bridge_mgr = Arc::new(Mutex::new(ProtonBridgeManager::new(
        cli.plugin_dir.as_deref(),
        &data_dir,
        config.ipc_bridge_port,
    )));
    let (launch_option, bridge_available) = {
        let guard = bridge_mgr.lock();
        (guard.launch_option_command(), guard.is_available())
    };

    let state = DeckState::new(&config, launch_option, bridge_available);
    let registry = IpcRegistry::new();
    let unix_socket_path = default_unix_socket_path(cli.runtime_dir.as_deref());
    let shutdown = CancellationToken::new();

    // Outbound channel carrying control and IPC frames to the active LAN session.
    let (to_lan_tx, mut to_lan_rx) = mpsc::channel::<Frame>(256);
    let (conn_out_tx, conn_out_rx) = mpsc::channel::<Frame>(256);

    // Indirection channel so LAN/IPC workers can restart cleanly when config changes.
    let forward_tx = Arc::new(Mutex::new(Some(conn_out_tx)));
    let forward_ref = Arc::clone(&forward_tx);
    let forward_shutdown = shutdown.child_token();
    tokio::spawn(async move {
        loop {
            tokio::select! {
                () = forward_shutdown.cancelled() => break,
                frame = to_lan_rx.recv() => {
                    let Some(frame) = frame else { break };
                    let target = forward_ref.lock().clone();
                    if let Some(tx) = target {
                        let _ = tx.send(frame).await;
                    }
                },
            }
        }
    });

    let workers = spawn_workers(
        &config,
        &state,
        &registry,
        &unix_socket_path,
        &to_lan_tx,
        conn_out_rx,
        &shutdown,
    );

    let mut runtime = DaemonRuntime {
        config,
        settings_dir,
        state,
        registry,
        unix_socket_path,
        to_lan_tx,
        forward_tx,
        bridge_mgr,
        workers,
        shutdown,
    };

    // Spawn /proc watcher loop (game detection + Proton auto-bridge trigger).
    let watcher_task = tokio::spawn(run_proc_watcher_loop(
        Arc::clone(&runtime.state),
        runtime.to_lan_tx.clone(),
        Arc::clone(&runtime.bridge_mgr),
        runtime.shutdown.child_token(),
    ));

    // Spawn stdout NDJSON writer for Decky supervisor.
    let (stdout_tx, mut stdout_rx) = mpsc::channel::<RpcOutbound>(64);
    if !cli.standalone {
        let mut state_rx = runtime.state.subscribe();
        let event_tx = stdout_tx.clone();
        let event_shutdown = runtime.shutdown.child_token();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    () = event_shutdown.cancelled() => break,
                    changed = state_rx.changed() => {
                        if changed.is_err() {
                            break;
                        }
                        let snap = state_rx.borrow().clone();
                        if let Ok(val) = serde_json::to_value(snap) {
                            let _ = event_tx.send(RpcOutbound::state_changed(val)).await;
                        }
                    },
                }
            }
        });

        let writer_shutdown = runtime.shutdown.child_token();
        tokio::spawn(async move {
            let mut stdout = tokio::io::stdout();
            loop {
                tokio::select! {
                    () = writer_shutdown.cancelled() => break,
                    item = stdout_rx.recv() => {
                        let Some(msg) = item else { break };
                        if let Ok(mut bytes) = serde_json::to_vec(&msg) {
                            bytes.push(b'\n');
                            if stdout.write_all(&bytes).await.is_err() {
                                break;
                            }
                            let _ = stdout.flush().await;
                        }
                    },
                }
            }
        });
    }

    if cli.standalone {
        info!("deck-discord-deck running in standalone mode");
        let _ = tokio::signal::ctrl_c().await;
    } else {
        let mut lines = BufReader::new(tokio::io::stdin()).lines();
        loop {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => break,
                line = lines.next_line() => {
                    let Ok(Some(raw)) = line else {
                        info!("stdin closed; shutting down deck-discord-deck");
                        break;
                    };
                    if raw.trim().is_empty() {
                        continue;
                    }
                    let Ok(req) = serde_json::from_str::<RpcRequest>(&raw) else {
                        continue;
                    };
                    let should_quit = req.method == "shutdown";
                    let reply = runtime.handle_rpc(req).await;
                    let _ = stdout_tx.send(reply).await;
                    if should_quit {
                        break;
                    }
                },
            }
        }
    }

    runtime.shutdown.cancel();
    runtime.workers.cancel_and_wait().await;
    runtime.bridge_mgr.lock().stop();
    let _ = watcher_task.await;
    Ok(())
}

struct WorkerHandles {
    token: CancellationToken,
    lan_task: Option<tokio::task::JoinHandle<()>>,
    ipc_task: Option<tokio::task::JoinHandle<()>>,
}

impl WorkerHandles {
    async fn cancel_and_wait(&mut self) {
        self.token.cancel();
        if let Some(t) = self.lan_task.take() {
            let _ = t.await;
        }
        if let Some(t) = self.ipc_task.take() {
            let _ = t.await;
        }
    }
}

fn spawn_workers(
    config: &DeckConfig,
    state: &Arc<DeckState>,
    registry: &Arc<IpcRegistry>,
    unix_socket_path: &Path,
    to_lan_tx: &mpsc::Sender<Frame>,
    conn_out_rx: mpsc::Receiver<Frame>,
    parent_shutdown: &CancellationToken,
) -> WorkerHandles {
    let token = parent_shutdown.child_token();

    if !config.enabled {
        state.update(|s| {
            s.connection_state = ConnectionState::Disabled;
            s.pc_stub_running = false;
            s.pc_rpc_fallback_active = false;
            s.pc_ipc_active_channels = 0;
        });
        return WorkerHandles {
            token,
            lan_task: None,
            ipc_task: None,
        };
    }

    let lan_task = if config.is_paired() {
        let cfg = config.clone();
        let st = Arc::clone(state);
        let reg = Arc::clone(registry);
        let tok = token.clone();
        Some(tokio::spawn(run_connection_loop(
            cfg,
            st,
            reg,
            conn_out_rx,
            tok,
        )))
    } else {
        state.update(|s| {
            s.connection_state = ConnectionState::NotPaired;
            s.last_error = None;
        });
        None
    };

    let ipc_task = if config.ipc_tunnel_enabled && config.is_paired() {
        let sock = unix_socket_path.to_path_buf();
        let port = config.ipc_bridge_port;
        let reg = Arc::clone(registry);
        let tx = to_lan_tx.clone();
        let st = Arc::clone(state);
        let tok = token.clone();
        Some(tokio::spawn(async move {
            if let Err(err) = run_ipc_listeners(sock, port, reg, tx, st, tok).await {
                warn!(error = %err, "Discord IPC listener exited");
            }
        }))
    } else {
        None
    };

    WorkerHandles {
        token,
        lan_task,
        ipc_task,
    }
}

struct DaemonRuntime {
    config: DeckConfig,
    settings_dir: PathBuf,
    state: Arc<DeckState>,
    registry: Arc<IpcRegistry>,
    unix_socket_path: PathBuf,
    to_lan_tx: mpsc::Sender<Frame>,
    forward_tx: Arc<Mutex<Option<mpsc::Sender<Frame>>>>,
    bridge_mgr: Arc<Mutex<ProtonBridgeManager>>,
    workers: WorkerHandles,
    shutdown: CancellationToken,
}

impl DaemonRuntime {
    fn state_reply(&self, id: u64) -> RpcOutbound {
        match serde_json::to_value(self.state.snapshot()) {
            Ok(v) => RpcOutbound::ok(id, v),
            Err(err) => RpcOutbound::err(id, err.to_string()),
        }
    }

    async fn restart_workers(&mut self) {
        self.workers.cancel_and_wait().await;
        let (new_tx, new_rx) = mpsc::channel::<Frame>(256);
        *self.forward_tx.lock() = Some(new_tx);
        self.state.update(|s| {
            s.config = ConfigView::from(&self.config);
        });
        self.workers = spawn_workers(
            &self.config,
            &self.state,
            &self.registry,
            &self.unix_socket_path,
            &self.to_lan_tx,
            new_rx,
            &self.shutdown,
        );
    }

    async fn handle_rpc(&mut self, req: RpcRequest) -> RpcOutbound {
        match req.method.as_str() {
            "get_state" => self.state_reply(req.id),
            "discover_pcs" => {
                match discover_pcs(self.config.discovery_port, Duration::from_secs(3)).await {
                    Ok(pcs) => match serde_json::to_value(pcs) {
                        Ok(v) => RpcOutbound::ok(req.id, v),
                        Err(err) => RpcOutbound::err(req.id, err.to_string()),
                    },
                    Err(err) => RpcOutbound::err(req.id, err.to_string()),
                }
            }
            "pair_pc" => self.rpc_pair_pc(req.id, req.params).await,
            "connect_manual" => self.rpc_connect_manual(req.id, req.params).await,
            "unpair_pc" => self.rpc_unpair_pc(req.id).await,
            "update_config" => self.rpc_update_config(req.id, req.params).await,
            "refresh_pc_db" => {
                if let Ok(frame) = Frame::client_message(&ClientMessage::RefreshDetectableDb) {
                    let _ = self.to_lan_tx.send(frame).await;
                }
                RpcOutbound::ok(req.id, json!({ "requested": true }))
            }
            "get_launch_option_cmd" => {
                let cmd = self.bridge_mgr.lock().launch_option_command();
                RpcOutbound::ok(req.id, json!({ "command": cmd }))
            }
            "shutdown" => RpcOutbound::ok(req.id, json!({ "ok": true })),
            other => RpcOutbound::err(req.id, format!("unknown method `{other}`")),
        }
    }

    async fn rpc_pair_pc(&mut self, id: u64, params: serde_json::Value) -> RpcOutbound {
        let params: PairParams = match serde_json::from_value(params) {
            Ok(p) => p,
            Err(err) => return RpcOutbound::err(id, err.to_string()),
        };
        match pair_with_pc(
            &params.host,
            params.port,
            &params.pin,
            &self.config.device_name,
        )
        .await
        {
            Ok(paired) => {
                self.config.pc_host = Some(params.host);
                self.config.pc_port = params.port;
                self.config.pc_hostname = Some(paired.pc_hostname);
                self.config.pc_os = Some(paired.pc_os);
                self.config.auth_token = Some(paired.auth_token);
                self.config.enabled = true;
                if let Err(err) = self.config.save(&self.settings_dir) {
                    return RpcOutbound::err(id, err.to_string());
                }
                self.restart_workers().await;
                self.state_reply(id)
            }
            Err(err) => RpcOutbound::err(id, err.to_string()),
        }
    }

    async fn rpc_connect_manual(&mut self, id: u64, params: serde_json::Value) -> RpcOutbound {
        let params: ManualConnectParams = match serde_json::from_value(params) {
            Ok(p) => p,
            Err(err) => return RpcOutbound::err(id, err.to_string()),
        };
        self.config.pc_host = Some(params.host);
        self.config.pc_port = params.port;
        self.config.auth_token = Some(params.token);
        self.config.enabled = true;
        if let Err(err) = self.config.save(&self.settings_dir) {
            return RpcOutbound::err(id, err.to_string());
        }
        self.restart_workers().await;
        self.state_reply(id)
    }

    async fn rpc_unpair_pc(&mut self, id: u64) -> RpcOutbound {
        self.config.pc_host = None;
        self.config.pc_hostname = None;
        self.config.pc_os = None;
        self.config.auth_token = None;
        if let Err(err) = self.config.save(&self.settings_dir) {
            return RpcOutbound::err(id, err.to_string());
        }
        self.restart_workers().await;
        self.state.update(|s| {
            s.pc_matched_game = None;
            s.pc_discord_app_id = None;
            s.pc_stub_path = None;
            s.pc_stub_running = false;
            s.pc_rpc_fallback_active = false;
            s.pc_ipc_active_channels = 0;
        });
        self.state_reply(id)
    }

    async fn rpc_update_config(&mut self, id: u64, params: serde_json::Value) -> RpcOutbound {
        let patch: ConfigPatch = match serde_json::from_value(params) {
            Ok(p) => p,
            Err(err) => return RpcOutbound::err(id, err.to_string()),
        };
        if let Some(v) = patch.enabled {
            self.config.enabled = v;
        }
        if let Some(v) = patch.stub_relay_enabled {
            self.config.stub_relay_enabled = v;
        }
        if let Some(v) = patch.ipc_tunnel_enabled {
            self.config.ipc_tunnel_enabled = v;
        }
        if let Some(v) = patch.proton_auto_bridge {
            self.config.proton_auto_bridge = v;
        }
        if let Some(v) = patch.poll_interval_ms {
            self.config.poll_interval_ms = v;
        }
        if let Some(v) = patch.ipc_bridge_port {
            self.config.ipc_bridge_port = v;
        }
        if let Some(v) = patch.device_name {
            self.config.device_name = v;
        }
        self.config.sanitize();
        if let Err(err) = self.config.save(&self.settings_dir) {
            return RpcOutbound::err(id, err.to_string());
        }
        let new_launch_opt = {
            let mut mgr = self.bridge_mgr.lock();
            mgr.update_port(self.config.ipc_bridge_port);
            if !self.config.proton_auto_bridge {
                mgr.stop();
            }
            mgr.launch_option_command()
        };
        self.state.update(|s| {
            s.config = ConfigView::from(&self.config);
            s.proton_launch_option = new_launch_opt;
        });
        self.restart_workers().await;
        self.state_reply(id)
    }
}

async fn run_proc_watcher_loop(
    state: Arc<DeckState>,
    to_lan_tx: mpsc::Sender<Frame>,
    bridge_mgr: Arc<Mutex<ProtonBridgeManager>>,
    shutdown: CancellationToken,
) {
    let home = std::env::var_os("HOME").map(PathBuf::from);
    let mut steam_index = home
        .as_deref()
        .map_or_default(SteamLibraryIndex::load_from_home);
    let mut last_refresh = tokio::time::Instant::now();
    let mut last_game_key: Option<String> = None;

    loop {
        let cfg = state.snapshot().config;
        let poll = Duration::from_millis(cfg.poll_interval_ms.clamp(1000, 5000));

        tokio::select! {
            () = shutdown.cancelled() => break,
            () = tokio::time::sleep(poll) => {},
        }

        if last_refresh.elapsed() > Duration::from_secs(60)
            && let Some(ref home_dir) = home
        {
            steam_index = SteamLibraryIndex::load_from_home(home_dir);
            last_refresh = tokio::time::Instant::now();
        }

        let detected = scan_running_game(&steam_index, &cfg.ignored_exes);
        match detected {
            Some(proc_info) => {
                let key = format!("{}:{}", proc_info.pid, proc_info.game.exe_path);
                let is_new = last_game_key.as_deref() != Some(key.as_str());
                if is_new {
                    info!(game = %proc_info.game.name, exe = %proc_info.game.exe_name, proton = proc_info.game.is_proton, "detected running game");
                    last_game_key = Some(key);
                    state.update(|s| {
                        s.active_game = Some(proc_info.game.clone());
                    });
                }

                if cfg.enabled && cfg.stub_relay_enabled {
                    let msg = if is_new {
                        ClientMessage::GameStarted(proc_info.game.clone())
                    } else {
                        ClientMessage::GameHeartbeat(proc_info.game.clone())
                    };
                    if let Ok(frame) = Frame::client_message(&msg) {
                        let _ = to_lan_tx.send(frame).await;
                    }
                }

                if cfg.enabled && cfg.ipc_tunnel_enabled && cfg.proton_auto_bridge {
                    bridge_mgr
                        .lock()
                        .ensure_for_game(&proc_info, cfg.ipc_bridge_port);
                } else {
                    bridge_mgr.lock().stop();
                }
            }
            None => {
                if last_game_key.take().is_some() {
                    info!("detected game exit");
                    bridge_mgr.lock().stop();
                    state.update(|s| {
                        s.active_game = None;
                    });
                    if cfg.enabled
                        && cfg.stub_relay_enabled
                        && let Ok(frame) = Frame::client_message(&ClientMessage::GameStopped)
                    {
                        let _ = to_lan_tx.send(frame).await;
                    }
                }
            }
        }
    }
}
