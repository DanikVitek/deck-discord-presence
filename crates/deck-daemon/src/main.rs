use core::time::Duration;
use std::borrow::Cow;
use std::path::{
    Path,
    PathBuf,
};
use std::sync::Arc;

use anyhow::Result;
use clap::Parser;
use deck_discord_deck::config::{
    DeckConfig,
    LanDesiredState,
};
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
use deck_discord_deck::proc_watcher::{
    GameEvent,
    spawn_game_watcher,
};
use deck_discord_deck::proton_bridge::ProtonBridgeManager;
use deck_discord_deck::state::{
    ConfigView,
    DeckState,
};
use deck_discord_protocol::{
    ClientMessage,
    Frame,
};
use directories::ProjectDirs;
use serde::Deserialize;
use serde_json::json;
use tokio::io::{
    AsyncBufReadExt,
    AsyncWriteExt,
    BufReader,
};
use tokio::sync::{
    mpsc,
    watch,
};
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
    let settings_dir = cli.settings_dir.map_or_else(
        || {
            Cow::Borrowed(project_dirs.as_ref().map_or(
                Path::new(".config/deck-discord-presence"),
                ProjectDirs::config_dir,
            ))
        },
        Cow::Owned,
    );
    let config = DeckConfig::load_or_create(&settings_dir).await?;
    let data_dir = project_dirs
        .as_ref()
        .map_or(&*settings_dir, ProjectDirs::data_local_dir);
    let _ = cli.log_dir;

    let mgr =
        ProtonBridgeManager::new(cli.plugin_dir.as_deref(), data_dir, config.ipc_bridge_port).await;
    let launch_option = mgr.launch_option_command();
    let bridge_available = mgr.is_available();
    let launch_option_arc = Arc::<str>::from(launch_option.as_str());
    let bridge_mgr = Arc::new(tokio::sync::Mutex::new(mgr));

    let state = DeckState::new(&config, launch_option, bridge_available);
    let registry = IpcRegistry::new();
    let unix_socket_path = Arc::<Path>::from(default_unix_socket_path(cli.runtime_dir.as_deref()));
    let shutdown = CancellationToken::new();

    let (config_tx, config_rx) = watch::channel(Arc::new(config.clone()));
    let (lan_desired_tx, lan_desired_rx) = watch::channel(config.lan_desired_state());

    // Outbound channel carrying control and IPC frames to the active LAN session.
    let (to_lan_tx, to_lan_rx) = mpsc::channel::<Frame>(256);

    let lan_task = tokio::spawn(run_connection_loop(
        lan_desired_rx,
        Arc::clone(&state),
        Arc::clone(&registry),
        to_lan_rx,
        shutdown.child_token(),
    ));

    let mut runtime = DaemonRuntime {
        config,
        config_tx,
        lan_desired_tx,
        settings_dir: settings_dir.into_owned(),
        state,
        registry,
        unix_socket_path,
        to_lan_tx,
        bridge_mgr,
        launch_option: launch_option_arc,
        ipc_worker: None,
        shutdown,
    };
    runtime.sync_ipc_worker().await;

    // Spawn /proc watcher producer and bounded-channel event consumer loop.
    let (game_events_rx, watcher_task) =
        spawn_game_watcher(config_rx.clone(), runtime.shutdown.child_token());
    let event_loop_task = tokio::spawn(run_game_event_loop(
        game_events_rx,
        config_rx,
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
                        let serialized = serde_json::to_value(&*state_rx.borrow_and_update());
                        if let Ok(val) = serialized {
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
    if let Some(worker) = runtime.ipc_worker.take() {
        worker.cancel_and_wait().await;
    }
    let _ = lan_task.await;
    let _ = watcher_task.await;
    let _ = event_loop_task.await;
    runtime.bridge_mgr.lock().await.stop().await;
    Ok(())
}

struct IpcWorker {
    port: u16,
    cancel: CancellationToken,
    task: tokio::task::JoinHandle<()>,
}

impl IpcWorker {
    async fn cancel_and_wait(self) {
        self.cancel.cancel();
        let _ = self.task.await;
    }
}

struct DaemonRuntime {
    config: DeckConfig,
    config_tx: watch::Sender<Arc<DeckConfig>>,
    lan_desired_tx: watch::Sender<LanDesiredState>,
    settings_dir: PathBuf,
    state: Arc<DeckState>,
    registry: Arc<IpcRegistry>,
    unix_socket_path: Arc<Path>,
    to_lan_tx: mpsc::Sender<Frame>,
    bridge_mgr: Arc<tokio::sync::Mutex<ProtonBridgeManager>>,
    launch_option: Arc<str>,
    ipc_worker: Option<IpcWorker>,
    shutdown: CancellationToken,
}

impl DaemonRuntime {
    fn state_reply(&self, id: u64) -> RpcOutbound {
        match self.state.to_json_value() {
            Ok(v) => RpcOutbound::ok(id, v),
            Err(err) => RpcOutbound::err(id, err.to_string()),
        }
    }

    async fn sync_ipc_worker(&mut self) {
        let desired_port = self.config.ipc_bridge_listen_port();
        if self.ipc_worker.as_ref().map(|w| w.port) == desired_port {
            return;
        }
        if let Some(worker) = self.ipc_worker.take() {
            worker.cancel_and_wait().await;
        }
        if let Some(port) = desired_port {
            let cancel = self.shutdown.child_token();
            let unix_socket_path = Arc::clone(&self.unix_socket_path);
            let registry = Arc::clone(&self.registry);
            let to_lan_tx = self.to_lan_tx.clone();
            let state = Arc::clone(&self.state);
            let task_cancel = cancel.clone();
            let task = tokio::spawn(async move {
                if let Err(err) = run_ipc_listeners(
                    unix_socket_path,
                    port,
                    registry,
                    to_lan_tx,
                    state,
                    task_cancel,
                )
                .await
                {
                    warn!(error = %err, "Discord IPC listener exited");
                }
            });
            self.ipc_worker = Some(IpcWorker { port, cancel, task });
        }
    }

    async fn apply_config_change(&mut self) {
        let should_run_bridge =
            self.config.enabled && self.config.ipc_tunnel_enabled && self.config.proton_auto_bridge;
        {
            let mut mgr = self.bridge_mgr.lock().await;
            mgr.update_port(self.config.ipc_bridge_port).await;
            if !should_run_bridge {
                mgr.stop().await;
            }
        }
        self.state.update(|s| {
            let preserve_peer_meta =
                self.config.pc_host.is_some() && s.config.pc_host == self.config.pc_host;
            let prev_hostname = preserve_peer_meta
                .then(|| s.config.pc_hostname.take())
                .flatten();
            let prev_os = preserve_peer_meta.then(|| s.config.pc_os.take()).flatten();
            s.config = ConfigView::from(&self.config);
            if s.config.pc_hostname.is_none() {
                s.config.pc_hostname = prev_hostname;
            }
            if s.config.pc_os.is_none() {
                s.config.pc_os = prev_os;
            }
        });
        let _ = self.config_tx.send(Arc::new(self.config.clone()));
        let desired = self.config.lan_desired_state();
        self.lan_desired_tx.send_if_modified(|current| {
            if *current == desired {
                false
            } else {
                *current = desired;
                true
            }
        });
        self.sync_ipc_worker().await;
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
                RpcOutbound::ok(req.id, json!({ "command": &*self.launch_option }))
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
                if let Err(err) = self.config.save(&self.settings_dir).await {
                    return RpcOutbound::err(id, err.to_string());
                }
                self.apply_config_change().await;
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
        if self.config.pc_host.as_deref() != Some(params.host.as_str()) {
            self.config.pc_hostname = None;
            self.config.pc_os = None;
        }
        self.config.pc_host = Some(params.host);
        self.config.pc_port = params.port;
        self.config.auth_token = Some(params.token);
        self.config.enabled = true;
        if let Err(err) = self.config.save(&self.settings_dir).await {
            return RpcOutbound::err(id, err.to_string());
        }
        self.apply_config_change().await;
        self.state_reply(id)
    }

    async fn rpc_unpair_pc(&mut self, id: u64) -> RpcOutbound {
        self.config.pc_host = None;
        self.config.pc_hostname = None;
        self.config.pc_os = None;
        self.config.auth_token = None;
        if let Err(err) = self.config.save(&self.settings_dir).await {
            return RpcOutbound::err(id, err.to_string());
        }
        self.state.update(|s| {
            s.pc_matched_game = None;
            s.pc_discord_app_id = None;
            s.pc_stub_path = None;
            s.pc_stub_running = false;
            s.pc_rpc_fallback_active = false;
            s.pc_ipc_active_channels = 0;
        });
        self.apply_config_change().await;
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
        if let Err(err) = self.config.save(&self.settings_dir).await {
            return RpcOutbound::err(id, err.to_string());
        }
        self.apply_config_change().await;
        self.state_reply(id)
    }
}

async fn run_game_event_loop(
    mut events_rx: mpsc::Receiver<GameEvent>,
    mut config_rx: watch::Receiver<Arc<DeckConfig>>,
    state: Arc<DeckState>,
    to_lan_tx: mpsc::Sender<Frame>,
    bridge_mgr: Arc<tokio::sync::Mutex<ProtonBridgeManager>>,
    shutdown: CancellationToken,
) {
    loop {
        tokio::select! {
            () = shutdown.cancelled() => break,
            changed = config_rx.changed() => {
                if changed.is_err() {
                    break;
                }
                let cfg = Arc::clone(&config_rx.borrow_and_update());
                if !(cfg.enabled && cfg.ipc_tunnel_enabled && cfg.proton_auto_bridge) {
                    bridge_mgr.lock().await.stop().await;
                }
            },
            maybe_event = events_rx.recv() => {
                let Some(event) = maybe_event else { break };
                let cfg = Arc::clone(&config_rx.borrow_and_update());
                match event {
                    GameEvent::Started(proc_info) => {
                        info!(
                            game = %proc_info.game.name,
                            exe = %proc_info.game.exe_name,
                            proton = proc_info.game.is_proton,
                            "detected running game"
                        );
                        if cfg.enabled && cfg.ipc_tunnel_enabled && cfg.proton_auto_bridge {
                            bridge_mgr
                                .lock()
                                .await
                                .ensure_for_game(&proc_info, cfg.ipc_bridge_port)
                                .await;
                        } else {
                            bridge_mgr.lock().await.stop().await;
                        }
                        let active_game = proc_info.game.clone();
                        state.update(|s| {
                            s.active_game = Some(active_game);
                        });
                        if cfg.enabled
                            && cfg.stub_relay_enabled
                            && let Ok(frame) =
                                Frame::client_message(&ClientMessage::GameStarted(proc_info.game))
                        {
                            let _ = to_lan_tx.send(frame).await;
                        }
                    }
                    GameEvent::Heartbeat(proc_info) => {
                        if cfg.enabled && cfg.ipc_tunnel_enabled && cfg.proton_auto_bridge {
                            bridge_mgr
                                .lock()
                                .await
                                .ensure_for_game(&proc_info, cfg.ipc_bridge_port)
                                .await;
                        } else {
                            bridge_mgr.lock().await.stop().await;
                        }
                        if cfg.enabled
                            && cfg.stub_relay_enabled
                            && let Ok(frame) =
                                Frame::client_message(&ClientMessage::GameHeartbeat(proc_info.game))
                        {
                            let _ = to_lan_tx.send(frame).await;
                        }
                    }
                    GameEvent::Stopped => {
                        info!("detected game exit");
                        bridge_mgr.lock().await.stop().await;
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
            },
        }
    }
}
