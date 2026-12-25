use core::time::Duration;
use std::path::{
    Path,
    PathBuf,
};
use std::sync::Arc;

use anyhow::Result;
use deck_discord_protocol::{
    ClientMessage,
    Frame,
};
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
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::{
    info,
    warn,
};

use crate::config::{
    DeckConfig,
    LanDesiredState,
};
use crate::control::{
    ConfigPatch,
    ManualConnectParams,
    PairParams,
    RpcCall,
    RpcOutbound,
    RpcParseError,
    parse_rpc_request,
};
use crate::err_chain;
use crate::ipc_listener::{
    IpcRegistry,
    default_unix_socket_path,
    run_ipc_listeners,
};
use crate::lan_client::{
    LanOutbound,
    PairSuccess,
    discover_pcs,
    pair_with_pc,
    run_connection_loop,
};
use crate::proc_watcher::{
    DetectedProcess,
    GameEvent,
    spawn_game_watcher,
};
use crate::proton_bridge::ProtonBridgeManager;
use crate::state::{
    ConfigView,
    DeckState,
    set_if_changed,
};

/// Startup configuration options for [`run_daemon`].
#[derive(Debug)]
pub struct DaemonOptions {
    pub settings_dir: PathBuf,
    pub plugin_dir: Option<PathBuf>,
    pub runtime_dir: Option<PathBuf>,
    pub data_dir: PathBuf,
    pub standalone: bool,
}

struct IpcWorker {
    port: u16,
    cancel: CancellationToken,
    task: JoinHandle<()>,
}

impl IpcWorker {
    async fn cancel_and_wait(self) {
        self.cancel.cancel();
        let _ = self.task.await;
    }
}

struct PairCompletion {
    id: u64,
    host: String,
    port: u16,
    result: Result<PairSuccess>,
}

struct DaemonRuntime {
    config: DeckConfig,
    config_tx: watch::Sender<Arc<DeckConfig>>,
    lan_desired_tx: watch::Sender<LanDesiredState>,
    settings_dir: PathBuf,
    state: Arc<DeckState>,
    registry: Arc<IpcRegistry>,
    unix_socket_path: Arc<Path>,
    control_tx: mpsc::Sender<ClientMessage>,
    ipc_tx: mpsc::Sender<Frame>,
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
            let ipc_tx = self.ipc_tx.clone();
            let state = Arc::clone(&self.state);
            let task_cancel = cancel.clone();
            let task = tokio::spawn(async move {
                if let Err(err) =
                    run_ipc_listeners(unix_socket_path, port, registry, ipc_tx, state, task_cancel)
                        .await
                {
                    warn!(error = %err_chain(&err), "Discord IPC listener exited");
                }
            });
            self.ipc_worker = Some(IpcWorker { port, cancel, task });
        }
    }

    async fn apply_config_change(&mut self) {
        self.state
            .update(|s| set_if_changed(&mut s.config, ConfigView::from(&self.config)));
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

    async fn finish_pair(&mut self, completion: PairCompletion) -> RpcOutbound {
        match completion.result {
            Ok(paired) => {
                self.config.pc_host = Some(completion.host);
                self.config.pc_port = completion.port;
                self.config.pc_hostname = Some(paired.pc_hostname);
                self.config.pc_os = Some(paired.pc_os);
                self.config.auth_token = Some(paired.auth_token);
                self.config.enabled = true;
                if let Err(err) = self.config.save(&self.settings_dir).await {
                    return RpcOutbound::err(completion.id, format!("{err:#}"));
                }
                self.apply_config_change().await;
                self.state_reply(completion.id)
            }
            Err(err) => RpcOutbound::err(completion.id, format!("{err:#}")),
        }
    }

    async fn connect_manual(&mut self, id: u64, params: ManualConnectParams) -> RpcOutbound {
        if self.config.pc_host.as_deref() != Some(params.host.as_str()) {
            self.config.pc_hostname = None;
            self.config.pc_os = None;
        }
        self.config.pc_host = Some(params.host);
        self.config.pc_port = params.port;
        self.config.auth_token = Some(params.token);
        self.config.enabled = true;
        if let Err(err) = self.config.save(&self.settings_dir).await {
            return RpcOutbound::err(id, format!("{err:#}"));
        }
        self.apply_config_change().await;
        self.state_reply(id)
    }

    async fn unpair_pc(&mut self, id: u64) -> RpcOutbound {
        self.config.pc_host = None;
        self.config.pc_hostname = None;
        self.config.pc_os = None;
        self.config.auth_token = None;
        if let Err(err) = self.config.save(&self.settings_dir).await {
            return RpcOutbound::err(id, format!("{err:#}"));
        }
        self.state.update(|s| {
            let status_changed = s.pc_status.take().is_some();
            let peer_changed = s.connected_peer.take().is_some();
            status_changed || peer_changed
        });
        self.apply_config_change().await;
        self.state_reply(id)
    }

    async fn update_config(&mut self, id: u64, patch: ConfigPatch) -> RpcOutbound {
        apply_config_patch(&mut self.config, patch);
        if let Err(err) = self.config.save(&self.settings_dir).await {
            return RpcOutbound::err(id, format!("{err:#}"));
        }
        self.apply_config_change().await;
        self.state_reply(id)
    }

    fn spawn_discover(&self, id: u64, stdout_tx: mpsc::Sender<RpcOutbound>) {
        let port = self.config.discovery_port;
        tokio::spawn(async move {
            let reply = match discover_pcs(port, Duration::from_secs(3)).await {
                Ok(pcs) => match serde_json::to_value(pcs) {
                    Ok(v) => RpcOutbound::ok(id, v),
                    Err(err) => RpcOutbound::err(id, err.to_string()),
                },
                Err(err) => RpcOutbound::err(id, format!("{err:#}")),
            };
            let _ = stdout_tx.send(reply).await;
        });
    }

    fn spawn_pair(&self, id: u64, params: PairParams, pair_done_tx: mpsc::Sender<PairCompletion>) {
        let device_name = self.config.device_name.clone();
        tokio::spawn(async move {
            let result = pair_with_pc(&params.host, params.port, &params.pin, &device_name).await;
            let _ = pair_done_tx
                .send(PairCompletion {
                    id,
                    host: params.host,
                    port: params.port,
                    result,
                })
                .await;
        });
    }

    async fn dispatch_rpc(
        &mut self,
        id: u64,
        call: RpcCall,
        stdout_tx: &mpsc::Sender<RpcOutbound>,
        pair_done_tx: &mpsc::Sender<PairCompletion>,
    ) -> bool {
        match call {
            RpcCall::GetState => {
                let _ = stdout_tx.send(self.state_reply(id)).await;
                false
            }
            RpcCall::DiscoverPcs => {
                self.spawn_discover(id, stdout_tx.clone());
                false
            }
            RpcCall::PairPc(params) => {
                self.spawn_pair(id, params, pair_done_tx.clone());
                false
            }
            RpcCall::ConnectManual(params) => {
                let reply = self.connect_manual(id, params).await;
                let _ = stdout_tx.send(reply).await;
                false
            }
            RpcCall::UnpairPc => {
                let reply = self.unpair_pc(id).await;
                let _ = stdout_tx.send(reply).await;
                false
            }
            RpcCall::UpdateConfig(patch) => {
                let reply = self.update_config(id, patch).await;
                let _ = stdout_tx.send(reply).await;
                false
            }
            RpcCall::RefreshPcDb => {
                let _ = self.control_tx.try_send(ClientMessage::RefreshDetectableDb);
                let _ = stdout_tx
                    .send(RpcOutbound::ok(id, json!({ "requested": true })))
                    .await;
                false
            }
            RpcCall::GetLaunchOptionCmd => {
                let _ = stdout_tx
                    .send(RpcOutbound::ok(
                        id,
                        json!({ "command": &*self.launch_option }),
                    ))
                    .await;
                false
            }
            RpcCall::Shutdown => {
                let _ = stdout_tx
                    .send(RpcOutbound::ok(id, json!({ "ok": true })))
                    .await;
                true
            }
        }
    }
}

fn apply_config_patch(config: &mut DeckConfig, patch: ConfigPatch) {
    if let Some(v) = patch.enabled {
        config.enabled = v;
    }
    if let Some(v) = patch.stub_relay_enabled {
        config.stub_relay_enabled = v;
    }
    if let Some(v) = patch.ipc_tunnel_enabled {
        config.ipc_tunnel_enabled = v;
    }
    if let Some(v) = patch.proton_auto_bridge {
        config.proton_auto_bridge = v;
    }
    if let Some(v) = patch.poll_interval_ms {
        config.poll_interval_ms = v;
    }
    if let Some(v) = patch.ipc_bridge_port {
        config.ipc_bridge_port = v;
    }
    if let Some(v) = patch.device_name {
        config.device_name = v;
    }
    config.sanitize();
}

struct StdoutBridge {
    tx: mpsc::Sender<RpcOutbound>,
    events_cancel: CancellationToken,
    events_task: Option<JoinHandle<()>>,
    writer_task: Option<JoinHandle<()>>,
}

impl StdoutBridge {
    fn start(state: &Arc<DeckState>, shutdown: &CancellationToken, standalone: bool) -> Self {
        let (tx, mut rx) = mpsc::channel::<RpcOutbound>(64);
        let events_cancel = shutdown.child_token();
        if standalone {
            drop(rx);
            return Self {
                tx,
                events_cancel,
                events_task: None,
                writer_task: None,
            };
        }

        let mut state_rx = state.subscribe();
        let event_tx = tx.clone();
        let ev_tok = events_cancel.clone();
        let events_task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    () = ev_tok.cancelled() => break,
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

        let writer_task = tokio::spawn(async move {
            let mut stdout = tokio::io::stdout();
            while let Some(msg) = rx.recv().await {
                if let Ok(mut bytes) = serde_json::to_vec(&msg) {
                    bytes.push(b'\n');
                    if stdout.write_all(&bytes).await.is_err() {
                        break;
                    }
                    let _ = stdout.flush().await;
                }
            }
        });

        Self {
            tx,
            events_cancel,
            events_task: Some(events_task),
            writer_task: Some(writer_task),
        }
    }

    async fn flush_and_stop(self) {
        self.events_cancel.cancel();
        if let Some(task) = self.events_task {
            let _ = task.await;
        }
        drop(self.tx);
        if let Some(task) = self.writer_task {
            let _ = tokio::time::timeout(Duration::from_secs(1), task).await;
        }
    }
}

async fn run_stdin_loop(runtime: &mut DaemonRuntime, stdout_tx: &mpsc::Sender<RpcOutbound>) {
    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    let (pair_done_tx, mut pair_done_rx) = mpsc::channel::<PairCompletion>(4);

    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => break,
            Some(completion) = pair_done_rx.recv() => {
                let reply = runtime.finish_pair(completion).await;
                let _ = stdout_tx.send(reply).await;
            },
            line = lines.next_line() => {
                let Ok(Some(raw)) = line else {
                    info!("stdin closed; shutting down deck-discord-deck");
                    break;
                };
                if raw.trim().is_empty() {
                    continue;
                }
                match parse_rpc_request(&raw) {
                    Ok(req) => {
                        if runtime.dispatch_rpc(req.id, req.call, stdout_tx, &pair_done_tx).await {
                            break;
                        }
                    }
                    Err(RpcParseError {
                        id: Some(id),
                        message,
                    }) => {
                        let _ = stdout_tx.send(RpcOutbound::err(id, message)).await;
                    }
                    Err(RpcParseError { id: None, message }) => {
                        warn!(error = %message, "ignoring malformed NDJSON line without id");
                    }
                }
            },
        }
    }
}

async fn apply_live_config_to_game(
    cfg: &DeckConfig,
    current_proc: Option<&DetectedProcess>,
    last_bridge_port: &mut u16,
    last_stub_relay_active: &mut bool,
    bridge_mgr: &mut ProtonBridgeManager,
    control_tx: &mpsc::Sender<ClientMessage>,
) {
    let port_changed = cfg.ipc_bridge_port != *last_bridge_port;
    if port_changed {
        bridge_mgr.update_port(cfg.ipc_bridge_port).await;
        bridge_mgr.stop().await;
        *last_bridge_port = cfg.ipc_bridge_port;
    }

    let auto_bridge_active = cfg.enabled && cfg.ipc_tunnel_enabled && cfg.proton_auto_bridge;
    if !auto_bridge_active {
        bridge_mgr.stop().await;
    } else if let Some(proc_info) = current_proc {
        bridge_mgr
            .ensure_for_game(proc_info, cfg.ipc_bridge_port)
            .await;
    }

    let stub_relay_active = cfg.enabled && cfg.stub_relay_enabled;
    if stub_relay_active != *last_stub_relay_active {
        *last_stub_relay_active = stub_relay_active;
        if let Some(proc_info) = current_proc {
            let msg = if stub_relay_active {
                ClientMessage::GameStarted(proc_info.game.clone())
            } else {
                ClientMessage::GameStopped
            };
            let _ = control_tx.send(msg).await;
        }
    }
}

async fn handle_game_event(
    event: GameEvent,
    cfg: &DeckConfig,
    current_proc: &mut Option<DetectedProcess>,
    state: &DeckState,
    control_tx: &mpsc::Sender<ClientMessage>,
    bridge_mgr: &mut ProtonBridgeManager,
) {
    let auto_bridge = cfg.enabled && cfg.ipc_tunnel_enabled && cfg.proton_auto_bridge;
    let stub_relay = cfg.enabled && cfg.stub_relay_enabled;

    match event {
        GameEvent::Started(proc_info) => {
            info!(
                game = %proc_info.game.name,
                exe = %proc_info.game.exe_name,
                proton = proc_info.game.is_proton,
                "detected running game"
            );
            if auto_bridge {
                bridge_mgr
                    .ensure_for_game(&proc_info, cfg.ipc_bridge_port)
                    .await;
            } else {
                bridge_mgr.stop().await;
            }
            let msg = stub_relay.then(|| ClientMessage::GameStarted(proc_info.game.clone()));
            let active_game = proc_info.game.clone();
            *current_proc = Some(proc_info);
            state.update(|s| set_if_changed(&mut s.active_game, Some(active_game)));
            if let Some(msg) = msg {
                let _ = control_tx.send(msg).await;
            }
        }
        GameEvent::Heartbeat(proc_info) => {
            if auto_bridge {
                bridge_mgr
                    .ensure_for_game(&proc_info, cfg.ipc_bridge_port)
                    .await;
            } else {
                bridge_mgr.stop().await;
            }
            let msg = stub_relay.then(|| ClientMessage::GameHeartbeat(proc_info.game.clone()));
            *current_proc = Some(proc_info);
            if let Some(msg) = msg {
                let _ = control_tx.try_send(msg);
            }
        }
        GameEvent::Stopped => {
            info!("detected game exit");
            bridge_mgr.stop().await;
            *current_proc = None;
            state.update(|s| s.active_game.take().is_some());
            if stub_relay {
                let _ = control_tx.send(ClientMessage::GameStopped).await;
            }
        }
    }
}

async fn run_game_event_loop(
    mut events_rx: mpsc::Receiver<GameEvent>,
    mut config_rx: watch::Receiver<Arc<DeckConfig>>,
    state: Arc<DeckState>,
    control_tx: mpsc::Sender<ClientMessage>,
    mut bridge_mgr: ProtonBridgeManager,
    shutdown: CancellationToken,
) {
    let initial_cfg = Arc::clone(&config_rx.borrow_and_update());
    let mut last_bridge_port = initial_cfg.ipc_bridge_port;
    let mut last_stub_relay_active = initial_cfg.enabled && initial_cfg.stub_relay_enabled;
    let mut current_proc: Option<DetectedProcess> = None;

    loop {
        tokio::select! {
            () = shutdown.cancelled() => break,
            changed = config_rx.changed() => {
                if changed.is_err() {
                    break;
                }
                let cfg = Arc::clone(&config_rx.borrow_and_update());
                apply_live_config_to_game(
                    &cfg,
                    current_proc.as_ref(),
                    &mut last_bridge_port,
                    &mut last_stub_relay_active,
                    &mut bridge_mgr,
                    &control_tx,
                ).await;
            },
            maybe_event = events_rx.recv() => {
                let Some(event) = maybe_event else { break };
                let cfg = Arc::clone(&config_rx.borrow_and_update());
                handle_game_event(
                    event,
                    &cfg,
                    &mut current_proc,
                    &state,
                    &control_tx,
                    &mut bridge_mgr,
                ).await;
            },
        }
    }

    bridge_mgr.stop().await;
}

/// Starts all Steam Deck daemon workers and blocks until shutdown or stdin EOF.
pub async fn run_daemon(options: DaemonOptions) -> Result<()> {
    let config = DeckConfig::load_or_create(&options.settings_dir).await?;
    let bridge_mgr = ProtonBridgeManager::new(
        options.plugin_dir.as_deref(),
        &options.data_dir,
        config.ipc_bridge_port,
    )
    .await;
    let launch_option = bridge_mgr.launch_option_command();
    let bridge_available = bridge_mgr.is_available();
    let launch_option_arc = Arc::<str>::from(launch_option.as_str());

    let state = DeckState::new(&config, launch_option, bridge_available);
    let registry = IpcRegistry::new();
    let unix_socket_path =
        Arc::<Path>::from(default_unix_socket_path(options.runtime_dir.as_deref()));
    let shutdown = CancellationToken::new();

    let (config_tx, config_rx) = watch::channel(Arc::new(config.clone()));
    let (lan_desired_tx, lan_desired_rx) = watch::channel(config.lan_desired_state());
    let (control_tx, control_rx) = mpsc::channel::<ClientMessage>(64);
    let (ipc_tx, ipc_rx) = mpsc::channel::<Frame>(256);

    let lan_task = tokio::spawn(run_connection_loop(
        lan_desired_rx,
        Arc::clone(&state),
        Arc::clone(&registry),
        LanOutbound { control_rx, ipc_rx },
        shutdown.child_token(),
    ));

    let mut runtime = DaemonRuntime {
        config,
        config_tx,
        lan_desired_tx,
        settings_dir: options.settings_dir,
        state,
        registry,
        unix_socket_path,
        control_tx,
        ipc_tx,
        launch_option: launch_option_arc,
        ipc_worker: None,
        shutdown,
    };
    runtime.sync_ipc_worker().await;

    let (game_events_rx, watcher_task) =
        spawn_game_watcher(config_rx.clone(), runtime.shutdown.child_token());
    let event_loop_task = tokio::spawn(run_game_event_loop(
        game_events_rx,
        config_rx,
        Arc::clone(&runtime.state),
        runtime.control_tx.clone(),
        bridge_mgr,
        runtime.shutdown.child_token(),
    ));

    let stdout_bridge = StdoutBridge::start(&runtime.state, &runtime.shutdown, options.standalone);
    if options.standalone {
        info!("deck-discord-deck running in standalone mode");
        let _ = tokio::signal::ctrl_c().await;
    } else {
        run_stdin_loop(&mut runtime, &stdout_bridge.tx).await;
    }

    stdout_bridge.flush_and_stop().await;
    runtime.shutdown.cancel();
    if let Some(worker) = runtime.ipc_worker.take() {
        worker.cancel_and_wait().await;
    }
    if let Err(err) = lan_task.await {
        warn!(error = %err, "LAN client task ended abnormally");
    }
    if let Err(err) = watcher_task.await {
        warn!(error = %err, "process watcher task ended abnormally");
    }
    if let Err(err) = event_loop_task.await {
        warn!(error = %err, "game event loop task ended abnormally");
    }
    Ok(())
}
