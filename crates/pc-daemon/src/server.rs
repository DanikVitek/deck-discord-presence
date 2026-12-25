use core::net::SocketAddr;
use core::time::Duration;
use core::{
    future,
    mem,
};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;

use anyhow::{
    Context,
    Result,
};
use deck_discord_protocol::text::AsciiCaseInsensitiveKey;
use deck_discord_protocol::{
    ChannelId,
    ClientMessage,
    Frame,
    FrameReader,
    GameInfo,
    OsKind,
    PROTOCOL_VERSION,
    PcPresenceState,
    PcStatusSnapshot,
    ProtocolError,
    ServerMessage,
    auth,
    write_frame,
};
use hashbrown::HashMap;
use parking_lot::RwLock;
use tokio::io::{
    AsyncRead,
    AsyncReadExt,
    AsyncWrite,
    AsyncWriteExt,
};
use tokio::net::TcpListener;
use tokio::net::tcp::{
    OwnedReadHalf,
    OwnedWriteHalf,
};
use tokio::sync::{
    Semaphore,
    mpsc,
};
use tokio::task::{
    JoinHandle,
    JoinSet,
};
use tokio::time;
use tokio_util::sync::CancellationToken;
use tracing::{
    debug,
    info,
    warn,
};

use crate::config::CustomGameMapping;
use crate::detectable::{
    DetectableDb,
    PresenceStrategy,
};
use crate::discord_ipc::LocalDiscordIpc;
use crate::err_chain;
use crate::rpc_presence::{
    EnsureOutcome,
    RpcEvent,
    RpcPresenceManager,
};
use crate::state::DaemonState;
use crate::stub_manager::StubManager;

const IPC_BUFFER_SIZE: usize = 16 * 1024;
const MAX_IPC_CHANNELS: usize = 64;
const MAX_PENDING_HANDSHAKES: usize = 8;

/// Shared immutable/thread-safe runtime resources injected into the TCP relay server.
#[derive(Debug)]
pub struct ServerContext {
    pub state: Arc<DaemonState>,
    pub db: Arc<RwLock<DetectableDb>>,
    pub custom_mappings: HashMap<AsciiCaseInsensitiveKey, CustomGameMapping>,
    pub discord_ipc_override: Option<PathBuf>,
    pub heartbeat_timeout: Duration,
    pub cache_dir: PathBuf,
}

struct AuthenticatedSession {
    frame_reader: FrameReader<OwnedReadHalf>,
    writer: OwnedWriteHalf,
    peer: SocketAddr,
    device_name: String,
}

struct ActiveConnection {
    frame_reader: FrameReader<OwnedReadHalf>,
    out_tx: mpsc::Sender<Frame>,
    ipc_channels: HashMap<ChannelId, mpsc::Sender<Vec<u8>>>,
    ipc_tasks: JoinSet<()>,
    ipc_closed_tx: mpsc::Sender<ChannelId>,
    ipc_closed_rx: mpsc::Receiver<ChannelId>,
    cancel: CancellationToken,
    writer_task: JoinHandle<()>,
}

impl ActiveConnection {
    fn from_authenticated(
        frame_reader: FrameReader<OwnedReadHalf>,
        mut writer: OwnedWriteHalf,
        parent: &CancellationToken,
    ) -> Self {
        let cancel = parent.child_token();
        let (out_tx, mut out_rx) = mpsc::channel::<Frame>(256);
        let writer_cancel = cancel.clone();
        let writer_task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    () = writer_cancel.cancelled() => break,
                    item = out_rx.recv() => {
                        let Some(frame) = item else { break };
                        if write_frame(&mut writer, &frame).await.is_err() {
                            break;
                        }
                    },
                }
            }
        });
        let (ipc_closed_tx, ipc_closed_rx) = mpsc::channel(MAX_IPC_CHANNELS);
        Self {
            frame_reader,
            out_tx,
            ipc_channels: HashMap::new(),
            ipc_tasks: JoinSet::new(),
            ipc_closed_tx,
            ipc_closed_rx,
            cancel,
            writer_task,
        }
    }

    async fn shutdown(mut self) {
        self.cancel.cancel();
        self.ipc_channels.clear();
        drop(self.out_tx);
        self.writer_task.abort();
        let _ = self.writer_task.await;
        self.ipc_tasks.abort_all();
        while self.ipc_tasks.join_next().await.is_some() {}
    }
}

/// Runs the authenticated TCP relay server handling the single active Steam Deck session.
pub async fn run_tcp_server(
    bind_addr: SocketAddr,
    ctx: Arc<ServerContext>,
    stub_manager: StubManager,
    shutdown: CancellationToken,
) -> Result<()> {
    let listener = TcpListener::bind(bind_addr)
        .await
        .with_context(|| format!("failed to bind PC TCP relay server on {bind_addr}"))?;
    run_tcp_listener(listener, ctx, stub_manager, shutdown).await
}

/// Serves connections from a pre-bound [`TcpListener`] (useful for integration tests).
pub async fn run_tcp_listener(
    listener: TcpListener,
    ctx: Arc<ServerContext>,
    stub_manager: StubManager,
    shutdown: CancellationToken,
) -> Result<()> {
    info!(addr = %listener.local_addr()?, "PC TCP relay server listening");

    let (auth_tx, auth_rx) = mpsc::channel::<AuthenticatedSession>(4);
    let handshake_slots = Arc::new(Semaphore::new(MAX_PENDING_HANDSHAKES));
    let accept_ctx = Arc::clone(&ctx);
    let accept_shutdown = shutdown.child_token();

    let accept_task = tokio::spawn(async move {
        let mut handshakes = JoinSet::new();
        loop {
            tokio::select! {
                () = accept_shutdown.cancelled() => break,
                Some(_) = handshakes.join_next(), if !handshakes.is_empty() => {},
                accepted = listener.accept() => {
                    let (stream, peer) = match accepted {
                        Ok(item) => item,
                        Err(err) => {
                            warn!(error = %err, "TCP accept error");
                            continue;
                        },
                    };
                    let Ok(permit) = Arc::clone(&handshake_slots).try_acquire_owned() else {
                        debug!(%peer, "dropping TCP connection; too many pending handshakes");
                        continue;
                    };
                    let _ = stream.set_nodelay(true);
                    let hs_ctx = Arc::clone(&accept_ctx);
                    let hs_auth_tx = auth_tx.clone();
                    let hs_cancel = accept_shutdown.child_token();
                    handshakes.spawn(async move {
                        let _permit = permit;
                        let (reader, mut writer) = stream.into_split();
                        let mut frame_reader = FrameReader::new(reader);
                        let res = tokio::select! {
                            () = hs_cancel.cancelled() => return,
                            res = authenticate_connection(&mut frame_reader, &mut writer, peer, &hs_ctx) => res,
                        };
                        match res {
                            Ok(Some(device_name)) => {
                                let session = AuthenticatedSession {
                                    frame_reader,
                                    writer,
                                    peer,
                                    device_name,
                                };
                                if hs_auth_tx.send(session).await.is_err() {
                                    debug!(%peer, "session loop stopped before handshake completed");
                                }
                            }
                            Ok(None) => {}
                            Err(err) => {
                                debug!(%peer, error = %err_chain(&err), "handshake failed");
                            }
                        }
                    });
                },
            }
        }
        handshakes.abort_all();
        while handshakes.join_next().await.is_some() {}
    });

    let (rpc_presence, rpc_events_rx) = RpcPresenceManager::new();
    run_session_loop(
        ctx,
        auth_rx,
        stub_manager,
        rpc_presence,
        rpc_events_rx,
        shutdown,
    )
    .await;

    let _ = accept_task.await;
    Ok(())
}

async fn authenticate_connection<R, W>(
    frame_reader: &mut FrameReader<R>,
    writer: &mut W,
    peer: SocketAddr,
    ctx: &ServerContext,
) -> Result<Option<String>>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let id = ctx.state.identity_and_pairing();
    let nonce_hex = auth::generate_nonce_hex();

    let hello = ServerMessage::Hello {
        protocol_version: PROTOCOL_VERSION,
        pc_id: id.pc_id,
        pc_hostname: id.hostname,
        pc_os: id.os,
        nonce_hex: nonce_hex.clone(),
        pairing_open: id.pairing_open,
    };
    write_frame(writer, &Frame::server_message(&hello)?).await?;

    // Expect PairRequest or AuthResponse within 15 seconds.
    let first_frame = time::timeout(Duration::from_secs(15), frame_reader.read_frame())
        .await
        .context("handshake timed out")??;
    let Some(Frame::Control(raw)) = first_frame else {
        return Ok(None);
    };
    let first_msg: ClientMessage = serde_json::from_slice(&raw)?;

    match first_msg {
        ClientMessage::PairRequest { pin, device_name } => {
            match ctx.state.verify_pairing_pin(&pin) {
                Ok(token) => {
                    info!(%peer, device = %device_name, "paired Steam Deck device");
                    let reply = ServerMessage::PairAccepted { auth_token: token };
                    write_frame(writer, &Frame::server_message(&reply)?).await?;
                }
                Err(reason) => {
                    warn!(%peer, device = %device_name, %reason, "pairing rejected");
                    let reply = ServerMessage::PairRejected {
                        error: reason.to_string(),
                    };
                    write_frame(writer, &Frame::server_message(&reply)?).await?;
                }
            }
            // Pairing request closes cleanly; Deck reconnects with HMAC auth.
            Ok(None)
        }
        ClientMessage::AuthResponse {
            device_name,
            response_hmac_hex,
        } => {
            let token = ctx.state.auth_token();
            let valid =
                auth::verify_auth_hmac(token, &nonce_hex, &response_hmac_hex).unwrap_or(false);
            if !valid {
                warn!(%peer, device = %device_name, "rejected unauthenticated Deck connection");
                let reply = ServerMessage::AuthRejected {
                    error: "invalid authentication token".to_owned(),
                };
                write_frame(writer, &Frame::server_message(&reply)?).await?;
                return Ok(None);
            }
            let reply = ServerMessage::AuthAccepted;
            write_frame(writer, &Frame::server_message(&reply)?).await?;
            Ok(Some(device_name))
        }
        _ => Ok(None),
    }
}

struct SessionState {
    ctx: Arc<ServerContext>,
    stub_manager: StubManager,
    rpc_presence: RpcPresenceManager,
    active_conn: Option<ActiveConnection>,
    active_game: Option<GameInfo>,
    last_resolved_db_gen: u64,
    last_heartbeat: Option<Instant>,
    last_pushed_status: Option<PcStatusSnapshot>,
}

impl SessionState {
    fn new(
        ctx: Arc<ServerContext>,
        stub_manager: StubManager,
        rpc_presence: RpcPresenceManager,
    ) -> Self {
        Self {
            ctx,
            stub_manager,
            rpc_presence,
            active_conn: None,
            active_game: None,
            last_resolved_db_gen: 0,
            last_heartbeat: None,
            last_pushed_status: None,
        }
    }

    async fn replace_connection(
        &mut self,
        session: AuthenticatedSession,
        shutdown: &CancellationToken,
    ) {
        if let Some(prev) = self.active_conn.take() {
            info!("superseding previous Steam Deck session");
            prev.shutdown().await;
        }
        info!(peer = %session.peer, device = %session.device_name, "Steam Deck authenticated");
        self.active_conn = Some(ActiveConnection::from_authenticated(
            session.frame_reader,
            session.writer,
            shutdown,
        ));
        self.last_heartbeat = self.active_game.is_some().then(Instant::now);
        self.last_pushed_status = None;
        self.ctx.state.set_deck_connected(session.device_name);
        self.push_status_if_changed(true);
    }

    async fn drop_connection(&mut self) {
        if let Some(conn) = self.active_conn.take() {
            conn.shutdown().await;
        }
        self.stop_presence().await;
        self.last_heartbeat = None;
        self.last_pushed_status = None;
        self.ctx.state.clear_deck_session();
    }

    async fn stop_presence(&mut self) {
        self.stub_manager.stop_stub().await;
        self.rpc_presence.stop().await;
        self.active_game = None;
        self.ctx.state.update_deck_session(|s| {
            let game_changed = s.deck_game_name.take().is_some();
            let presence_changed = s.presence != PcPresenceState::Idle;
            if presence_changed {
                s.presence = PcPresenceState::Idle;
            }
            game_changed || presence_changed
        });
        self.push_status_if_changed(false);
    }

    fn is_heartbeat_unchanged(&mut self, game: &GameInfo) -> bool {
        if self.active_game.as_ref() != Some(game)
            || self.last_resolved_db_gen != self.ctx.state.db_generation()
        {
            return false;
        }
        let has_sdk_ipc = self
            .active_conn
            .as_ref()
            .is_some_and(|c| !c.ipc_channels.is_empty());
        self.stub_manager.is_active_alive()
            || self.rpc_presence.is_active_or_connecting()
            || (has_sdk_ipc && self.rpc_presence.is_paused())
    }

    async fn apply_active_game(&mut self, game: GameInfo) {
        self.last_resolved_db_gen = self.ctx.state.db_generation();
        let has_sdk_ipc = self
            .active_conn
            .as_ref()
            .is_some_and(|c| !c.ipc_channels.is_empty());

        let matched = {
            let db = self.ctx.db.read();
            db.resolve_game(&game, OsKind::current(), &self.ctx.custom_mappings)
        };

        let next_presence = if let Some(matched_game) = matched {
            match matched_game.strategy {
                PresenceStrategy::Stub(target) => {
                    self.rpc_presence.stop().await;
                    match self
                        .stub_manager
                        .start_stub(&matched_game.name, &target, &game)
                        .await
                    {
                        Ok(path) => Some(PcPresenceState::Stub {
                            game_name: matched_game.name,
                            discord_app_id: target.discord_app_id,
                            stub_path: path.display().to_string(),
                        }),
                        Err(err) => {
                            warn!(error = %err_chain(&err), game = %matched_game.name, "failed to launch stub process");
                            Some(PcPresenceState::LaunchFailed {
                                game_name: matched_game.name,
                                discord_app_id: target.discord_app_id,
                            })
                        }
                    }
                }
                PresenceStrategy::RpcFallback { discord_app_id } => {
                    self.stub_manager.stop_stub().await;
                    if has_sdk_ipc {
                        self.rpc_presence.pause_for_sdk_ipc().await;
                        Some(PcPresenceState::PausedForSdkIpc {
                            game_name: matched_game.name,
                            discord_app_id,
                        })
                    } else {
                        match self
                            .rpc_presence
                            .ensure_active(
                                &discord_app_id,
                                &matched_game.name,
                                self.ctx.discord_ipc_override.as_deref(),
                            )
                            .await
                        {
                            EnsureOutcome::AlreadyActive => Some(PcPresenceState::RpcFallback {
                                game_name: matched_game.name,
                                discord_app_id,
                            }),
                            EnsureOutcome::Connecting => None,
                        }
                    }
                }
            }
        } else {
            self.stub_manager.stop_stub().await;
            self.rpc_presence.stop().await;
            Some(PcPresenceState::Unmatched)
        };

        self.ctx.state.update_deck_session(|s| {
            let mut changed = false;
            if s.deck_game_name.as_deref() != Some(game.name.as_str()) {
                s.deck_game_name = Some(game.name.clone());
                changed = true;
            }
            if let Some(presence) = next_presence
                && s.presence != presence
            {
                s.presence = presence;
                changed = true;
            }
            changed
        });
        self.active_game = Some(game);
        self.push_status_if_changed(false);
    }

    fn handle_rpc_event(&mut self, event: RpcEvent) {
        if !self.rpc_presence.handle_event(&event) {
            return;
        }
        let has_sdk_ipc = self
            .active_conn
            .as_ref()
            .is_some_and(|c| !c.ipc_channels.is_empty());
        if self.active_game.is_none() || has_sdk_ipc {
            return;
        }

        let presence = match event {
            RpcEvent::Active {
                game_name,
                discord_app_id,
                ..
            } => PcPresenceState::RpcFallback {
                game_name,
                discord_app_id,
            },
            RpcEvent::Failed {
                game_name,
                discord_app_id,
                error,
                ..
            } => {
                warn!(
                    game = %game_name,
                    discord_app_id = %discord_app_id,
                    error = %error,
                    "failed to start fallback Discord IPC activity"
                );
                PcPresenceState::LaunchFailed {
                    game_name,
                    discord_app_id: Some(discord_app_id),
                }
            }
            RpcEvent::Closed {
                game_name,
                discord_app_id,
                ..
            } => {
                debug!(
                    game = %game_name,
                    discord_app_id = %discord_app_id,
                    "fallback Discord IPC activity closed"
                );
                PcPresenceState::LaunchFailed {
                    game_name,
                    discord_app_id: Some(discord_app_id),
                }
            }
        };

        self.ctx.state.update_deck_session(|s| {
            if s.presence == presence {
                false
            } else {
                s.presence = presence;
                true
            }
        });
        self.push_status_if_changed(false);
    }

    async fn remove_ipc_channel(&mut self, channel: ChannelId) {
        let now_empty_and_removed = {
            let Some(ref mut conn) = self.active_conn else {
                return;
            };
            let removed = conn.ipc_channels.remove(&channel).is_some();
            if removed {
                let count = u32::try_from(conn.ipc_channels.len()).unwrap_or(u32::MAX);
                self.ctx.state.update_deck_session(|s| {
                    if s.ipc_active_channels == count {
                        false
                    } else {
                        s.ipc_active_channels = count;
                        true
                    }
                });
            }
            removed && conn.ipc_channels.is_empty()
        };

        if now_empty_and_removed && let Some(game) = self.active_game.take() {
            self.apply_active_game(game).await;
        } else {
            self.push_status_if_changed(false);
        }
    }

    async fn handle_frame(&mut self, frame: Frame) {
        match frame {
            Frame::Control(data) => match serde_json::from_slice::<ClientMessage>(&data) {
                Ok(msg) => self.handle_control_message(msg).await,
                Err(err) => debug!(error = %err, "ignoring malformed control message"),
            },
            Frame::IpcOpen(channel) => self.handle_ipc_open(channel).await,
            Frame::IpcData { channel, payload } => self.handle_ipc_data(channel, payload).await,
            Frame::IpcClose(channel) => self.remove_ipc_channel(channel).await,
        }
    }

    async fn handle_control_message(&mut self, msg: ClientMessage) {
        match msg {
            ClientMessage::GameStarted(game) => {
                self.last_heartbeat = Some(Instant::now());
                self.apply_active_game(game).await;
            }
            ClientMessage::GameHeartbeat(game) => {
                self.last_heartbeat = Some(Instant::now());
                if !self.is_heartbeat_unchanged(&game) {
                    self.apply_active_game(game).await;
                }
            }
            ClientMessage::GameStopped => {
                self.last_heartbeat = None;
                self.stop_presence().await;
            }
            ClientMessage::RefreshDetectableDb => {
                if let Err(err) =
                    DetectableDb::refresh_shared(&self.ctx.cache_dir, &self.ctx.db, &self.ctx.state)
                        .await
                {
                    warn!(error = %err_chain(&err), "failed refreshing Discord detectable DB");
                }
                self.push_status_if_changed(true);
            }
            ClientMessage::Ping => {
                if let Some(ref conn) = self.active_conn
                    && let Ok(f) = Frame::server_message(&ServerMessage::Pong)
                {
                    let _ = conn.out_tx.try_send(f);
                }
            }
            ClientMessage::PairRequest { .. } | ClientMessage::AuthResponse { .. } => {}
        }
    }

    async fn handle_ipc_open(&mut self, channel: ChannelId) {
        let count = {
            let Some(ref mut conn) = self.active_conn else {
                return;
            };
            while conn.ipc_tasks.try_join_next().is_some() {}
            if conn.ipc_channels.len() >= MAX_IPC_CHANNELS
                || conn.ipc_channels.contains_key(&channel)
            {
                warn!(%channel, "rejected Discord IPC channel open");
                let _ = conn.out_tx.try_send(Frame::IpcClose(channel));
                return;
            }
            let (to_ipc_tx, to_ipc_rx) = mpsc::channel::<Vec<u8>>(64);
            let out_tx = conn.out_tx.clone();
            let ipc_closed_tx = conn.ipc_closed_tx.clone();
            let child_cancel = conn.cancel.child_token();
            let override_path = self.ctx.discord_ipc_override.clone();
            conn.ipc_tasks.spawn(run_ipc_bridge(
                channel,
                override_path,
                to_ipc_rx,
                out_tx,
                ipc_closed_tx,
                child_cancel,
            ));
            conn.ipc_channels.insert(channel, to_ipc_tx);
            u32::try_from(conn.ipc_channels.len()).unwrap_or(u32::MAX)
        };
        self.rpc_presence.pause_for_sdk_ipc().await;
        self.ctx.state.update_deck_session(|s| {
            let mut changed = false;
            if let PcPresenceState::RpcFallback {
                game_name,
                discord_app_id,
            } = mem::take(&mut s.presence)
            {
                s.presence = PcPresenceState::PausedForSdkIpc {
                    game_name,
                    discord_app_id,
                };
                changed = true;
            }
            if s.ipc_active_channels != count {
                s.ipc_active_channels = count;
                changed = true;
            }
            changed
        });
        self.push_status_if_changed(false);
    }

    async fn handle_ipc_data(&mut self, channel: ChannelId, payload: Vec<u8>) {
        let close_reason = {
            let Some(ref conn) = self.active_conn else {
                return;
            };
            match conn.ipc_channels.get(&channel) {
                Some(tx) => match tx.try_send(payload) {
                    Ok(()) => None,
                    Err(mpsc::error::TrySendError::Full(_)) => {
                        warn!(%channel, "closing stalled Discord IPC channel (backpressure)");
                        Some(true)
                    }
                    Err(mpsc::error::TrySendError::Closed(_)) => Some(true),
                },
                None => Some(false),
            }
        };
        if let Some(was_registered) = close_reason {
            if let Some(ref conn) = self.active_conn {
                let _ = conn.out_tx.try_send(Frame::IpcClose(channel));
            }
            if was_registered {
                self.remove_ipc_channel(channel).await;
            }
        }
    }

    fn push_status_if_changed(&mut self, force: bool) {
        let Some(ref conn) = self.active_conn else {
            return;
        };
        let status = self.ctx.state.pc_status();
        if !force && self.last_pushed_status.as_ref() == Some(&status) {
            return;
        }
        let msg = ServerMessage::PcStatus(status);
        if let Ok(frame) = Frame::server_message(&msg)
            && conn.out_tx.try_send(frame).is_ok()
            && let ServerMessage::PcStatus(sent_status) = msg
        {
            self.last_pushed_status = Some(sent_status);
        }
    }
}

enum LoopAction {
    Shutdown,
    Auth(Option<AuthenticatedSession>),
    Rpc(Option<RpcEvent>),
    Watchdog,
    IpcClosed(Option<ChannelId>),
    Incoming(Result<Option<Frame>, ProtocolError>),
}

async fn run_session_loop(
    ctx: Arc<ServerContext>,
    mut auth_rx: mpsc::Receiver<AuthenticatedSession>,
    stub_manager: StubManager,
    rpc_presence: RpcPresenceManager,
    mut rpc_events_rx: mpsc::Receiver<RpcEvent>,
    shutdown: CancellationToken,
) {
    let mut session = SessionState::new(ctx, stub_manager, rpc_presence);
    let mut watchdog = time::interval(Duration::from_secs(2));
    watchdog.set_missed_tick_behavior(time::MissedTickBehavior::Skip);

    loop {
        let (closed_fut, read_fut) = match session.active_conn.as_mut() {
            Some(conn) => (Some(&mut conn.ipc_closed_rx), Some(&mut conn.frame_reader)),
            None => (None, None),
        };
        let mut closed_rx = closed_fut;
        let mut frame_reader = read_fut;

        let action = tokio::select! {
            biased;
            () = shutdown.cancelled() => LoopAction::Shutdown,
            maybe_auth = auth_rx.recv() => LoopAction::Auth(maybe_auth),
            maybe_rpc = rpc_events_rx.recv() => LoopAction::Rpc(maybe_rpc),
            _ = watchdog.tick() => LoopAction::Watchdog,
            closed_ch = async {
                match closed_rx.as_deref_mut() {
                    Some(rx) => rx.recv().await,
                    None => future::pending().await,
                }
            } => LoopAction::IpcClosed(closed_ch),
            incoming = async {
                match frame_reader.as_deref_mut() {
                    Some(reader) => reader.read_frame().await,
                    None => future::pending().await,
                }
            } => LoopAction::Incoming(incoming),
        };

        match action {
            LoopAction::Auth(Some(next)) => session.replace_connection(next, &shutdown).await,
            LoopAction::Shutdown | LoopAction::Auth(None) => break,
            LoopAction::Rpc(Some(ev)) => session.handle_rpc_event(ev),
            LoopAction::Rpc(None) | LoopAction::IpcClosed(None) => {}
            LoopAction::Watchdog => {
                if let Some(last) = session.last_heartbeat
                    && last.elapsed() > session.ctx.heartbeat_timeout
                {
                    warn!(
                        timeout_secs = session.ctx.heartbeat_timeout.as_secs(),
                        "Deck game heartbeat timed out; stopping active presence"
                    );
                    session.last_heartbeat = None;
                    session.stop_presence().await;
                }
            }
            LoopAction::IpcClosed(Some(channel)) => session.remove_ipc_channel(channel).await,
            LoopAction::Incoming(Ok(Some(frame))) => session.handle_frame(frame).await,
            LoopAction::Incoming(Ok(None)) => {
                debug!("active Steam Deck session closed");
                session.drop_connection().await;
            }
            LoopAction::Incoming(Err(err)) => {
                debug!(error = %err, "active Steam Deck session closed with protocol error");
                session.drop_connection().await;
            }
        }
    }

    if let Some(conn) = session.active_conn.take() {
        conn.shutdown().await;
    }
    session.stub_manager.stop_stub().await;
    session.rpc_presence.stop().await;
    session.ctx.state.clear_deck_session();
}

async fn run_ipc_bridge(
    channel: ChannelId,
    override_path: Option<PathBuf>,
    mut to_ipc_rx: mpsc::Receiver<Vec<u8>>,
    out_tx: mpsc::Sender<Frame>,
    ipc_closed_tx: mpsc::Sender<ChannelId>,
    shutdown: CancellationToken,
) {
    let connect_res = tokio::select! {
        () = shutdown.cancelled() => return,
        res = LocalDiscordIpc::connect(override_path.as_deref()) => res,
    };
    let ipc = match connect_res {
        Ok(conn) => conn,
        Err(err) => {
            warn!(%channel, error = %err_chain(&err), "Discord IPC connect failed");
            let _ = out_tx.try_send(Frame::IpcClose(channel));
            let _ = ipc_closed_tx.try_send(channel);
            return;
        }
    };

    let (mut ipc_read, mut ipc_write) = ipc.into_split();
    let mut buf = vec![0_u8; IPC_BUFFER_SIZE];
    loop {
        tokio::select! {
            () = shutdown.cancelled() => break,
            incoming = to_ipc_rx.recv() => {
                match incoming {
                    Some(bytes) => {
                        let write_ok = tokio::select! {
                            () = shutdown.cancelled() => false,
                            res = ipc_write.write_all(&bytes) => res.is_ok(),
                        };
                        if !write_ok {
                            break;
                        }
                        let _ = ipc_write.flush().await;
                    },
                    None => break,
                }
            },
            read_res = ipc_read.read(&mut buf) => {
                match read_res {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        let frame = Frame::IpcData {
                            channel,
                            payload: buf[..n].to_vec(),
                        };
                        if out_tx.send(frame).await.is_err() {
                            break;
                        }
                    },
                }
            },
        }
    }
    let _ = out_tx.try_send(Frame::IpcClose(channel));
    let _ = ipc_closed_tx.try_send(channel);
}
