use core::net::SocketAddr;
use core::time::Duration;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;

use anyhow::{
    Context,
    Result,
};
use deck_discord_protocol::{
    ChannelId,
    ClientMessage,
    Frame,
    GameInfo,
    OsKind,
    PROTOCOL_VERSION,
    PcPresenceState,
    ServerMessage,
    auth,
    read_frame,
    write_frame,
};
use hashbrown::HashMap;
use parking_lot::RwLock;
use tokio::io::{
    AsyncReadExt,
    AsyncWriteExt,
};
use tokio::net::{
    TcpListener,
    TcpStream,
};
use tokio::sync::mpsc;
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
use crate::rpc_presence::RpcPresenceManager;
use crate::state::DaemonState;
use crate::stub_manager::StubManager;

const IPC_BUFFER_SIZE: usize = 16 * 1024;
const MAX_IPC_CHANNELS: usize = 64;

/// Shared runtime resources injected into the TCP relay server.
#[derive(Debug)]
pub struct ServerContext {
    pub state: Arc<DaemonState>,
    pub db: Arc<RwLock<DetectableDb>>,
    pub stub_manager: Arc<tokio::sync::Mutex<StubManager>>,
    pub rpc_presence: Arc<tokio::sync::Mutex<RpcPresenceManager>>,
    pub custom_mappings: HashMap<String, CustomGameMapping>,
    pub discord_ipc_override: Option<PathBuf>,
    pub heartbeat_timeout: Duration,
    pub cache_dir: PathBuf,
}

/// Runs the authenticated TCP relay server handling game-state and Discord IPC traffic.
pub async fn run_tcp_server(
    bind_addr: SocketAddr,
    ctx: Arc<ServerContext>,
    shutdown: CancellationToken,
) -> Result<()> {
    let listener = TcpListener::bind(bind_addr)
        .await
        .with_context(|| format!("failed to bind PC TCP relay server on {bind_addr}"))?;
    run_tcp_listener(listener, ctx, shutdown).await
}

/// Serves connections from a pre-bound [`TcpListener`] (useful for integration tests).
pub async fn run_tcp_listener(
    listener: TcpListener,
    ctx: Arc<ServerContext>,
    shutdown: CancellationToken,
) -> Result<()> {
    info!(addr = %listener.local_addr()?, "PC TCP relay server listening");

    loop {
        tokio::select! {
            () = shutdown.cancelled() => {
                ctx.stub_manager.lock().await.stop_stub().await;
                ctx.rpc_presence.lock().await.stop().await;
                return Ok(());
            },
            accepted = listener.accept() => {
                let (stream, peer) = match accepted {
                    Ok(item) => item,
                    Err(err) => {
                        warn!(error = %err, "TCP accept error");
                        continue;
                    },
                };
                let _ = stream.set_nodelay(true);
                let session_ctx = Arc::clone(&ctx);
                let session_shutdown = shutdown.child_token();
                tokio::spawn(async move {
                    if let Err(err) = handle_connection(stream, peer, session_ctx, session_shutdown).await {
                        debug!(%peer, error = %err, "Deck session ended");
                    }
                });
            },
        }
    }
}

async fn authenticate_connection<R, W>(
    reader: &mut R,
    writer: &mut W,
    peer: SocketAddr,
    ctx: &ServerContext,
) -> Result<Option<String>>
where
    R: tokio::io::AsyncRead + Unpin,
    W: tokio::io::AsyncWrite + Unpin,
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
    let first_frame = tokio::time::timeout(Duration::from_secs(15), read_frame(reader))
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
                    warn!(%peer, device = %device_name, reason, "pairing rejected");
                    let reply = ServerMessage::PairRejected {
                        error: reason.to_owned(),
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
                auth::verify_auth_hmac(&token, &nonce_hex, &response_hmac_hex).unwrap_or(false);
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

#[expect(
    clippy::too_many_lines,
    reason = "multiplexed session select loop handling control and IPC frames"
)]
async fn handle_connection(
    stream: TcpStream,
    peer: SocketAddr,
    ctx: Arc<ServerContext>,
    shutdown: CancellationToken,
) -> Result<()> {
    let (mut reader, mut writer) = stream.into_split();
    let Some(device_name) = authenticate_connection(&mut reader, &mut writer, peer, &ctx).await?
    else {
        return Ok(());
    };

    info!(%peer, device = %device_name, "Steam Deck authenticated");
    let session_id = ctx.state.begin_session(device_name, shutdown.clone());

    let (out_tx, mut out_rx) = mpsc::channel::<Frame>(256);
    let writer_task = tokio::spawn(async move {
        while let Some(frame) = out_rx.recv().await {
            if write_frame(&mut writer, &frame).await.is_err() {
                break;
            }
        }
    });

    // Push initial status snapshot right after authentication.
    push_status(&ctx, &out_tx).await;

    let mut ipc_channels: HashMap<ChannelId, mpsc::Sender<Vec<u8>>> = HashMap::new();
    let (ipc_closed_tx, mut ipc_closed_rx) = mpsc::channel::<ChannelId>(64);
    let mut last_heartbeat: Option<Instant> = None;
    let mut watchdog = tokio::time::interval(Duration::from_secs(2));
    watchdog.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        tokio::select! {
            () = shutdown.cancelled() => break,
            _ = watchdog.tick() => {
                if let Some(last) = last_heartbeat
                    && last.elapsed() > ctx.heartbeat_timeout
                {
                    warn!(timeout_secs = ctx.heartbeat_timeout.as_secs(), "Deck game heartbeat timed out; stopping stub");
                    stop_active_game(&ctx, &out_tx).await;
                    last_heartbeat = None;
                }
            },
            Some(closed_ch) = ipc_closed_rx.recv() => {
                remove_ipc_channel(&mut ipc_channels, closed_ch, &ctx, &out_tx).await;
            },
            frame_res = read_frame(&mut reader) => {
                let Ok(Some(frame)) = frame_res else { break };
                match frame {
                    Frame::Control(data) => {
                        let Ok(msg) = serde_json::from_slice::<ClientMessage>(&data) else {
                            continue;
                        };
                        match msg {
                            ClientMessage::GameStarted(game) | ClientMessage::GameHeartbeat(game) => {
                                last_heartbeat = Some(Instant::now());
                                apply_active_game(&ctx, &game, !ipc_channels.is_empty(), &out_tx).await;
                            },
                            ClientMessage::GameStopped => {
                                last_heartbeat = None;
                                stop_active_game(&ctx, &out_tx).await;
                            },
                            ClientMessage::RefreshDetectableDb => {
                                if let Err(err) =
                                    DetectableDb::refresh_shared(&ctx.cache_dir, &ctx.db, &ctx.state).await
                                {
                                    warn!(error = %err, "failed refreshing Discord detectable DB");
                                }
                                push_status(&ctx, &out_tx).await;
                            },
                            ClientMessage::Ping => {
                                if let Ok(f) = Frame::server_message(&ServerMessage::Pong) {
                                    let _ = out_tx.send(f).await;
                                }
                            },
                            ClientMessage::PairRequest { .. } | ClientMessage::AuthResponse { .. } => {},
                        }
                    },
                    Frame::IpcOpen(channel) => {
                        if ipc_channels.len() >= MAX_IPC_CHANNELS || ipc_channels.contains_key(&channel) {
                            warn!(%channel, "rejected Discord IPC channel open");
                            let _ = out_tx.send(Frame::IpcClose(channel)).await;
                            continue;
                        }
                        if let Some(tx) = spawn_ipc_bridge(
                            channel,
                            ctx.discord_ipc_override.clone(),
                            out_tx.clone(),
                            ipc_closed_tx.clone(),
                            shutdown.child_token(),
                        ).await {
                            ipc_channels.insert(channel, tx);
                            ctx.rpc_presence.lock().await.pause_for_sdk_ipc().await;
                            ctx.state.update_snapshot(|s| {
                                if let PcPresenceState::RpcFallback {
                                    game_name,
                                    discord_app_id,
                                } = core::mem::take(&mut s.presence)
                                {
                                    s.presence = PcPresenceState::PausedForSdkIpc {
                                        game_name,
                                        discord_app_id,
                                    };
                                }
                                s.ipc_active_channels =
                                    u32::try_from(ipc_channels.len()).unwrap_or(u32::MAX);
                            });
                            push_status(&ctx, &out_tx).await;
                        } else {
                            let _ = out_tx.send(Frame::IpcClose(channel)).await;
                        }
                    },
                    Frame::IpcData { channel, payload } => {
                        if let Some(tx) = ipc_channels.get(&channel) {
                            if tx.send(payload).await.is_err() {
                                remove_ipc_channel(&mut ipc_channels, channel, &ctx, &out_tx).await;
                                let _ = out_tx.send(Frame::IpcClose(channel)).await;
                            }
                        } else {
                            let _ = out_tx.send(Frame::IpcClose(channel)).await;
                        }
                    },
                    Frame::IpcClose(channel) => {
                        remove_ipc_channel(&mut ipc_channels, channel, &ctx, &out_tx).await;
                    },
                }
            },
        }
    }

    ipc_channels.clear();
    if ctx.state.end_session(session_id) {
        ctx.stub_manager.lock().await.stop_stub().await;
        ctx.rpc_presence.lock().await.stop().await;
    }
    drop(out_tx);
    let _ = writer_task.await;
    Ok(())
}

async fn remove_ipc_channel(
    ipc_channels: &mut HashMap<ChannelId, mpsc::Sender<Vec<u8>>>,
    channel: ChannelId,
    ctx: &ServerContext,
    out_tx: &mpsc::Sender<Frame>,
) {
    if ipc_channels.remove(&channel).is_some() {
        ctx.state.update_snapshot(|s| {
            s.ipc_active_channels = u32::try_from(ipc_channels.len()).unwrap_or(u32::MAX);
        });
        push_status(ctx, out_tx).await;
    }
}

async fn apply_active_game(
    ctx: &ServerContext,
    game: &GameInfo,
    has_sdk_ipc: bool,
    out_tx: &mpsc::Sender<Frame>,
) {
    let matched = {
        let db = ctx.db.read();
        db.resolve_game(game, OsKind::current(), &ctx.custom_mappings)
    };

    let presence = if let Some(matched_game) = matched {
        match matched_game.strategy {
            PresenceStrategy::Stub(target) => {
                ctx.rpc_presence.lock().await.stop().await;
                let start_result = ctx
                    .stub_manager
                    .lock()
                    .await
                    .start_stub(&matched_game.name, &target, game)
                    .await;
                match start_result {
                    Ok(path) => PcPresenceState::Stub {
                        game_name: matched_game.name,
                        discord_app_id: target.discord_app_id,
                        stub_path: path.display().to_string(),
                    },
                    Err(err) => {
                        warn!(error = %err, game = %matched_game.name, "failed to launch stub process");
                        PcPresenceState::LaunchFailed {
                            game_name: matched_game.name,
                            discord_app_id: target.discord_app_id,
                        }
                    }
                }
            }
            PresenceStrategy::RpcFallback {
                discord_app_id: app_id,
            } => {
                ctx.stub_manager.lock().await.stop_stub().await;
                if has_sdk_ipc {
                    ctx.rpc_presence.lock().await.pause_for_sdk_ipc().await;
                    PcPresenceState::PausedForSdkIpc {
                        game_name: matched_game.name,
                        discord_app_id: app_id,
                    }
                } else {
                    match ctx
                        .rpc_presence
                        .lock()
                        .await
                        .ensure_active(
                            &app_id,
                            &matched_game.name,
                            ctx.discord_ipc_override.as_deref(),
                        )
                        .await
                    {
                        Ok(()) => PcPresenceState::RpcFallback {
                            game_name: matched_game.name,
                            discord_app_id: app_id,
                        },
                        Err(err) => {
                            warn!(
                                error = %err,
                                game = %matched_game.name,
                                discord_app_id = %app_id,
                                "failed to start fallback Discord IPC activity"
                            );
                            PcPresenceState::LaunchFailed {
                                game_name: matched_game.name,
                                discord_app_id: Some(app_id),
                            }
                        }
                    }
                }
            }
        }
    } else {
        ctx.stub_manager.lock().await.stop_stub().await;
        ctx.rpc_presence.lock().await.stop().await;
        PcPresenceState::Unmatched
    };

    ctx.state.update_snapshot(|s| {
        s.deck_game_name = Some(game.name.clone());
        s.presence = presence;
    });
    push_status(ctx, out_tx).await;
}

async fn stop_active_game(ctx: &ServerContext, out_tx: &mpsc::Sender<Frame>) {
    ctx.stub_manager.lock().await.stop_stub().await;
    ctx.rpc_presence.lock().await.stop().await;
    ctx.state.update_snapshot(|s| {
        s.deck_game_name = None;
        s.presence = PcPresenceState::Idle;
    });
    push_status(ctx, out_tx).await;
}

async fn push_status(ctx: &ServerContext, out_tx: &mpsc::Sender<Frame>) {
    let status = ctx.state.snapshot().to_server_status();
    if let Ok(frame) = Frame::server_message(&status) {
        let _ = out_tx.send(frame).await;
    }
}

async fn spawn_ipc_bridge(
    channel: ChannelId,
    discord_ipc_override: Option<PathBuf>,
    out_tx: mpsc::Sender<Frame>,
    ipc_closed_tx: mpsc::Sender<ChannelId>,
    shutdown: CancellationToken,
) -> Option<mpsc::Sender<Vec<u8>>> {
    let ipc = match LocalDiscordIpc::connect(discord_ipc_override.as_deref()).await {
        Ok(conn) => conn,
        Err(err) => {
            warn!(%channel, error = %err, "Discord IPC connect failed");
            return None;
        }
    };

    let (mut ipc_read, mut ipc_write) = ipc.into_split();
    let (to_ipc_tx, mut to_ipc_rx) = mpsc::channel::<Vec<u8>>(64);

    tokio::spawn(async move {
        let mut buf = vec![0_u8; IPC_BUFFER_SIZE];
        loop {
            tokio::select! {
                () = shutdown.cancelled() => break,
                incoming = to_ipc_rx.recv() => {
                    match incoming {
                        Some(bytes) => {
                            if ipc_write.write_all(&bytes).await.is_err() {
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
        let _ = out_tx.send(Frame::IpcClose(channel)).await;
        let _ = ipc_closed_tx.send(channel).await;
    });

    Some(to_ipc_tx)
}
