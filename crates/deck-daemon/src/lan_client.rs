use core::net::{
    Ipv4Addr,
    SocketAddr,
};
use core::time::Duration;
use std::sync::Arc;

use anyhow::{
    Context,
    Result,
    bail,
};
use deck_discord_protocol::discovery::DiscoverPacket;
use deck_discord_protocol::{
    ClientMessage,
    Frame,
    OsKind,
    ServerMessage,
    auth,
    read_frame,
    write_frame,
};
use serde::{
    Deserialize,
    Serialize,
};
use tokio::net::tcp::{
    OwnedReadHalf,
    OwnedWriteHalf,
};
use tokio::net::{
    TcpStream,
    UdpSocket,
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

use crate::config::{
    LanDesiredState,
    LanTarget,
};
use crate::ipc_listener::IpcRegistry;
use crate::state::{
    ConnectionState,
    DeckState,
};

const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

enum SessionExit {
    Shutdown,
    TargetChanged,
    Disconnected,
}

async fn read_server_control<R: tokio::io::AsyncRead + Unpin>(
    reader: &mut R,
    stage: &str,
) -> Result<ServerMessage> {
    let frame = tokio::time::timeout(HANDSHAKE_TIMEOUT, read_frame(reader))
        .await
        .with_context(|| format!("timed out waiting for {stage}"))??
        .with_context(|| format!("PC closed connection before {stage}"))?;
    let Frame::Control(raw) = frame else {
        bail!("expected control frame for {stage}");
    };
    Ok(serde_json::from_slice(&raw)?)
}

/// A PC daemon discovered via UDP LAN broadcast.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiscoveredPc {
    pub pc_id: String,
    pub hostname: String,
    pub ip: String,
    pub tcp_port: u16,
    pub os: OsKind,
    pub pairing_open: bool,
}

/// Successful pairing metadata returned by [`pair_with_pc`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PairSuccess {
    pub pc_hostname: String,
    pub pc_os: OsKind,
    pub auth_token: String,
}

/// Broadcasts a UDP discovery probe on the LAN and gathers responding PC daemons.
pub async fn discover_pcs(discovery_port: u16, timeout: Duration) -> Result<Vec<DiscoveredPc>> {
    let socket = UdpSocket::bind(SocketAddr::from((Ipv4Addr::UNSPECIFIED, 0)))
        .await
        .context("failed to bind UDP socket for discovery")?;
    socket
        .set_broadcast(true)
        .context("failed enabling UDP broadcast")?;

    let probe = DiscoverPacket::probe().encode()?;
    let target = SocketAddr::from((Ipv4Addr::BROADCAST, discovery_port));
    socket.send_to(&probe, target).await?;

    let mut found = Vec::new();
    let mut seen_ids = hashbrown::HashSet::new();
    let mut buf = [0_u8; 2048];
    let deadline = tokio::time::Instant::now() + timeout;

    loop {
        let now = tokio::time::Instant::now();
        if now >= deadline {
            break;
        }
        let recv = tokio::time::timeout(deadline - now, socket.recv_from(&mut buf)).await;
        let Ok(Ok((len, peer))) = recv else {
            break;
        };
        if let Ok(DiscoverPacket::Announce {
            pc_id,
            hostname,
            os,
            tcp_port,
            pairing_open,
            ..
        }) = DiscoverPacket::decode(&buf[..len])
            && !seen_ids.contains(pc_id.as_str())
        {
            seen_ids.insert(pc_id.clone());
            found.push(DiscoveredPc {
                pc_id,
                hostname,
                ip: peer.ip().to_string(),
                tcp_port,
                os,
                pairing_open,
            });
        }
    }

    Ok(found)
}

/// Performs 6-digit PIN pairing against a PC daemon and returns the long-lived auth token.
pub async fn pair_with_pc(
    host: &str,
    port: u16,
    pin: &str,
    device_name: &str,
) -> Result<PairSuccess> {
    let addr = format!("{host}:{port}");
    let stream = tokio::time::timeout(Duration::from_secs(10), TcpStream::connect(&addr))
        .await
        .with_context(|| format!("timed out connecting to {addr}"))?
        .with_context(|| format!("failed connecting to {addr}"))?;
    let _ = stream.set_nodelay(true);
    let (mut reader, mut writer) = stream.into_split();

    let ServerMessage::Hello {
        pc_hostname, pc_os, ..
    } = read_server_control(&mut reader, "Hello").await?
    else {
        bail!("expected Hello message from PC");
    };

    let req = ClientMessage::PairRequest {
        pin: pin.to_owned(),
        device_name: device_name.to_owned(),
    };
    write_frame(&mut writer, &Frame::client_message(&req)?).await?;

    match read_server_control(&mut reader, "PairResult").await? {
        ServerMessage::PairResult {
            ok: true,
            auth_token: Some(auth_token),
            ..
        } => Ok(PairSuccess {
            pc_hostname,
            pc_os,
            auth_token,
        }),
        ServerMessage::PairResult { error, .. } => {
            bail!(
                "{}",
                error.unwrap_or_else(|| "pairing rejected by PC".to_owned())
            )
        }
        _ => bail!("unexpected reply to PairRequest"),
    }
}

/// Runs a persistent, auto-reconnecting authenticated relay session that reacts to
/// [`LanDesiredState`] updates without respawning this task.
pub async fn run_connection_loop(
    mut desired_rx: watch::Receiver<LanDesiredState>,
    state: Arc<DeckState>,
    registry: Arc<IpcRegistry>,
    mut outgoing_rx: mpsc::Receiver<Frame>,
    shutdown: CancellationToken,
) {
    let mut backoff_secs = 1_u64;

    loop {
        if shutdown.is_cancelled() {
            break;
        }
        let desired = desired_rx.borrow_and_update().clone();
        let target = match desired {
            LanDesiredState::Disabled => {
                reset_disconnected_state(&state, ConnectionState::Disabled, None);
                if !wait_while_idle(&mut desired_rx, &mut outgoing_rx, &shutdown).await {
                    break;
                }
                backoff_secs = 1;
                continue;
            }
            LanDesiredState::NotPaired => {
                reset_disconnected_state(&state, ConnectionState::NotPaired, None);
                if !wait_while_idle(&mut desired_rx, &mut outgoing_rx, &shutdown).await {
                    break;
                }
                backoff_secs = 1;
                continue;
            }
            LanDesiredState::Connect(target) => target,
        };

        state.update(|s| {
            s.connection_state = ConnectionState::Connecting;
        });

        let outcome = run_single_session(
            &target,
            &mut desired_rx,
            &state,
            &registry,
            &mut outgoing_rx,
            &shutdown,
        )
        .await;

        registry.close_all();

        // Drain stale queued IPC data frames from the dead connection.
        while outgoing_rx.try_recv().is_ok() {}

        match outcome {
            Ok(SessionExit::Shutdown) => break,
            Ok(SessionExit::TargetChanged) => {
                backoff_secs = 1;
                continue;
            }
            Ok(SessionExit::Disconnected) => {
                reset_disconnected_state(&state, ConnectionState::Disconnected, None);
                backoff_secs = 1;
            }
            Err(err) => {
                warn!(error = %err, host = %target.host, port = target.port, "LAN relay session error");
                reset_disconnected_state(
                    &state,
                    ConnectionState::Disconnected,
                    Some(err.to_string()),
                );
            }
        }

        if shutdown.is_cancelled() {
            break;
        }

        tokio::select! {
            () = shutdown.cancelled() => break,
            changed = desired_rx.changed() => {
                if changed.is_err() {
                    break;
                }
                backoff_secs = 1;
            },
            () = tokio::time::sleep(Duration::from_secs(backoff_secs)) => {
                backoff_secs = (backoff_secs * 2).min(15);
            },
        }
    }
}

fn reset_disconnected_state(
    state: &DeckState,
    connection_state: ConnectionState,
    last_error: Option<String>,
) {
    state.update(|s| {
        s.connection_state = connection_state;
        s.last_error = last_error;
        s.pc_matched_game = None;
        s.pc_discord_app_id = None;
        s.pc_stub_path = None;
        s.pc_stub_running = false;
        s.pc_rpc_fallback_active = false;
        s.pc_ipc_active_channels = 0;
    });
}

async fn wait_while_idle(
    desired_rx: &mut watch::Receiver<LanDesiredState>,
    outgoing_rx: &mut mpsc::Receiver<Frame>,
    shutdown: &CancellationToken,
) -> bool {
    loop {
        tokio::select! {
            () = shutdown.cancelled() => return false,
            changed = desired_rx.changed() => return changed.is_ok(),
            out = outgoing_rx.recv() => {
                if out.is_none() {
                    return false;
                }
            },
        }
    }
}

async fn connect_and_authenticate(
    target: &LanTarget,
    state: &DeckState,
) -> Result<(OwnedReadHalf, OwnedWriteHalf)> {
    let addr = format!("{}:{}", target.host, target.port);
    let stream = tokio::time::timeout(Duration::from_secs(8), TcpStream::connect(&addr))
        .await
        .with_context(|| format!("timed out connecting to {addr}"))?
        .with_context(|| format!("failed connecting to {addr}"))?;
    let _ = stream.set_nodelay(true);
    let (mut reader, mut writer) = stream.into_split();

    let ServerMessage::Hello {
        nonce_hex,
        pc_hostname,
        pc_os,
        ..
    } = read_server_control(&mut reader, "Hello").await?
    else {
        bail!("expected Hello message");
    };

    let response_hmac_hex = auth::compute_auth_hmac_hex(&target.token, &nonce_hex)?;
    let auth_msg = ClientMessage::AuthResponse {
        device_name: target.device_name.clone(),
        response_hmac_hex,
    };
    write_frame(&mut writer, &Frame::client_message(&auth_msg)?).await?;

    match read_server_control(&mut reader, "AuthResult").await? {
        ServerMessage::AuthResult { ok: true, .. } => {}
        ServerMessage::AuthResult { error, .. } => {
            bail!(
                "{}",
                error.unwrap_or_else(|| "authentication rejected".to_owned())
            );
        }
        _ => bail!("unexpected reply to AuthResponse"),
    }

    info!(%addr, pc = %pc_hostname, "authenticated to PC relay daemon");
    state.update(|s| {
        s.connection_state = ConnectionState::Connected;
        s.last_error = None;
        s.config.pc_hostname = Some(pc_hostname);
        s.config.pc_os = Some(pc_os);
    });

    Ok((reader, writer))
}

async fn run_single_session(
    target: &LanTarget,
    desired_rx: &mut watch::Receiver<LanDesiredState>,
    state: &DeckState,
    registry: &IpcRegistry,
    outgoing_rx: &mut mpsc::Receiver<Frame>,
    shutdown: &CancellationToken,
) -> Result<SessionExit> {
    let (mut reader, mut writer) = tokio::select! {
        () = shutdown.cancelled() => return Ok(SessionExit::Shutdown),
        changed = desired_rx.changed() => {
            return Ok(if changed.is_ok() {
                SessionExit::TargetChanged
            } else {
                SessionExit::Shutdown
            });
        },
        res = connect_and_authenticate(target, state) => res?,
    };

    // Immediately sync the active game if one is already running on connect.
    if let Some(game) = state.active_game() {
        let start = ClientMessage::GameStarted(game);
        write_frame(&mut writer, &Frame::client_message(&start)?).await?;
    }

    let mut ping_interval = tokio::time::interval(Duration::from_secs(10));
    ping_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        tokio::select! {
            () = shutdown.cancelled() => {
                let _ = write_frame(&mut writer, &Frame::client_message(&ClientMessage::GameStopped)?).await;
                return Ok(SessionExit::Shutdown);
            },
            changed = desired_rx.changed() => {
                let _ = write_frame(&mut writer, &Frame::client_message(&ClientMessage::GameStopped)?).await;
                return Ok(if changed.is_ok() {
                    SessionExit::TargetChanged
                } else {
                    SessionExit::Shutdown
                });
            },
            _ = ping_interval.tick() => {
                write_frame(&mut writer, &Frame::client_message(&ClientMessage::Ping)?).await?;
            },
            out = outgoing_rx.recv() => {
                match out {
                    Some(frame) => {
                        write_frame(&mut writer, &frame).await?;
                    },
                    None => return Ok(SessionExit::Shutdown),
                }
            },
            incoming = read_frame(&mut reader) => {
                let Some(frame) = incoming? else {
                    return Ok(SessionExit::Disconnected);
                };
                match frame {
                    Frame::Control(raw) => {
                        if let Ok(msg) = serde_json::from_slice::<ServerMessage>(&raw) {
                            state.apply_pc_status(msg);
                        }
                    },
                    Frame::IpcData { channel, payload } => {
                        registry.deliver(channel, payload).await;
                    },
                    Frame::IpcClose(channel) => {
                        registry.close_channel(channel);
                    },
                    Frame::IpcOpen(_) => {},
                }
            },
        }
    }
}
