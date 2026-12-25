use core::net::{
    IpAddr,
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
    AuthToken,
    ClientMessage,
    Frame,
    FrameReader,
    OsKind,
    PROTOCOL_VERSION,
    ServerMessage,
    auth,
    write_frame,
};
use hashbrown::HashSet;
use serde::{
    Deserialize,
    Serialize,
};
use tokio::io::AsyncRead;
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
use tokio::task::JoinHandle;
use tokio::time::{
    self,
    Instant,
    MissedTickBehavior,
};
use tokio_util::sync::CancellationToken;
use tracing::{
    debug,
    info,
    warn,
};

use crate::config::{
    LanDesiredState,
    LanTarget,
};
use crate::err_chain;
use crate::ipc_listener::IpcRegistry;
use crate::state::{
    ConnectedPeer,
    ConnectionState,
    DeckState,
    set_if_changed,
};

const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
const PAIR_TIMEOUT: Duration = Duration::from_secs(12);

enum SessionExit {
    Shutdown,
    TargetChanged,
    Disconnected,
}

/// Outbound queues feeding the active LAN session.
#[derive(Debug)]
pub struct LanOutbound {
    pub control_rx: mpsc::Receiver<ClientMessage>,
    pub ipc_rx: mpsc::Receiver<Frame>,
}

async fn read_server_control<R: AsyncRead + Unpin>(
    frame_reader: &mut FrameReader<R>,
    stage: &str,
) -> Result<ServerMessage> {
    let frame = time::timeout(HANDSHAKE_TIMEOUT, frame_reader.read_frame())
        .await
        .with_context(|| format!("timed out waiting for {stage}"))??
        .with_context(|| format!("PC closed connection before {stage}"))?;
    let Frame::Control(raw) = frame else {
        bail!("expected control frame for {stage}");
    };
    Ok(serde_json::from_slice(&raw)?)
}

fn check_protocol_version(peer_version: u16) -> Result<()> {
    if peer_version != PROTOCOL_VERSION {
        bail!(
            "protocol version mismatch (PC uses v{peer_version}, Deck expects v{PROTOCOL_VERSION})"
        );
    }
    Ok(())
}

/// A PC daemon discovered via UDP LAN broadcast.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiscoveredPc {
    pub pc_id: String,
    pub hostname: String,
    pub ip: IpAddr,
    pub tcp_port: u16,
    pub os: OsKind,
    pub pairing_open: bool,
}

/// Successful pairing metadata returned by [`pair_with_pc`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PairSuccess {
    pub pc_hostname: String,
    pub pc_os: OsKind,
    pub auth_token: AuthToken,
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
    let mut seen_ids = HashSet::new();
    let mut buf = [0_u8; 2048];
    let deadline = Instant::now() + timeout;

    loop {
        let now = Instant::now();
        if now >= deadline {
            break;
        }
        let recv = time::timeout(deadline - now, socket.recv_from(&mut buf)).await;
        let Ok(Ok((len, peer))) = recv else {
            break;
        };
        if let Ok(DiscoverPacket::Announce {
            pc_id,
            hostname,
            os,
            tcp_port,
            protocol_version,
            pairing_open,
            ..
        }) = DiscoverPacket::decode(&buf[..len])
            && protocol_version == PROTOCOL_VERSION
            && seen_ids.insert(pc_id.clone())
        {
            found.push(DiscoveredPc {
                pc_id,
                hostname,
                ip: peer.ip(),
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
    time::timeout(
        PAIR_TIMEOUT,
        pair_with_pc_inner(host, port, pin, device_name),
    )
    .await
    .context("pairing timed out")?
}

async fn pair_with_pc_inner(
    host: &str,
    port: u16,
    pin: &str,
    device_name: &str,
) -> Result<PairSuccess> {
    let stream = time::timeout(Duration::from_secs(8), TcpStream::connect((host, port)))
        .await
        .with_context(|| format!("timed out connecting to {host}:{port}"))?
        .with_context(|| format!("failed connecting to {host}:{port}"))?;
    let _ = stream.set_nodelay(true);
    let (reader, mut writer) = stream.into_split();
    let mut frame_reader = FrameReader::new(reader);

    let ServerMessage::Hello {
        protocol_version,
        pc_hostname,
        pc_os,
        ..
    } = read_server_control(&mut frame_reader, "Hello").await?
    else {
        bail!("expected Hello message from PC");
    };
    check_protocol_version(protocol_version)?;

    let req = ClientMessage::PairRequest {
        pin: pin.to_owned(),
        device_name: device_name.to_owned(),
    };
    write_frame(&mut writer, &Frame::client_message(&req)?).await?;

    match read_server_control(&mut frame_reader, "PairResult").await? {
        ServerMessage::PairAccepted { auth_token } => Ok(PairSuccess {
            pc_hostname,
            pc_os,
            auth_token,
        }),
        ServerMessage::PairRejected { error } => bail!("{error}"),
        _ => bail!("unexpected reply to PairRequest"),
    }
}

/// Runs a persistent, auto-reconnecting authenticated relay session that reacts to
/// [`LanDesiredState`] updates without respawning this task.
pub async fn run_connection_loop(
    mut desired_rx: watch::Receiver<LanDesiredState>,
    state: Arc<DeckState>,
    registry: Arc<IpcRegistry>,
    mut outbound: LanOutbound,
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
                if !wait_while_idle(&mut desired_rx, &mut outbound, &shutdown).await {
                    break;
                }
                backoff_secs = 1;
                continue;
            }
            LanDesiredState::NotPaired => {
                reset_disconnected_state(&state, ConnectionState::NotPaired, None);
                if !wait_while_idle(&mut desired_rx, &mut outbound, &shutdown).await {
                    break;
                }
                backoff_secs = 1;
                continue;
            }
            LanDesiredState::Connect(target) => target,
        };

        state.update(|s| set_if_changed(&mut s.connection_state, ConnectionState::Connecting));

        let outcome = run_single_session(
            &target,
            &mut desired_rx,
            &state,
            &registry,
            &mut outbound,
            &shutdown,
        )
        .await;

        registry.set_connected(false);
        drain_ipc(&mut outbound.ipc_rx);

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
                warn!(error = %err_chain(&err), host = %target.host, port = target.port, "LAN relay session error");
                reset_disconnected_state(
                    &state,
                    ConnectionState::Disconnected,
                    Some(format!("{err:#}")),
                );
            }
        }

        if shutdown.is_cancelled()
            || !wait_backoff(backoff_secs, &mut desired_rx, &mut outbound, &shutdown).await
        {
            break;
        }
        backoff_secs = (backoff_secs * 2).min(15);
    }
}

fn reset_disconnected_state(
    state: &DeckState,
    connection_state: ConnectionState,
    last_error: Option<String>,
) {
    state.update(|s| {
        let mut changed = set_if_changed(&mut s.connection_state, connection_state);
        changed |= set_if_changed(&mut s.last_error, last_error);
        changed |= s.connected_peer.take().is_some();
        changed |= s.pc_status.take().is_some();
        changed
    });
}

fn drain_ipc(ipc_rx: &mut mpsc::Receiver<Frame>) {
    while ipc_rx.try_recv().is_ok() {}
}

async fn wait_while_idle(
    desired_rx: &mut watch::Receiver<LanDesiredState>,
    outbound: &mut LanOutbound,
    shutdown: &CancellationToken,
) -> bool {
    loop {
        tokio::select! {
            () = shutdown.cancelled() => return false,
            changed = desired_rx.changed() => return changed.is_ok(),
            ctrl = outbound.control_rx.recv() => {
                if ctrl.is_none() {
                    return false;
                }
            },
            ipc = outbound.ipc_rx.recv() => {
                if ipc.is_none() {
                    return false;
                }
            },
        }
    }
}

async fn wait_backoff(
    backoff_secs: u64,
    desired_rx: &mut watch::Receiver<LanDesiredState>,
    outbound: &mut LanOutbound,
    shutdown: &CancellationToken,
) -> bool {
    let sleep = time::sleep(Duration::from_secs(backoff_secs));
    tokio::pin!(sleep);
    loop {
        tokio::select! {
            () = shutdown.cancelled() => return false,
            changed = desired_rx.changed() => return changed.is_ok(),
            () = &mut sleep => return true,
            ctrl = outbound.control_rx.recv() => {
                if ctrl.is_none() {
                    return false;
                }
            },
            ipc = outbound.ipc_rx.recv() => {
                if ipc.is_none() {
                    return false;
                }
            },
        }
    }
}

async fn connect_and_authenticate(
    target: &LanTarget,
    state: &DeckState,
) -> Result<(FrameReader<OwnedReadHalf>, OwnedWriteHalf)> {
    let host = target.host.as_str();
    let port = target.port;
    let stream = time::timeout(Duration::from_secs(8), TcpStream::connect((host, port)))
        .await
        .with_context(|| format!("timed out connecting to {host}:{port}"))?
        .with_context(|| format!("failed connecting to {host}:{port}"))?;
    let _ = stream.set_nodelay(true);
    let (reader, mut writer) = stream.into_split();
    let mut frame_reader = FrameReader::new(reader);

    let ServerMessage::Hello {
        protocol_version,
        nonce_hex,
        pc_hostname,
        pc_os,
        ..
    } = read_server_control(&mut frame_reader, "Hello").await?
    else {
        bail!("expected Hello message");
    };
    check_protocol_version(protocol_version)?;

    let response_hmac_hex = auth::compute_auth_hmac_hex(&target.token, &nonce_hex)?;
    let auth_msg = ClientMessage::AuthResponse {
        device_name: target.device_name.clone(),
        response_hmac_hex,
    };
    write_frame(&mut writer, &Frame::client_message(&auth_msg)?).await?;

    match read_server_control(&mut frame_reader, "AuthResult").await? {
        ServerMessage::AuthAccepted => {}
        ServerMessage::AuthRejected { error } => bail!("{error}"),
        _ => bail!("unexpected reply to AuthResponse"),
    }

    info!(host, port, pc = %pc_hostname, "authenticated to PC relay daemon");
    let peer = Some(ConnectedPeer {
        hostname: pc_hostname,
        os: pc_os,
    });
    state.update(|s| {
        let mut changed = set_if_changed(&mut s.connection_state, ConnectionState::Connected);
        changed |= s.last_error.take().is_some();
        changed |= set_if_changed(&mut s.connected_peer, peer);
        changed
    });

    Ok((frame_reader, writer))
}

fn spawn_session_writer(
    mut writer: OwnedWriteHalf,
    cancel: CancellationToken,
) -> (mpsc::Sender<Frame>, JoinHandle<()>) {
    let (tx, mut rx) = mpsc::channel::<Frame>(256);
    let handle = tokio::spawn(async move {
        loop {
            tokio::select! {
                () = cancel.cancelled() => break,
                item = rx.recv() => {
                    let Some(frame) = item else { break };
                    if write_frame(&mut writer, &frame).await.is_err() {
                        break;
                    }
                },
            }
        }
    });
    (tx, handle)
}

async fn run_single_session(
    target: &LanTarget,
    desired_rx: &mut watch::Receiver<LanDesiredState>,
    state: &DeckState,
    registry: &IpcRegistry,
    outbound: &mut LanOutbound,
    shutdown: &CancellationToken,
) -> Result<SessionExit> {
    let (mut frame_reader, writer) = tokio::select! {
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

    let writer_cancel = shutdown.child_token();
    let (writer_tx, writer_task) = spawn_session_writer(writer, writer_cancel.clone());
    registry.set_connected(true);

    // Explicitly reconcile PC presence on every connect (prevents orphaned stubs on idle reconnect).
    let initial_msg = state
        .active_game_for_relay()
        .map_or(ClientMessage::GameStopped, ClientMessage::GameStarted);
    let _ = writer_tx.send(Frame::client_message(&initial_msg)?).await;

    let exit = run_session_io(
        &mut frame_reader,
        &writer_tx,
        desired_rx,
        state,
        registry,
        outbound,
        shutdown,
    )
    .await;

    writer_cancel.cancel();
    drop(writer_tx);
    let _ = writer_task.await;
    exit
}

async fn run_session_io(
    frame_reader: &mut FrameReader<OwnedReadHalf>,
    writer_tx: &mpsc::Sender<Frame>,
    desired_rx: &mut watch::Receiver<LanDesiredState>,
    state: &DeckState,
    registry: &IpcRegistry,
    outbound: &mut LanOutbound,
    shutdown: &CancellationToken,
) -> Result<SessionExit> {
    let mut ping_interval = time::interval(Duration::from_secs(10));
    ping_interval.set_missed_tick_behavior(MissedTickBehavior::Skip);

    loop {
        tokio::select! {
            biased;
            () = shutdown.cancelled() => {
                if let Ok(frame) = Frame::client_message(&ClientMessage::GameStopped) {
                    let _ = writer_tx.try_send(frame);
                }
                return Ok(SessionExit::Shutdown);
            },
            changed = desired_rx.changed() => {
                if let Ok(frame) = Frame::client_message(&ClientMessage::GameStopped) {
                    let _ = writer_tx.try_send(frame);
                }
                return Ok(if changed.is_ok() {
                    SessionExit::TargetChanged
                } else {
                    SessionExit::Shutdown
                });
            },
            ctrl = outbound.control_rx.recv() => {
                let Some(msg) = ctrl else { return Ok(SessionExit::Shutdown) };
                let frame = Frame::client_message(&msg)?;
                if writer_tx.send(frame).await.is_err() {
                    return Ok(SessionExit::Disconnected);
                }
            },
            _ = ping_interval.tick() => {
                if let Ok(frame) = Frame::client_message(&ClientMessage::Ping)
                    && writer_tx.try_send(frame).is_err()
                {
                    return Ok(SessionExit::Disconnected);
                }
            },
            incoming = frame_reader.read_frame() => {
                let Some(frame) = incoming? else {
                    return Ok(SessionExit::Disconnected);
                };
                match frame {
                    Frame::Control(raw) => match serde_json::from_slice::<ServerMessage>(&raw) {
                        Ok(ServerMessage::PcStatus(pc_status)) => {
                            state.apply_pc_status(pc_status);
                        }
                        Ok(_) => {}
                        Err(err) => debug!(error = %err, "ignoring malformed server control frame"),
                    },
                    Frame::IpcData { channel, payload } => {
                        if !registry.try_deliver(channel, payload) {
                            let _ = writer_tx.try_send(Frame::IpcClose(channel));
                        }
                    },
                    Frame::IpcClose(channel) => {
                        registry.close_channel(channel);
                    },
                    Frame::IpcOpen(_) => {},
                }
            },
            ipc = outbound.ipc_rx.recv() => {
                let Some(frame) = ipc else { return Ok(SessionExit::Shutdown) };
                if writer_tx.send(frame).await.is_err() {
                    return Ok(SessionExit::Disconnected);
                }
            },
        }
    }
}
