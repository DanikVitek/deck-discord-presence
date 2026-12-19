use std::net::{
    Ipv4Addr,
    SocketAddr,
};
use std::sync::Arc;
use std::time::Duration;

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
use tokio::net::{
    TcpStream,
    UdpSocket,
};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::{
    info,
    warn,
};

use crate::config::DeckConfig;
use crate::ipc_listener::IpcRegistry;
use crate::state::{
    ConnectionState,
    DeckState,
};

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
            && seen_ids.insert(pc_id.clone())
        {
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

    let hello_frame = read_frame(&mut reader)
        .await?
        .context("PC closed connection before handshake")?;
    let Frame::Control(raw_hello) = hello_frame else {
        bail!("unexpected non-control handshake frame from PC");
    };
    let ServerMessage::Hello {
        pc_hostname, pc_os, ..
    } = serde_json::from_slice(&raw_hello)?
    else {
        bail!("expected Hello message from PC");
    };

    let req = ClientMessage::PairRequest {
        pin: pin.to_owned(),
        device_name: device_name.to_owned(),
    };
    write_frame(&mut writer, &Frame::client_message(&req)?).await?;

    let result_frame = read_frame(&mut reader)
        .await?
        .context("PC closed connection before PairResult")?;
    let Frame::Control(raw_res) = result_frame else {
        bail!("unexpected non-control frame for PairResult");
    };
    match serde_json::from_slice::<ServerMessage>(&raw_res)? {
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

/// Runs a persistent, auto-reconnecting authenticated relay session to the paired PC.
pub async fn run_connection_loop(
    config: DeckConfig,
    state: Arc<DeckState>,
    registry: Arc<IpcRegistry>,
    mut outgoing_rx: mpsc::Receiver<Frame>,
    shutdown: CancellationToken,
) {
    let (Some(host), Some(token)) = (config.pc_host.clone(), config.auth_token.clone()) else {
        state.update(|s| {
            s.connection_state = ConnectionState::NotPaired;
            s.last_error = None;
        });
        return;
    };

    let mut backoff_secs = 1_u64;

    loop {
        if shutdown.is_cancelled() {
            break;
        }
        state.update(|s| {
            s.connection_state = ConnectionState::Connecting;
        });

        match run_single_session(
            &host,
            config.pc_port,
            &token,
            &config.device_name,
            &state,
            &registry,
            &mut outgoing_rx,
            &shutdown,
        )
        .await
        {
            Ok(()) => {
                backoff_secs = 1;
            }
            Err(err) => {
                warn!(error = %err, host = %host, port = config.pc_port, "LAN relay session error");
                state.update(|s| {
                    s.connection_state = ConnectionState::Disconnected;
                    s.last_error = Some(err.to_string());
                    s.pc_stub_running = false;
                    s.pc_ipc_active_channels = 0;
                });
            }
        }

        registry.close_all();

        // Drain stale queued IPC data frames from the dead connection.
        while outgoing_rx.try_recv().is_ok() {}

        if shutdown.is_cancelled() {
            break;
        }

        tokio::select! {
            () = shutdown.cancelled() => break,
            () = tokio::time::sleep(Duration::from_secs(backoff_secs)) => {},
        }
        backoff_secs = (backoff_secs * 2).min(15);
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "internal session helper passing borrowed config fields and shared handles"
)]
async fn run_single_session(
    host: &str,
    port: u16,
    token: &str,
    device_name: &str,
    state: &Arc<DeckState>,
    registry: &Arc<IpcRegistry>,
    outgoing_rx: &mut mpsc::Receiver<Frame>,
    shutdown: &CancellationToken,
) -> Result<()> {
    let addr = format!("{host}:{port}");
    let stream = tokio::time::timeout(Duration::from_secs(8), TcpStream::connect(&addr))
        .await
        .with_context(|| format!("timed out connecting to {addr}"))?
        .with_context(|| format!("failed connecting to {addr}"))?;
    let _ = stream.set_nodelay(true);
    let (mut reader, mut writer) = stream.into_split();

    let hello_frame = read_frame(&mut reader)
        .await?
        .context("PC closed connection before Hello")?;
    let Frame::Control(raw_hello) = hello_frame else {
        bail!("expected control frame for Hello");
    };
    let ServerMessage::Hello {
        nonce_hex,
        pc_hostname,
        pc_os,
        ..
    } = serde_json::from_slice(&raw_hello)?
    else {
        bail!("expected Hello message");
    };

    let response_hmac_hex = auth::compute_auth_hmac_hex(token, &nonce_hex)?;
    let auth_msg = ClientMessage::AuthResponse {
        device_name: device_name.to_owned(),
        response_hmac_hex,
    };
    write_frame(&mut writer, &Frame::client_message(&auth_msg)?).await?;

    let auth_reply = read_frame(&mut reader)
        .await?
        .context("PC closed connection before AuthResult")?;
    let Frame::Control(raw_reply) = auth_reply else {
        bail!("expected control frame for AuthResult");
    };
    match serde_json::from_slice::<ServerMessage>(&raw_reply)? {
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

    // Immediately sync the active game if one is already running on connect.
    if let Some(game) = state.snapshot().active_game {
        let start = ClientMessage::GameStarted(game);
        write_frame(&mut writer, &Frame::client_message(&start)?).await?;
    }

    let mut ping_interval = tokio::time::interval(Duration::from_secs(10));
    ping_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        tokio::select! {
            () = shutdown.cancelled() => {
                let _ = write_frame(&mut writer, &Frame::client_message(&ClientMessage::GameStopped)?).await;
                return Ok(());
            },
            _ = ping_interval.tick() => {
                write_frame(&mut writer, &Frame::client_message(&ClientMessage::Ping)?).await?;
            },
            out = outgoing_rx.recv() => {
                match out {
                    Some(frame) => {
                        write_frame(&mut writer, &frame).await?;
                    },
                    None => return Ok(()),
                }
            },
            incoming = read_frame(&mut reader) => {
                let Some(frame) = incoming? else {
                    return Ok(());
                };
                match frame {
                    Frame::Control(raw) => {
                        if let Ok(msg) = serde_json::from_slice::<ServerMessage>(&raw)
                            && matches!(msg, ServerMessage::PcStatus { .. })
                        {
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
