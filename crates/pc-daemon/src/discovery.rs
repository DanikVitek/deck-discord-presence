use std::net::{
    Ipv4Addr,
    SocketAddr,
};
use std::sync::Arc;

use anyhow::{
    Context,
    Result,
};
use deck_discord_protocol::discovery::{
    DISCOVERY_MAGIC,
    DiscoverPacket,
};
use tokio::net::UdpSocket;
use tokio_util::sync::CancellationToken;
use tracing::{
    debug,
    info,
    warn,
};

use crate::state::DaemonState;

/// Runs the UDP LAN discovery responder on `discovery_port`.
pub async fn run_discovery_responder(
    discovery_port: u16,
    state: Arc<DaemonState>,
    shutdown: CancellationToken,
) -> Result<()> {
    let bind_addr = SocketAddr::from((Ipv4Addr::UNSPECIFIED, discovery_port));
    let socket = UdpSocket::bind(bind_addr)
        .await
        .with_context(|| format!("failed to bind UDP discovery socket on {bind_addr}"))?;
    info!(addr = %bind_addr, "UDP LAN discovery responder listening");

    let mut buf = [0_u8; 2048];
    loop {
        tokio::select! {
            () = shutdown.cancelled() => {
                debug!("UDP discovery responder shutting down");
                return Ok(());
            },
            recv = socket.recv_from(&mut buf) => {
                let (len, peer) = match recv {
                    Ok(item) => item,
                    Err(err) => {
                        warn!(error = %err, "UDP discovery receive error");
                        continue;
                    },
                };
                match DiscoverPacket::decode(&buf[..len]) {
                    Ok(DiscoverPacket::Probe { .. }) => {
                        let (pc_id, hostname, os, tcp_port, pairing_open) =
                            state.identity_and_pairing();
                        let reply = DiscoverPacket::Announce {
                            magic: DISCOVERY_MAGIC.to_owned(),
                            pc_id,
                            hostname,
                            os,
                            tcp_port,
                            protocol_version: deck_discord_protocol::PROTOCOL_VERSION,
                            pairing_open,
                        };
                        if let Ok(encoded) = reply.encode()
                            && let Err(err) = socket.send_to(&encoded, peer).await
                        {
                            debug!(error = %err, %peer, "failed to send UDP discovery reply");
                        }
                    },
                    Ok(DiscoverPacket::Announce { .. }) | Err(_) => {},
                }
            },
        }
    }
}
