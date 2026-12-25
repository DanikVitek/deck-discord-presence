use core::net::{
    Ipv4Addr,
    SocketAddr,
};
use core::sync::atomic::{
    AtomicBool,
    AtomicU32,
    Ordering,
};
use std::env;
use std::fs::{
    self as std_fs,
    Permissions,
};
use std::os::unix::fs::{
    FileTypeExt,
    MetadataExt,
    PermissionsExt,
};
use std::path::{
    Path,
    PathBuf,
};
use std::sync::Arc;

use anyhow::{
    Context,
    Result,
    bail,
};
use deck_discord_protocol::{
    ChannelId,
    Frame,
};
use hashbrown::HashMap;
use parking_lot::Mutex;
use tokio::fs;
use tokio::io::{
    AsyncRead,
    AsyncReadExt,
    AsyncWrite,
    AsyncWriteExt,
};
use tokio::net::{
    TcpListener,
    UnixListener,
};
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use tracing::{
    debug,
    info,
    warn,
};

use crate::state::{
    DeckState,
    set_if_changed,
};

const IPC_BUF_SIZE: usize = 16 * 1024;
/// Maximum concurrent local `discord-ipc-0` client channels allowed on the Deck.
pub const MAX_IPC_CHANNELS: usize = 64;

/// Multiplexer registry mapping active local `discord-ipc-0` client channels to their writers.
#[derive(Debug, Default)]
pub struct IpcRegistry {
    next_id: AtomicU32,
    connected: AtomicBool,
    senders: Mutex<HashMap<ChannelId, mpsc::Sender<Vec<u8>>>>,
}

impl IpcRegistry {
    /// Creates an empty, initially disconnected IPC channel registry.
    #[must_use]
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            next_id: AtomicU32::new(1),
            connected: AtomicBool::new(false),
            senders: Mutex::new(HashMap::new()),
        })
    }

    /// Updates LAN connectivity state; marking disconnected closes all local client channels.
    pub fn set_connected(&self, connected: bool) {
        self.connected.store(connected, Ordering::Release);
        if !connected {
            self.senders.lock().clear();
        }
    }

    /// Allocates a new channel ID and registers its outbound writer queue if connected and under
    /// [`MAX_IPC_CHANNELS`].
    #[must_use]
    pub fn try_register(&self, tx: mpsc::Sender<Vec<u8>>) -> Option<ChannelId> {
        let mut senders = self.senders.lock();
        if !self.connected.load(Ordering::Acquire) || senders.len() >= MAX_IPC_CHANNELS {
            return None;
        }
        let id = ChannelId(self.next_id.fetch_add(1, Ordering::Relaxed));
        senders.insert(id, tx);
        drop(senders);
        Some(id)
    }

    /// Removes a channel ID and returns whether it was registered.
    pub fn remove(&self, id: ChannelId) -> bool {
        self.senders.lock().remove(&id).is_some()
    }

    /// Returns the number of currently connected local IPC clients.
    #[must_use]
    pub fn active_count(&self) -> u32 {
        u32::try_from(self.senders.lock().len()).unwrap_or(u32::MAX)
    }

    /// Attempts to deliver bytes received from the PC daemon without blocking the LAN loop.
    ///
    /// Returns `false` if the channel is missing, closed, or stalled (full queue), in which case
    /// the entry is removed so the caller should emit [`Frame::IpcClose`].
    pub fn try_deliver(&self, id: ChannelId, payload: Vec<u8>) -> bool {
        let mut senders = self.senders.lock();
        let Some(sender) = senders.get(&id) else {
            return false;
        };
        match sender.try_send(payload) {
            Ok(()) => true,
            Err(mpsc::error::TrySendError::Full(_)) => {
                warn!(%id, "closing stalled local Discord IPC channel (backpressure)");
                senders.remove(&id);
                false
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                senders.remove(&id);
                false
            }
        }
    }

    /// Closes a specific local client channel (e.g., when the PC side drops it).
    pub fn close_channel(&self, id: ChannelId) {
        self.senders.lock().remove(&id);
    }

    /// Closes all active local client channels (e.g., on shutdown).
    pub fn close_all(&self) {
        self.senders.lock().clear();
    }
}

/// Resolves the Steam Deck Unix socket path (`/run/user/<uid>/discord-ipc-0`).
#[must_use]
pub fn default_unix_socket_path(runtime_dir_override: Option<&Path>) -> PathBuf {
    if let Some(dir) = runtime_dir_override {
        return dir.join("discord-ipc-0");
    }
    if let Some(xdg) = env::var_os("XDG_RUNTIME_DIR")
        && !xdg.is_empty()
    {
        return PathBuf::from(xdg).join("discord-ipc-0");
    }
    let uid = std_fs::metadata("/proc/self").map_or(1000, |meta| meta.uid());
    PathBuf::from(format!("/run/user/{uid}/discord-ipc-0"))
}

/// Binds both the native Unix socket (`discord-ipc-0`) and the loopback TCP endpoint
/// used by `deck-discord-pipe-bridge.exe` inside Proton containers.
pub async fn run_ipc_listeners(
    unix_socket_path: Arc<Path>,
    bridge_port: u16,
    registry: Arc<IpcRegistry>,
    ipc_to_lan_tx: mpsc::Sender<Frame>,
    state: Arc<DeckState>,
    shutdown: CancellationToken,
) -> Result<()> {
    if let Some(parent) = unix_socket_path.parent() {
        fs::create_dir_all(parent)
            .await
            .with_context(|| format!("failed creating runtime directory {}", parent.display()))?;
    }

    // Only remove an existing path if it is actually a stale socket.
    if let Ok(meta) = fs::symlink_metadata(&unix_socket_path).await {
        if meta.file_type().is_socket() {
            let _ = fs::remove_file(&unix_socket_path).await;
        } else {
            bail!(
                "refusing to overwrite non-socket file at {}",
                unix_socket_path.display()
            );
        }
    }

    let unix_listener = UnixListener::bind(&unix_socket_path).with_context(|| {
        format!(
            "failed to bind local Discord IPC socket at {}",
            unix_socket_path.display()
        )
    })?;
    let _ = fs::set_permissions(&unix_socket_path, Permissions::from_mode(0o600)).await;

    let bridge_addr = SocketAddr::from((Ipv4Addr::LOCALHOST, bridge_port));
    let tcp_listener = TcpListener::bind(bridge_addr).await.with_context(|| {
        format!("failed to bind Proton IPC bridge TCP listener on {bridge_addr}")
    })?;

    info!(
        unix_socket = %unix_socket_path.display(),
        bridge_tcp = %bridge_addr,
        "local Discord IPC listeners active"
    );
    let sock_str = unix_socket_path.display().to_string();
    state.update(|s| set_if_changed(&mut s.ipc_socket_path, Some(sock_str)));

    let mut clients = JoinSet::new();
    loop {
        tokio::select! {
            () = shutdown.cancelled() => break,
            Some(_) = clients.join_next(), if !clients.is_empty() => {},
            accepted = unix_listener.accept() => {
                match accepted {
                    Ok((stream, _)) => {
                        let reg = Arc::clone(&registry);
                        let tx = ipc_to_lan_tx.clone();
                        let st = Arc::clone(&state);
                        let tok = shutdown.child_token();
                        clients.spawn(handle_local_ipc_client(stream, reg, tx, st, tok));
                    },
                    Err(err) => warn!(error = %err, "Unix IPC socket accept error"),
                }
            },
            accepted = tcp_listener.accept() => {
                match accepted {
                    Ok((stream, _)) => {
                        let _ = stream.set_nodelay(true);
                        let reg = Arc::clone(&registry);
                        let tx = ipc_to_lan_tx.clone();
                        let st = Arc::clone(&state);
                        let tok = shutdown.child_token();
                        clients.spawn(handle_local_ipc_client(stream, reg, tx, st, tok));
                    },
                    Err(err) => warn!(error = %err, "loopback IPC bridge accept error"),
                }
            },
        }
    }

    registry.close_all();
    clients.abort_all();
    while clients.join_next().await.is_some() {}
    let _ = fs::remove_file(&unix_socket_path).await;
    state.update(|s| {
        let sock_changed = s.ipc_socket_path.take().is_some();
        let count_changed = set_if_changed(&mut s.local_ipc_clients, 0);
        sock_changed || count_changed
    });
    Ok(())
}

async fn handle_local_ipc_client<S>(
    stream: S,
    registry: Arc<IpcRegistry>,
    ipc_to_lan_tx: mpsc::Sender<Frame>,
    state: Arc<DeckState>,
    shutdown: CancellationToken,
) where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (mut reader, mut writer) = tokio::io::split(stream);
    let (from_lan_tx, mut from_lan_rx) = mpsc::channel::<Vec<u8>>(64);
    let Some(channel_id) = registry.try_register(from_lan_tx) else {
        debug!("rejecting local Discord IPC client (disconnected or channel limit reached)");
        return;
    };

    state.update(|s| set_if_changed(&mut s.local_ipc_clients, registry.active_count()));
    debug!(%channel_id, "local Discord IPC client connected");

    if ipc_to_lan_tx
        .send(Frame::IpcOpen(channel_id))
        .await
        .is_err()
    {
        let _ = registry.remove(channel_id);
        state.update(|s| set_if_changed(&mut s.local_ipc_clients, registry.active_count()));
        return;
    }

    let mut buf = vec![0_u8; IPC_BUF_SIZE];
    loop {
        tokio::select! {
            () = shutdown.cancelled() => break,
            incoming = from_lan_rx.recv() => {
                match incoming {
                    Some(bytes) => {
                        let write_ok = tokio::select! {
                            () = shutdown.cancelled() => false,
                            res = writer.write_all(&bytes) => res.is_ok(),
                        };
                        if !write_ok {
                            break;
                        }
                        let _ = writer.flush().await;
                    },
                    None => break,
                }
            },
            read_res = reader.read(&mut buf) => {
                match read_res {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        let frame = Frame::IpcData {
                            channel: channel_id,
                            payload: buf[..n].to_vec(),
                        };
                        if ipc_to_lan_tx.send(frame).await.is_err() {
                            break;
                        }
                    },
                }
            },
        }
    }

    if registry.remove(channel_id) {
        let _ = ipc_to_lan_tx.try_send(Frame::IpcClose(channel_id));
    }
    state.update(|s| set_if_changed(&mut s.local_ipc_clients, registry.active_count()));
    debug!(%channel_id, "local Discord IPC client disconnected");
}
