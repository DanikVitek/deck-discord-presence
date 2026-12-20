use core::net::{
    Ipv4Addr,
    SocketAddr,
};
use core::sync::atomic::{
    AtomicU32,
    Ordering,
};
use std::os::unix::fs::{
    FileTypeExt,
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
};
use deck_discord_protocol::{
    ChannelId,
    Frame,
};
use hashbrown::HashMap;
use parking_lot::Mutex;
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
use tokio_util::sync::CancellationToken;
use tracing::{
    debug,
    info,
    warn,
};

use crate::state::DeckState;

const IPC_BUF_SIZE: usize = 16 * 1024;

/// Multiplexer registry mapping active local `discord-ipc-0` client channels to their writers.
#[derive(Debug, Default)]
pub struct IpcRegistry {
    next_id: AtomicU32,
    senders: Mutex<HashMap<ChannelId, mpsc::Sender<Vec<u8>>>>,
}

impl IpcRegistry {
    /// Creates an empty IPC channel registry.
    #[must_use]
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            next_id: AtomicU32::new(1),
            senders: Mutex::new(HashMap::new()),
        })
    }

    /// Allocates a new channel ID and registers its outbound writer queue.
    #[must_use]
    pub fn register(&self, tx: mpsc::Sender<Vec<u8>>) -> ChannelId {
        let id = ChannelId(self.next_id.fetch_add(1, Ordering::Relaxed));
        self.senders.lock().insert(id, tx);
        id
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

    /// Delivers bytes received from the PC daemon to the corresponding local IPC client.
    pub async fn deliver(&self, id: ChannelId, payload: Vec<u8>) {
        let tx = self.senders.lock().get(&id).cloned();
        if let Some(sender) = tx
            && sender.send(payload).await.is_err()
        {
            self.senders.lock().remove(&id);
        }
    }

    /// Closes a specific local client channel (e.g., when the PC side drops it).
    pub fn close_channel(&self, id: ChannelId) {
        self.senders.lock().remove(&id);
    }

    /// Closes all active local client channels (e.g., on LAN disconnect).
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
    if let Some(xdg) = std::env::var_os("XDG_RUNTIME_DIR")
        && !xdg.is_empty()
    {
        return PathBuf::from(xdg).join("discord-ipc-0");
    }
    // SAFETY: `getuid` has no preconditions and cannot fail or cause UB.
    #[expect(
        unsafe_code,
        reason = "calling libc::getuid to resolve /run/user/<uid> fallback path"
    )]
    let uid = unsafe { libc::getuid() };
    PathBuf::from(format!("/run/user/{uid}/discord-ipc-0"))
}

/// Binds both the native Unix socket (`discord-ipc-0`) and the loopback TCP endpoint
/// used by `deck-discord-pipe-bridge.exe` inside Proton containers.
pub async fn run_ipc_listeners(
    unix_socket_path: Arc<Path>,
    bridge_port: u16,
    registry: Arc<IpcRegistry>,
    to_lan_tx: mpsc::Sender<Frame>,
    state: Arc<DeckState>,
    shutdown: CancellationToken,
) -> Result<()> {
    if let Some(parent) = unix_socket_path.parent() {
        tokio::fs::create_dir_all(parent)
            .await
            .with_context(|| format!("failed creating runtime directory {}", parent.display()))?;
    }

    // Only remove an existing path if it is actually a stale socket.
    if let Ok(meta) = tokio::fs::symlink_metadata(&unix_socket_path).await {
        if meta.file_type().is_socket() {
            let _ = tokio::fs::remove_file(&unix_socket_path).await;
        } else {
            anyhow::bail!(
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
    let _ =
        tokio::fs::set_permissions(&unix_socket_path, std::fs::Permissions::from_mode(0o600)).await;

    let bridge_addr = SocketAddr::from((Ipv4Addr::LOCALHOST, bridge_port));
    let tcp_listener = TcpListener::bind(bridge_addr).await.with_context(|| {
        format!("failed to bind Proton IPC bridge TCP listener on {bridge_addr}")
    })?;

    info!(
        unix_socket = %unix_socket_path.display(),
        bridge_tcp = %bridge_addr,
        "local Discord IPC listeners active"
    );
    state.update(|s| {
        s.ipc_socket_path = Some(unix_socket_path.display().to_string());
    });

    loop {
        tokio::select! {
            () = shutdown.cancelled() => break,
            accepted = unix_listener.accept() => {
                match accepted {
                    Ok((stream, _)) => {
                        let reg = Arc::clone(&registry);
                        let tx = to_lan_tx.clone();
                        let st = Arc::clone(&state);
                        let tok = shutdown.child_token();
                        tokio::spawn(handle_local_ipc_client(stream, reg, tx, st, tok));
                    },
                    Err(err) => warn!(error = %err, "Unix IPC socket accept error"),
                }
            },
            accepted = tcp_listener.accept() => {
                match accepted {
                    Ok((stream, _)) => {
                        let _ = stream.set_nodelay(true);
                        let reg = Arc::clone(&registry);
                        let tx = to_lan_tx.clone();
                        let st = Arc::clone(&state);
                        let tok = shutdown.child_token();
                        tokio::spawn(handle_local_ipc_client(stream, reg, tx, st, tok));
                    },
                    Err(err) => warn!(error = %err, "loopback IPC bridge accept error"),
                }
            },
        }
    }

    registry.close_all();
    let _ = tokio::fs::remove_file(&unix_socket_path).await;
    state.update(|s| {
        s.ipc_socket_path = None;
        s.local_ipc_clients = 0;
    });
    Ok(())
}

async fn handle_local_ipc_client<S>(
    stream: S,
    registry: Arc<IpcRegistry>,
    to_lan_tx: mpsc::Sender<Frame>,
    state: Arc<DeckState>,
    shutdown: CancellationToken,
) where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (mut reader, mut writer) = tokio::io::split(stream);
    let (from_lan_tx, mut from_lan_rx) = mpsc::channel::<Vec<u8>>(64);
    let channel_id = registry.register(from_lan_tx);

    state.update(|s| s.local_ipc_clients = registry.active_count());
    debug!(%channel_id, "local Discord IPC client connected");

    if to_lan_tx.send(Frame::IpcOpen(channel_id)).await.is_err() {
        registry.remove(channel_id);
        state.update(|s| s.local_ipc_clients = registry.active_count());
        return;
    }

    let mut buf = vec![0_u8; IPC_BUF_SIZE];
    loop {
        tokio::select! {
            () = shutdown.cancelled() => break,
            incoming = from_lan_rx.recv() => {
                match incoming {
                    Some(bytes) => {
                        if writer.write_all(&bytes).await.is_err() {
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
                        if to_lan_tx.send(frame).await.is_err() {
                            break;
                        }
                    },
                }
            },
        }
    }

    registry.remove(channel_id);
    let _ = to_lan_tx.send(Frame::IpcClose(channel_id)).await;
    state.update(|s| s.local_ipc_clients = registry.active_count());
    debug!(%channel_id, "local Discord IPC client disconnected");
}
