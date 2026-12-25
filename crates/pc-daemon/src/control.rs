use core::time::Duration;
#[cfg(unix)]
use std::fs::Permissions;
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::Arc;

use anyhow::{
    Context,
    Result,
    bail,
};
#[cfg(windows)]
use deck_discord_protocol::fs::write_private_file;
#[cfg(windows)]
use deck_discord_protocol::{
    AuthToken,
    auth,
};
use serde::{
    Deserialize,
    Serialize,
};
use tokio::io::{
    AsyncBufReadExt,
    AsyncRead,
    AsyncReadExt,
    AsyncWrite,
    AsyncWriteExt,
    BufReader,
};
#[cfg(windows)]
use tokio::net::{
    TcpListener,
    TcpStream,
};
#[cfg(unix)]
use tokio::net::{
    UnixListener,
    UnixStream,
};
use tokio::sync::{
    mpsc,
    oneshot,
};
use tokio::task::JoinSet;
use tokio::{
    fs,
    time,
};
use tokio_util::sync::CancellationToken;
use tracing::{
    debug,
    warn,
};

use crate::err_chain;
use crate::state::{
    DaemonState,
    StatusSnapshot,
};

const CONTROL_IO_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_CONTROL_LINE_LEN: u64 = 16 * 1024;

#[cfg(unix)]
const CONTROL_SOCK_NAME: &str = "pc-control.sock";

#[cfg(windows)]
const CONTROL_PORT_FILE: &str = "pc-control.port";

#[cfg(windows)]
#[derive(Debug, Clone, Serialize, Deserialize)]
struct ControlEndpointInfo {
    port: u16,
    secret: AuthToken,
}

#[cfg(windows)]
#[derive(Debug, Clone, Serialize, Deserialize)]
struct AuthenticatedControlCommand {
    secret: AuthToken,
    command: ControlCommand,
}

#[cfg(windows)]
#[derive(Serialize)]
struct AuthenticatedControlCommandRef<'a> {
    secret: &'a str,
    command: &'a ControlCommand,
}

/// Local CLI → running daemon control commands.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "cmd", rename_all = "snake_case")]
pub enum ControlCommand {
    Status,
    Pair { minutes: u64 },
    RefreshDb,
}

/// Reply returned by the running daemon to local CLI commands.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ControlReply {
    Status { snapshot: StatusSnapshot },
    PairingOpened { pin: String, minutes: u64 },
    DbRefreshed { count: usize },
    Error { message: String },
}

/// Events forwarded from the control endpoint to the daemon main loop.
#[derive(Debug)]
pub enum ControlAction {
    RefreshDb {
        reply: oneshot::Sender<Result<usize>>,
    },
    PairingOpened {
        pin: String,
        minutes: u64,
    },
}

/// Runs the local control endpoint so CLI commands (`pair`, `status`, `refresh-db`)
/// can talk directly to a running tray/background daemon.
pub async fn run_control_server(
    runtime_dir: &Path,
    state: Arc<DaemonState>,
    actions_tx: mpsc::Sender<ControlAction>,
    shutdown: CancellationToken,
) -> Result<()> {
    cfg_select! {
        unix => run_unix_control_server(runtime_dir, state, actions_tx, shutdown).await,
        windows => run_windows_control_server(runtime_dir, state, actions_tx, shutdown).await,
        _ => {
            let _ = (runtime_dir, state, actions_tx, shutdown);
            Ok(())
        }
    }
}

/// Sends a single [`ControlCommand`] to a running daemon instance if present.
pub async fn send_command(runtime_dir: &Path, cmd: &ControlCommand) -> Result<ControlReply> {
    cfg_select! {
        unix => {
            let sock_path = runtime_dir.join(CONTROL_SOCK_NAME);
            let stream = UnixStream::connect(&sock_path).await.with_context(|| {
                format!(
                    "no running deck-discord-pc daemon found at {}",
                    sock_path.display()
                )
            })?;
            exchange_json_line(stream, cmd).await
        }
        windows => {
            let port_path = runtime_dir.join(CONTROL_PORT_FILE);
            let raw = fs::read_to_string(&port_path)
                .await
                .context("no running deck-discord-pc daemon found")?;
            let info: ControlEndpointInfo = serde_json::from_str(&raw)
                .with_context(|| format!("invalid {CONTROL_PORT_FILE} file"))?;
            let stream = TcpStream::connect(("127.0.0.1", info.port))
                .await
                .context("failed connecting to running deck-discord-pc control port")?;
            let wrapped = AuthenticatedControlCommandRef {
                secret: info.secret.as_str(),
                command: cmd,
            };
            exchange_json_line(stream, &wrapped).await
        }
        _ => {
            let _ = (runtime_dir, cmd);
            bail!("control socket not supported on this platform")
        }
    }
}

async fn read_bounded_line<R>(reader: R) -> Result<String>
where
    R: AsyncRead + Unpin,
{
    let mut limited = reader.take(MAX_CONTROL_LINE_LEN + 1);
    let mut buf_reader = BufReader::new(&mut limited);
    let mut line = String::new();
    let n = time::timeout(CONTROL_IO_TIMEOUT, buf_reader.read_line(&mut line))
        .await
        .context("control line read timed out")??;
    if n as u64 > MAX_CONTROL_LINE_LEN {
        bail!("control message exceeds {MAX_CONTROL_LINE_LEN} bytes");
    }
    Ok(line)
}

async fn exchange_json_line<S, T>(stream: S, payload_msg: &T) -> Result<ControlReply>
where
    S: AsyncRead + AsyncWrite + Unpin,
    T: Serialize,
{
    let (reader, mut writer) = tokio::io::split(stream);
    let mut payload = serde_json::to_vec(payload_msg)?;
    payload.push(b'\n');
    writer.write_all(&payload).await?;
    writer.flush().await?;

    let line = read_bounded_line(reader).await?;
    let reply: ControlReply =
        serde_json::from_str(line.trim()).context("invalid reply from daemon control socket")?;
    Ok(reply)
}

async fn execute_command(
    cmd: ControlCommand,
    state: &DaemonState,
    actions_tx: &mpsc::Sender<ControlAction>,
) -> ControlReply {
    match cmd {
        ControlCommand::Status => ControlReply::Status {
            snapshot: state.snapshot(),
        },
        ControlCommand::Pair { minutes } => {
            let clamped = minutes.clamp(1, 30);
            let pin = state.open_pairing_window(Duration::from_secs(clamped * 60));
            let _ = actions_tx
                .send(ControlAction::PairingOpened {
                    pin: pin.clone(),
                    minutes: clamped,
                })
                .await;
            ControlReply::PairingOpened {
                pin,
                minutes: clamped,
            }
        }
        ControlCommand::RefreshDb => {
            let (tx, rx) = oneshot::channel();
            if actions_tx
                .send(ControlAction::RefreshDb { reply: tx })
                .await
                .is_err()
            {
                ControlReply::Error {
                    message: "daemon shutting down".to_owned(),
                }
            } else {
                match rx.await {
                    Ok(Ok(count)) => ControlReply::DbRefreshed { count },
                    Ok(Err(err)) => ControlReply::Error {
                        message: format!("{err:#}"),
                    },
                    Err(_) => ControlReply::Error {
                        message: "refresh request canceled".to_owned(),
                    },
                }
            }
        }
    }
}

async fn send_reply<W>(mut writer: W, reply: &ControlReply)
where
    W: AsyncWrite + Unpin,
{
    if let Ok(mut encoded) = serde_json::to_vec(reply) {
        encoded.push(b'\n');
        let _ = writer.write_all(&encoded).await;
        let _ = writer.flush().await;
    }
}

#[cfg(unix)]
async fn handle_client(
    stream: UnixStream,
    state: Arc<DaemonState>,
    actions_tx: mpsc::Sender<ControlAction>,
) {
    let (reader, writer) = tokio::io::split(stream);
    let line = match read_bounded_line(reader).await {
        Ok(line) => line,
        Err(err) => {
            debug!(error = %err_chain(&err), "control client read failed");
            return;
        }
    };
    if line.trim().is_empty() {
        return;
    }
    let reply = match serde_json::from_str::<ControlCommand>(line.trim()) {
        Ok(cmd) => execute_command(cmd, &state, &actions_tx).await,
        Err(err) => ControlReply::Error {
            message: format!("invalid control command: {err}"),
        },
    };
    send_reply(writer, &reply).await;
}

#[cfg(windows)]
async fn handle_windows_client(
    stream: TcpStream,
    expected_secret: Arc<AuthToken>,
    state: Arc<DaemonState>,
    actions_tx: mpsc::Sender<ControlAction>,
) {
    let (reader, writer) = tokio::io::split(stream);
    let line = match read_bounded_line(reader).await {
        Ok(line) => line,
        Err(err) => {
            debug!(error = %err_chain(&err), "control client read failed");
            return;
        }
    };
    if line.trim().is_empty() {
        return;
    }
    let reply = match serde_json::from_str::<AuthenticatedControlCommand>(line.trim()) {
        Ok(wrapped) => {
            if wrapped.secret == *expected_secret {
                execute_command(wrapped.command, &state, &actions_tx).await
            } else {
                ControlReply::Error {
                    message: "unauthorized control request".to_owned(),
                }
            }
        }
        Err(err) => ControlReply::Error {
            message: format!("invalid control command: {err}"),
        },
    };
    send_reply(writer, &reply).await;
}

#[cfg(unix)]
async fn run_unix_control_server(
    runtime_dir: &Path,
    state: Arc<DaemonState>,
    actions_tx: mpsc::Sender<ControlAction>,
    shutdown: CancellationToken,
) -> Result<()> {
    fs::create_dir_all(runtime_dir).await?;
    let sock_path = runtime_dir.join(CONTROL_SOCK_NAME);
    if fs::try_exists(&sock_path).await.unwrap_or(false) {
        let _ = fs::remove_file(&sock_path).await;
    }

    let listener = UnixListener::bind(&sock_path)
        .with_context(|| format!("failed to bind control socket {}", sock_path.display()))?;
    fs::set_permissions(&sock_path, Permissions::from_mode(0o600)).await?;
    debug!(path = %sock_path.display(), "PC local control socket listening");

    let mut clients = JoinSet::new();
    loop {
        tokio::select! {
            () = shutdown.cancelled() => break,
            Some(_) = clients.join_next(), if !clients.is_empty() => {},
            accepted = listener.accept() => {
                match accepted {
                    Ok((stream, _)) => {
                        let st = Arc::clone(&state);
                        let tx = actions_tx.clone();
                        clients.spawn(handle_client(stream, st, tx));
                    },
                    Err(err) => {
                        warn!(error = %err, "control socket accept error");
                    },
                }
            },
        }
    }
    clients.abort_all();
    while clients.join_next().await.is_some() {}
    let _ = fs::remove_file(&sock_path).await;
    Ok(())
}

#[cfg(windows)]
async fn run_windows_control_server(
    runtime_dir: &Path,
    state: Arc<DaemonState>,
    actions_tx: mpsc::Sender<ControlAction>,
    shutdown: CancellationToken,
) -> Result<()> {
    fs::create_dir_all(runtime_dir).await?;
    let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
    let port = listener.local_addr()?.port();
    let secret = auth::generate_token();
    let info = ControlEndpointInfo {
        port,
        secret: secret.clone(),
    };
    let port_path = runtime_dir.join(CONTROL_PORT_FILE);
    let encoded = serde_json::to_vec(&info)?;
    write_private_file(&port_path, &encoded)
        .await
        .with_context(|| format!("failed to write {}", port_path.display()))?;
    let secret_arc = Arc::new(secret);
    debug!(port, "PC local control endpoint listening");

    let mut clients = JoinSet::new();
    loop {
        tokio::select! {
            () = shutdown.cancelled() => break,
            Some(_) = clients.join_next(), if !clients.is_empty() => {},
            accepted = listener.accept() => {
                match accepted {
                    Ok((stream, _)) => {
                        let sec = Arc::clone(&secret_arc);
                        let st = Arc::clone(&state);
                        let tx = actions_tx.clone();
                        clients.spawn(handle_windows_client(stream, sec, st, tx));
                    },
                    Err(err) => {
                        warn!(error = %err, "control TCP accept error");
                    },
                }
            },
        }
    }
    clients.abort_all();
    while clients.join_next().await.is_some() {}
    let _ = fs::remove_file(&port_path).await;
    Ok(())
}
