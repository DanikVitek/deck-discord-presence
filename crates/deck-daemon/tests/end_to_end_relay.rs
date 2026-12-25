use core::time::Duration;
use std::path::{
    Path,
    PathBuf,
};
use std::sync::Arc;

use anyhow::{
    Context,
    ensure,
};
use deck_discord_deck::DeckStateSnapshot;
use deck_discord_deck::config::{
    DeckConfig,
    LanDesiredState,
};
use deck_discord_deck::ipc_listener::{
    IpcRegistry,
    run_ipc_listeners,
};
use deck_discord_deck::lan_client::{
    LanOutbound,
    pair_with_pc,
    run_connection_loop,
};
use deck_discord_deck::state::{
    ConnectionState,
    DeckState,
};
use deck_discord_pc::config::StubMode;
use deck_discord_pc::detectable::DetectableDb;
use deck_discord_pc::server::{
    ServerContext,
    run_tcp_listener,
};
use deck_discord_pc::state::DaemonState;
use deck_discord_pc::stub_manager::StubManager;
use deck_discord_protocol::{
    AuthToken,
    ClientMessage,
    Frame,
    FrameReader,
    GameInfo,
    PcPresenceState,
    ServerMessage,
    SteamAppId,
    auth,
    write_frame,
};
use hashbrown::HashMap;
use parking_lot::{
    Mutex,
    RwLock,
};
use tokio::io::{
    AsyncReadExt,
    AsyncWriteExt,
};
use tokio::net::tcp::{
    OwnedReadHalf,
    OwnedWriteHalf,
};
use tokio::net::{
    TcpListener,
    TcpStream,
    UnixListener,
    UnixStream,
};
use tokio::sync::{
    mpsc,
    watch,
};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

const TEST_TOKEN: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

const QUEST_DB_JSON: &str = r#"[
    {
        "id": "55555",
        "name": "Test Quest Game",
        "aliases": [],
        "executables": [
            { "name": "questgame/quest.exe", "os": "win32", "is_launcher": false }
        ],
        "third_party_skus": [
            { "distributor": "steam", "id": "424242" }
        ]
    }
]"#;

const RPC_FALLBACK_DB_JSON: &str = r#"[
    {
        "id": "1428172026623037490",
        "name": "Esoteric Ebb",
        "aliases": [],
        "executables": [],
        "third_party_skus": [
            { "distributor": "steam", "id": "2057760" }
        ]
    }
]"#;

const TRANSITION_DB_JSON: &str = r#"[
    {
        "id": "88888",
        "name": "Test Transition Game",
        "aliases": [],
        "executables": [
            { "name": "trans/game.exe", "os": "win32", "is_launcher": false }
        ],
        "third_party_skus": [
            { "distributor": "steam", "id": "77777" }
        ]
    }
]"#;

struct TestPc {
    port: u16,
    pin: String,
    state: Arc<DaemonState>,
    task: JoinHandle<anyhow::Result<()>>,
}

struct ConnectedDeck {
    state: Arc<DeckState>,
    rx: watch::Receiver<DeckStateSnapshot>,
    control_tx: mpsc::Sender<ClientMessage>,
    _lan_tx: watch::Sender<LanDesiredState>,
    _ipc_tx: Option<mpsc::Sender<Frame>>,
    deck_sock: Option<PathBuf>,
    lan_task: JoinHandle<()>,
    ipc_task: Option<JoinHandle<anyhow::Result<()>>>,
}

impl ConnectedDeck {
    async fn join(self) {
        let _ = self.lan_task.await;
        if let Some(ipc_task) = self.ipc_task {
            let _ = ipc_task.await;
        }
    }
}

fn quest_game() -> GameInfo {
    GameInfo {
        app_id: Some(SteamAppId(424_242)),
        name: "Test Quest Game".to_owned(),
        install_dir: Some("TestQuest".to_owned()),
        exe_path: "Z:\\steamapps\\common\\TestQuest\\quest.exe".to_owned(),
        exe_name: "quest.exe".to_owned(),
        is_proton: true,
        is_non_steam: false,
        launch_args: vec![],
    }
}

fn rpc_fallback_game() -> GameInfo {
    GameInfo {
        app_id: Some(SteamAppId(2_057_760)),
        name: "Esoteric Ebb".to_owned(),
        install_dir: Some("Esoteric Ebb".to_owned()),
        exe_path: "Z:\\steamapps\\common\\Esoteric Ebb\\Esoteric Ebb.exe".to_owned(),
        exe_name: "Esoteric Ebb.exe".to_owned(),
        is_proton: true,
        is_non_steam: false,
        launch_args: vec![],
    }
}

fn transition_game() -> GameInfo {
    GameInfo {
        app_id: Some(SteamAppId(77_777)),
        name: "Test Transition Game".to_owned(),
        install_dir: None,
        exe_path: "Z:\\steamapps\\common\\Trans\\game.exe".to_owned(),
        exe_name: "game.exe".to_owned(),
        is_proton: true,
        is_non_steam: false,
        launch_args: vec![],
    }
}

fn write_fake_stub(tmp: &Path) -> anyhow::Result<PathBuf> {
    let fake_stub = tmp.join("fake-stub");
    std::fs::write(&fake_stub, "#!/bin/sh\nsleep 5\n").context("write fake stub")?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&fake_stub, std::fs::Permissions::from_mode(0o755))
            .context("chmod fake stub")?;
    }
    Ok(fake_stub)
}

async fn wait_for_watch<T>(
    rx: &mut watch::Receiver<T>,
    predicate: impl Fn(&T) -> bool,
    label: &str,
) -> anyhow::Result<()> {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if predicate(&rx.borrow()) {
                return Ok(());
            }
            rx.changed()
                .await
                .map_err(|err| anyhow::anyhow!("watch closed waiting for {label}: {err}"))?;
        }
    })
    .await
    .map_err(|_| anyhow::anyhow!("timed out waiting for {label}"))?
}

async fn wait_for_deck_state(
    rx: &mut watch::Receiver<DeckStateSnapshot>,
    target: ConnectionState,
) -> anyhow::Result<()> {
    wait_for_watch(rx, |s| s.connection_state == target, "deck state").await
}

async fn spawn_test_pc(
    tmp: &Path,
    db_json: &str,
    fake_stub: Option<PathBuf>,
    discord_ipc_override: Option<PathBuf>,
    heartbeat_timeout: Duration,
    shutdown: &CancellationToken,
) -> anyhow::Result<TestPc> {
    let db = DetectableDb::from_json_bytes(db_json.as_bytes()).context("parse db")?;
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .context("bind pc tcp")?;
    let port = listener.local_addr().context("pc local addr")?.port();
    let state = DaemonState::new(
        "pc-test".to_owned(),
        "test-pc".to_owned(),
        port,
        AuthToken::from(TEST_TOKEN),
        db.len(),
        false,
    );
    let pin = state.open_pairing_window(Duration::from_secs(60));
    let stub_manager = StubManager::new(tmp.join("stubs"), StubMode::Isolated, fake_stub);
    let ctx = Arc::new(ServerContext {
        state: Arc::clone(&state),
        db: Arc::new(RwLock::new(db)),
        custom_mappings: HashMap::new(),
        discord_ipc_override,
        heartbeat_timeout,
        cache_dir: tmp.to_path_buf(),
    });
    let task = tokio::spawn(run_tcp_listener(
        listener,
        ctx,
        stub_manager,
        shutdown.child_token(),
    ));
    Ok(TestPc {
        port,
        pin,
        state,
        task,
    })
}

async fn spawn_connected_deck(
    tmp: &Path,
    pc_port: u16,
    auth_token: AuthToken,
    enable_ipc: bool,
    ipc_channel_cap: usize,
    shutdown: &CancellationToken,
) -> anyhow::Result<ConnectedDeck> {
    let deck_cfg = DeckConfig {
        enabled: true,
        stub_relay_enabled: true,
        ipc_tunnel_enabled: enable_ipc,
        proton_auto_bridge: false,
        pc_host: Some("127.0.0.1".to_owned()),
        pc_port,
        auth_token: Some(auth_token),
        device_name: "Steam Deck Test".to_owned(),
        ipc_bridge_port: 0,
        ..DeckConfig::default()
    };
    let state = DeckState::new(&deck_cfg, String::new(), false);
    let registry = IpcRegistry::new();
    let (control_tx, control_rx) = mpsc::channel::<ClientMessage>(32);
    let (ipc_tx, ipc_rx) = mpsc::channel::<Frame>(ipc_channel_cap);
    let (lan_tx, lan_rx) = watch::channel(deck_cfg.lan_desired_state());
    let lan_task = tokio::spawn(run_connection_loop(
        lan_rx,
        Arc::clone(&state),
        Arc::clone(&registry),
        LanOutbound { control_rx, ipc_rx },
        shutdown.child_token(),
    ));

    let (deck_sock, ipc_task, idle_ipc_tx) = if enable_ipc {
        let sock = tmp.join("deck-discord-ipc-0");
        let task = tokio::spawn(run_ipc_listeners(
            Arc::<Path>::from(sock.as_path()),
            0,
            Arc::clone(&registry),
            ipc_tx,
            Arc::clone(&state),
            shutdown.child_token(),
        ));
        (Some(sock), Some(task), None)
    } else {
        (None, None, Some(ipc_tx))
    };

    let mut rx = state.subscribe();
    wait_for_deck_state(&mut rx, ConnectionState::Connected).await?;
    if let Some(sock) = &deck_sock {
        tokio::time::timeout(Duration::from_secs(5), async {
            while !sock.exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .context("deck socket ready")?;
    }

    Ok(ConnectedDeck {
        state,
        rx,
        control_tx,
        _lan_tx: lan_tx,
        _ipc_tx: idle_ipc_tx,
        deck_sock,
        lan_task,
        ipc_task,
    })
}

async fn write_mock_discord_packet<W>(
    writer: &mut W,
    opcode: u32,
    payload: &[u8],
) -> anyhow::Result<()>
where
    W: AsyncWriteExt + Unpin,
{
    let len = u32::try_from(payload.len()).context("payload fits in u32")?;
    let mut header = [0_u8; 8];
    header[..4].copy_from_slice(&opcode.to_le_bytes());
    header[4..].copy_from_slice(&len.to_le_bytes());
    writer.write_all(&header).await.context("write header")?;
    writer.write_all(payload).await.context("write payload")?;
    writer.flush().await.context("flush packet")?;
    Ok(())
}

async fn read_mock_discord_packet<R>(reader: &mut R) -> anyhow::Result<(u32, serde_json::Value)>
where
    R: AsyncReadExt + Unpin,
{
    let mut header = [0_u8; 8];
    reader
        .read_exact(&mut header)
        .await
        .context("read header")?;
    let opcode = u32::from_le_bytes([header[0], header[1], header[2], header[3]]);
    let len = usize::try_from(u32::from_le_bytes([
        header[4], header[5], header[6], header[7],
    ]))
    .context("len fits in usize")?;
    let mut payload = vec![0_u8; len];
    reader
        .read_exact(&mut payload)
        .await
        .context("read payload")?;
    let json = serde_json::from_slice(&payload).context("parse json")?;
    Ok((opcode, json))
}

async fn accept_rpc_set_activity<R, W>(
    reader: &mut R,
    writer: &mut W,
    expected_client_id: Option<&str>,
) -> anyhow::Result<u64>
where
    R: AsyncReadExt + Unpin,
    W: AsyncWriteExt + Unpin,
{
    let (op, handshake) = read_mock_discord_packet(reader).await?;
    ensure!(op == 0, "expected handshake opcode 0, got {op}");
    if let Some(client_id) = expected_client_id {
        ensure!(
            handshake["client_id"] == client_id,
            "expected client_id {client_id}, got {}",
            handshake["client_id"]
        );
    }
    let ready = serde_json::to_vec(&serde_json::json!({ "cmd": "DISPATCH", "evt": "READY" }))?;
    write_mock_discord_packet(writer, 1, &ready).await?;

    let (op, set_cmd) = read_mock_discord_packet(reader).await?;
    ensure!(op == 1, "expected frame opcode 1, got {op}");
    ensure!(set_cmd["cmd"] == "SET_ACTIVITY", "expected SET_ACTIVITY");
    let start_ts = set_cmd["args"]["activity"]["timestamps"]["start"]
        .as_u64()
        .context("missing start timestamp")?;
    let nonce = set_cmd["nonce"].as_str().context("missing nonce")?;
    let ack = serde_json::to_vec(&serde_json::json!({ "cmd": "SET_ACTIVITY", "nonce": nonce }))?;
    write_mock_discord_packet(writer, 1, &ack).await?;
    Ok(start_ts)
}

async fn assert_clear_activity<R>(reader: &mut R) -> anyhow::Result<()>
where
    R: AsyncReadExt + Unpin,
{
    let (op, clear_cmd) = read_mock_discord_packet(reader).await?;
    ensure!(op == 1, "expected clear opcode 1, got {op}");
    ensure!(
        clear_cmd["cmd"] == "SET_ACTIVITY",
        "expected SET_ACTIVITY clear"
    );
    ensure!(
        clear_cmd["args"].get("activity").is_none(),
        "expected activity to be cleared"
    );
    Ok(())
}

fn spawn_echo_mock_discord(
    mock_discord_sock: &Path,
    shutdown: CancellationToken,
) -> anyhow::Result<JoinHandle<()>> {
    let listener = UnixListener::bind(mock_discord_sock).context("bind mock discord ipc")?;
    Ok(tokio::spawn(async move {
        tokio::select! {
            () = shutdown.cancelled() => {},
            accepted = listener.accept() => {
                if let Ok((mut stream, _)) = accepted {
                    let mut buf = [0_u8; 1024];
                    if let Ok(n) = stream.read(&mut buf).await
                        && n > 0
                    {
                        let mut reply = b"ACK:".to_vec();
                        reply.extend_from_slice(&buf[..n]);
                        let _ = stream.write_all(&reply).await;
                    }
                }
            },
        }
    }))
}

fn spawn_rpc_mock_discord(
    mock_discord_sock: &Path,
) -> anyhow::Result<JoinHandle<anyhow::Result<()>>> {
    let listener = UnixListener::bind(mock_discord_sock).context("bind mock discord ipc")?;
    Ok(tokio::spawn(async move {
        let (stream, _) = listener.accept().await.context("accept rpc client")?;
        let (mut reader, mut writer) = tokio::io::split(stream);
        accept_rpc_set_activity(&mut reader, &mut writer, Some("1428172026623037490")).await?;
        assert_clear_activity(&mut reader).await?;
        Ok(())
    }))
}

fn spawn_flood_and_echo_mock_discord(
    mock_discord_sock: &Path,
    shutdown: CancellationToken,
) -> anyhow::Result<JoinHandle<()>> {
    let listener = UnixListener::bind(mock_discord_sock).context("bind mock discord ipc")?;
    Ok(tokio::spawn(async move {
        let mut accepted = 0_usize;
        while accepted < 2 {
            tokio::select! {
                () = shutdown.cancelled() => break,
                res = listener.accept() => {
                    let Ok((mut stream, _)) = res else { break };
                    accepted += 1;
                    tokio::spawn(async move {
                        let mut buf = [0_u8; 64];
                        let Ok(n) = stream.read(&mut buf).await else { return };
                        if &buf[..n] == b"flood" {
                            let payload = vec![b'X'; 16 * 1024];
                            for _ in 0..160 {
                                if stream.write_all(&payload).await.is_err() {
                                    break;
                                }
                            }
                        } else if n > 0 {
                            let mut reply = b"OK:".to_vec();
                            reply.extend_from_slice(&buf[..n]);
                            let _ = stream.write_all(&reply).await;
                        }
                    });
                },
            }
        }
    }))
}

fn spawn_pause_and_resume_mock_discord(
    mock_discord_sock: &Path,
    rpc_timestamps: Arc<Mutex<Vec<u64>>>,
) -> anyhow::Result<JoinHandle<anyhow::Result<()>>> {
    let listener = UnixListener::bind(mock_discord_sock).context("bind mock discord ipc")?;
    Ok(tokio::spawn(async move {
        let (stream1, _) = listener.accept().await.context("accept rpc 1")?;
        let (mut r1, mut w1) = tokio::io::split(stream1);
        let ts1 = accept_rpc_set_activity(&mut r1, &mut w1, None).await?;
        rpc_timestamps.lock().push(ts1);

        let (mut sdk_stream, _) = listener.accept().await.context("accept sdk")?;
        assert_clear_activity(&mut r1).await?;
        let mut buf = [0_u8; 32];
        let n = sdk_stream
            .read(&mut buf)
            .await
            .context("read sdk payload")?;
        ensure!(&buf[..n] == b"sdk-hello", "unexpected sdk payload");
        // Wait for EOF when Deck closes SDK socket.
        let _ = sdk_stream.read(&mut buf).await;

        let (stream2, _) = listener.accept().await.context("accept rpc 2")?;
        let (mut r2, mut w2) = tokio::io::split(stream2);
        let ts2 = accept_rpc_set_activity(&mut r2, &mut w2, None).await?;
        rpc_timestamps.lock().push(ts2);
        assert_clear_activity(&mut r2).await?;
        Ok(())
    }))
}

async fn connect_raw_authenticated_session(
    port: u16,
    device_name: &str,
) -> anyhow::Result<(FrameReader<OwnedReadHalf>, OwnedWriteHalf)> {
    let stream = TcpStream::connect(("127.0.0.1", port)).await?;
    let (reader, mut writer) = stream.into_split();
    let mut frame_reader = FrameReader::new(reader);

    let Some(Frame::Control(hello_raw)) = frame_reader.read_frame().await? else {
        anyhow::bail!("expected Hello control frame");
    };
    let ServerMessage::Hello { nonce_hex, .. } = serde_json::from_slice(&hello_raw)? else {
        anyhow::bail!("expected Hello message");
    };

    let response_hmac_hex = auth::compute_auth_hmac_hex(&AuthToken::from(TEST_TOKEN), &nonce_hex)?;
    let auth_msg = ClientMessage::AuthResponse {
        device_name: device_name.to_owned(),
        response_hmac_hex,
    };
    write_frame(&mut writer, &Frame::client_message(&auth_msg)?).await?;

    let Some(Frame::Control(res_raw)) = frame_reader.read_frame().await? else {
        anyhow::bail!("expected AuthResult frame");
    };
    let auth_res: ServerMessage = serde_json::from_slice(&res_raw)?;
    ensure!(
        auth_res == ServerMessage::AuthAccepted,
        "expected AuthAccepted, got {auth_res:?}"
    );

    Ok((frame_reader, writer))
}

#[tokio::test]
async fn end_to_end_pairing_stub_and_ipc_relay() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let fake_stub = write_fake_stub(tmp.path()).expect("write fake stub");
    let mock_discord_sock = tmp.path().join("pc-discord-ipc-0");
    let shutdown = CancellationToken::new();
    let echo_task = spawn_echo_mock_discord(&mock_discord_sock, shutdown.child_token())
        .expect("spawn echo mock discord");
    let pc = spawn_test_pc(
        tmp.path(),
        QUEST_DB_JSON,
        Some(fake_stub),
        Some(mock_discord_sock),
        Duration::from_secs(10),
        &shutdown,
    )
    .await
    .expect("spawn pc");

    let paired = pair_with_pc("127.0.0.1", pc.port, &pc.pin, "Steam Deck Test")
        .await
        .expect("pair with pc");
    assert_eq!(paired.pc_hostname, "test-pc");

    let mut deck =
        spawn_connected_deck(tmp.path(), pc.port, paired.auth_token, true, 64, &shutdown)
            .await
            .expect("spawn connected deck");
    let deck_sock = deck.deck_sock.clone().expect("deck socket path");

    deck.control_tx
        .send(ClientMessage::GameStarted(quest_game()))
        .await
        .expect("send start");
    wait_for_watch(
        &mut deck.rx,
        |s| s.pc_status.as_ref().is_some_and(|st| st.presence.is_stub()),
        "pc stub started",
    )
    .await
    .expect("pc stub started");
    assert_eq!(
        deck.state
            .snapshot()
            .pc_status
            .as_ref()
            .and_then(|st| st.presence.matched_game_name()),
        Some("Test Quest Game")
    );

    let mut game_ipc = UnixStream::connect(&deck_sock)
        .await
        .expect("connect deck discord-ipc-0");
    game_ipc
        .write_all(b"SET_ACTIVITY:424242")
        .await
        .expect("send sdk frame");
    let mut reply = [0_u8; 64];
    let n = tokio::time::timeout(Duration::from_secs(5), game_ipc.read(&mut reply))
        .await
        .expect("ipc reply timeout")
        .expect("ipc read ok");
    assert_eq!(&reply[..n], b"ACK:SET_ACTIVITY:424242");

    deck.control_tx
        .send(ClientMessage::GameStopped)
        .await
        .expect("send stop");
    wait_for_watch(
        &mut deck.rx,
        |s| !s.pc_status.as_ref().is_some_and(|st| st.presence.is_stub()),
        "pc stub stopped",
    )
    .await
    .expect("pc stub stopped");

    shutdown.cancel();
    deck.join().await;
    let _ = pc.task.await;
    let _ = echo_task.await;
}

#[tokio::test]
async fn end_to_end_rpc_fallback_for_empty_executables() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let mock_discord_sock = tmp.path().join("pc-discord-ipc-0");
    let rpc_server = spawn_rpc_mock_discord(&mock_discord_sock).expect("spawn rpc mock discord");
    let shutdown = CancellationToken::new();
    let pc = spawn_test_pc(
        tmp.path(),
        RPC_FALLBACK_DB_JSON,
        None,
        Some(mock_discord_sock),
        Duration::from_secs(10),
        &shutdown,
    )
    .await
    .expect("spawn pc");

    let paired = pair_with_pc("127.0.0.1", pc.port, &pc.pin, "Steam Deck Test")
        .await
        .expect("pair with pc");
    let mut deck =
        spawn_connected_deck(tmp.path(), pc.port, paired.auth_token, false, 64, &shutdown)
            .await
            .expect("spawn connected deck");

    deck.control_tx
        .send(ClientMessage::GameStarted(rpc_fallback_game()))
        .await
        .expect("send start");
    wait_for_watch(
        &mut deck.rx,
        |s| {
            s.pc_status
                .as_ref()
                .is_some_and(|st| st.presence.is_rpc_fallback())
        },
        "pc rpc fallback started",
    )
    .await
    .expect("pc rpc fallback started");
    let snap = deck.state.snapshot();
    let status = snap.pc_status.as_ref().expect("pc status");
    assert!(!status.presence.is_stub());
    assert_eq!(status.presence.matched_game_name(), Some("Esoteric Ebb"));

    deck.control_tx
        .send(ClientMessage::GameStopped)
        .await
        .expect("send stop");
    wait_for_watch(
        &mut deck.rx,
        |s| {
            !s.pc_status
                .as_ref()
                .is_some_and(|st| st.presence.is_rpc_fallback())
        },
        "pc rpc fallback stopped",
    )
    .await
    .expect("pc rpc fallback stopped");

    tokio::time::timeout(Duration::from_secs(5), rpc_server)
        .await
        .expect("rpc server timed out")
        .expect("rpc server panicked")
        .expect("rpc server assertions");

    shutdown.cancel();
    deck.join().await;
    let _ = pc.task.await;
}

#[tokio::test]
async fn lan_connection_loop_transitions_across_desired_states() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let shutdown = CancellationToken::new();
    let fake_stub = write_fake_stub(tmp.path()).expect("write fake stub");
    let pc = spawn_test_pc(
        tmp.path(),
        TRANSITION_DB_JSON,
        Some(fake_stub),
        None,
        Duration::from_secs(10),
        &shutdown,
    )
    .await
    .expect("spawn pc");
    let paired = pair_with_pc("127.0.0.1", pc.port, &pc.pin, "Steam Deck Test")
        .await
        .expect("pair with pc");

    let deck_cfg = DeckConfig {
        enabled: true,
        pc_host: None,
        pc_port: pc.port,
        auth_token: None,
        device_name: "Steam Deck Test".to_owned(),
        ..DeckConfig::default()
    };
    let deck_state = DeckState::new(&deck_cfg, String::new(), false);
    let (control_tx, control_rx) = mpsc::channel::<ClientMessage>(16);
    let (_ipc_tx, ipc_rx) = mpsc::channel::<Frame>(16);
    let (lan_tx, lan_rx) = watch::channel(deck_cfg.lan_desired_state());
    let lan_task = tokio::spawn(run_connection_loop(
        lan_rx,
        Arc::clone(&deck_state),
        IpcRegistry::new(),
        LanOutbound { control_rx, ipc_rx },
        shutdown.child_token(),
    ));

    let mut deck_rx = deck_state.subscribe();
    let mut pc_rx = pc.state.subscribe();
    wait_for_deck_state(&mut deck_rx, ConnectionState::NotPaired)
        .await
        .expect("starts not paired");

    let connect_state = DeckConfig {
        pc_host: Some("127.0.0.1".to_owned()),
        auth_token: Some(paired.auth_token),
        ..deck_cfg
    }
    .lan_desired_state();
    lan_tx.send(connect_state.clone()).expect("send connect");
    wait_for_deck_state(&mut deck_rx, ConnectionState::Connected)
        .await
        .expect("deck connected");
    wait_for_watch(&mut pc_rx, |s| s.deck_session.is_some(), "pc connected")
        .await
        .expect("pc connected");

    control_tx
        .send(ClientMessage::GameStarted(transition_game()))
        .await
        .expect("send start");
    wait_for_watch(
        &mut deck_rx,
        |s| s.pc_status.as_ref().is_some_and(|st| st.presence.is_stub()),
        "stub active",
    )
    .await
    .expect("stub active");

    lan_tx
        .send(LanDesiredState::Disabled)
        .expect("send disabled");
    wait_for_deck_state(&mut deck_rx, ConnectionState::Disabled)
        .await
        .expect("deck disabled");
    wait_for_watch(&mut pc_rx, |s| s.deck_session.is_none(), "pc stop")
        .await
        .expect("pc stopped");
    assert!(deck_state.snapshot().pc_status.is_none());

    lan_tx.send(connect_state).expect("reconnect");
    wait_for_deck_state(&mut deck_rx, ConnectionState::Connected)
        .await
        .expect("deck reconnected");
    lan_tx
        .send(LanDesiredState::NotPaired)
        .expect("send NotPaired");
    wait_for_deck_state(&mut deck_rx, ConnectionState::NotPaired)
        .await
        .expect("deck unpaired");
    wait_for_watch(&mut pc_rx, |s| s.deck_session.is_none(), "pc disconnect")
        .await
        .expect("pc disconnected");

    shutdown.cancel();
    let _ = lan_task.await;
    let _ = pc.task.await;
}

#[tokio::test]
async fn superseded_idle_reconnect_stops_previous_stub() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let shutdown = CancellationToken::new();
    let fake_stub = write_fake_stub(tmp.path()).expect("write fake stub");
    let pc = spawn_test_pc(
        tmp.path(),
        TRANSITION_DB_JSON,
        Some(fake_stub),
        None,
        Duration::from_secs(10),
        &shutdown,
    )
    .await
    .expect("spawn pc");
    let mut pc_rx = pc.state.subscribe();

    let (_reader1, mut writer1) = connect_raw_authenticated_session(pc.port, "Deck Old")
        .await
        .expect("auth session 1");
    write_frame(
        &mut writer1,
        &Frame::client_message(&ClientMessage::GameStarted(transition_game()))
            .expect("encode start"),
    )
    .await
    .expect("send start");

    wait_for_watch(
        &mut pc_rx,
        |s| {
            s.deck_session
                .as_ref()
                .is_some_and(|sess| sess.presence.is_stub())
        },
        "stub active on session 1",
    )
    .await
    .expect("stub active");

    let stub_path = match pc
        .state
        .snapshot()
        .deck_session
        .expect("session active")
        .presence
    {
        PcPresenceState::Stub { stub_path, .. } => stub_path,
        other => panic!("expected Stub presence, got {other:?}"),
    };
    assert!(Path::new(&stub_path).exists());

    // Session 2 reconnects idle before session 1 closes and sends GameStopped.
    let (_reader2, mut writer2) = connect_raw_authenticated_session(pc.port, "Deck New")
        .await
        .expect("auth session 2");
    write_frame(
        &mut writer2,
        &Frame::client_message(&ClientMessage::GameStopped).expect("encode stop"),
    )
    .await
    .expect("send stop");

    wait_for_watch(
        &mut pc_rx,
        |s| {
            s.deck_session.as_ref().is_some_and(|sess| {
                sess.deck_name == "Deck New" && matches!(sess.presence, PcPresenceState::Idle)
            })
        },
        "stub cleared on idle reconnect",
    )
    .await
    .expect("stub cleared");
    assert!(!Path::new(&stub_path).exists());

    shutdown.cancel();
    let _ = pc.task.await;
}

#[tokio::test]
async fn stalled_ipc_channel_closes_without_blocking_other_channels() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let fake_stub = write_fake_stub(tmp.path()).expect("write fake stub");
    let mock_discord_sock = tmp.path().join("pc-discord-ipc-0");
    let shutdown = CancellationToken::new();
    let mock_task = spawn_flood_and_echo_mock_discord(&mock_discord_sock, shutdown.child_token())
        .expect("spawn flood mock discord");
    let pc = spawn_test_pc(
        tmp.path(),
        QUEST_DB_JSON,
        Some(fake_stub),
        Some(mock_discord_sock),
        Duration::from_secs(10),
        &shutdown,
    )
    .await
    .expect("spawn pc");
    let mut deck = spawn_connected_deck(
        tmp.path(),
        pc.port,
        AuthToken::from(TEST_TOKEN),
        true,
        256,
        &shutdown,
    )
    .await
    .expect("spawn connected deck");
    let deck_sock = deck.deck_sock.clone().expect("deck socket path");

    // Stalled client triggers flood and intentionally never reads.
    let mut stalled = UnixStream::connect(&deck_sock)
        .await
        .expect("connect stalled");
    stalled.write_all(b"flood").await.expect("trigger flood");
    tokio::time::sleep(Duration::from_millis(150)).await;

    // Healthy client and control channel must continue making progress.
    let mut healthy = UnixStream::connect(&deck_sock)
        .await
        .expect("connect healthy");
    healthy.write_all(b"ping-ok").await.expect("send ping-ok");
    let mut reply = [0_u8; 32];
    let n = tokio::time::timeout(Duration::from_secs(5), healthy.read(&mut reply))
        .await
        .expect("healthy reply timeout")
        .expect("healthy read");
    assert_eq!(&reply[..n], b"OK:ping-ok");

    deck.control_tx
        .send(ClientMessage::GameStarted(quest_game()))
        .await
        .expect("send GameStarted");
    wait_for_watch(
        &mut deck.rx,
        |s| s.pc_status.as_ref().is_some_and(|st| st.presence.is_stub()),
        "control frame processed despite stalled ipc",
    )
    .await
    .expect("stub active");

    shutdown.cancel();
    deck.join().await;
    let _ = pc.task.await;
    let _ = mock_task.await;
}

#[tokio::test]
async fn rpc_fallback_pauses_on_sdk_ipc_and_resumes_immediately_on_close() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let mock_discord_sock = tmp.path().join("pc-discord-ipc-0");
    let rpc_timestamps = Arc::new(Mutex::new(Vec::<u64>::new()));
    let mock_server =
        spawn_pause_and_resume_mock_discord(&mock_discord_sock, Arc::clone(&rpc_timestamps))
            .expect("spawn pause resume mock discord");
    let shutdown = CancellationToken::new();
    let pc = spawn_test_pc(
        tmp.path(),
        RPC_FALLBACK_DB_JSON,
        None,
        Some(mock_discord_sock),
        Duration::from_secs(30),
        &shutdown,
    )
    .await
    .expect("spawn pc");
    let mut deck = spawn_connected_deck(
        tmp.path(),
        pc.port,
        AuthToken::from(TEST_TOKEN),
        true,
        64,
        &shutdown,
    )
    .await
    .expect("spawn connected deck");
    let deck_sock = deck.deck_sock.clone().expect("deck socket path");

    deck.control_tx
        .send(ClientMessage::GameStarted(rpc_fallback_game()))
        .await
        .expect("send start");
    wait_for_watch(
        &mut deck.rx,
        |s| {
            s.pc_status
                .as_ref()
                .is_some_and(|st| st.presence.is_rpc_fallback())
        },
        "initial rpc fallback active",
    )
    .await
    .expect("rpc active 1");

    let mut sdk_client = UnixStream::connect(&deck_sock).await.expect("connect sdk");
    sdk_client
        .write_all(b"sdk-hello")
        .await
        .expect("send sdk-hello");
    wait_for_watch(
        &mut deck.rx,
        |s| {
            s.pc_status
                .as_ref()
                .is_some_and(|st| matches!(st.presence, PcPresenceState::PausedForSdkIpc { .. }))
        },
        "rpc paused for sdk ipc",
    )
    .await
    .expect("rpc paused");

    // Closing the SDK IPC socket must resume RPC fallback immediately with no GameHeartbeat.
    drop(sdk_client);
    wait_for_watch(
        &mut deck.rx,
        |s| {
            s.pc_status
                .as_ref()
                .is_some_and(|st| st.presence.is_rpc_fallback())
        },
        "rpc fallback resumed automatically",
    )
    .await
    .expect("rpc resumed");

    deck.control_tx
        .send(ClientMessage::GameStopped)
        .await
        .expect("send stop");
    tokio::time::timeout(Duration::from_secs(5), mock_server)
        .await
        .expect("mock server timed out")
        .expect("mock server panicked")
        .expect("mock server assertions");

    let timestamps = rpc_timestamps.lock().clone();
    assert_eq!(timestamps.len(), 2);
    assert_eq!(timestamps[0], timestamps[1]);

    shutdown.cancel();
    deck.join().await;
    let _ = pc.task.await;
}
