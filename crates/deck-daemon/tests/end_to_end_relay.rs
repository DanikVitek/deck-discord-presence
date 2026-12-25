use core::time::Duration;
use std::path::Path;
use std::sync::Arc;

use deck_discord_deck::config::{
    DeckConfig,
    LanDesiredState,
};
use deck_discord_deck::ipc_listener::{
    IpcRegistry,
    run_ipc_listeners,
};
use deck_discord_deck::lan_client::{
    pair_with_pc,
    run_connection_loop,
};
use deck_discord_deck::state::{
    ConnectionState,
    DeckState,
};
use deck_discord_pc::config::StubMode;
use deck_discord_pc::detectable::DetectableDb;
use deck_discord_pc::rpc_presence::RpcPresenceManager;
use deck_discord_pc::server::{
    ServerContext,
    run_tcp_listener,
};
use deck_discord_pc::state::DaemonState;
use deck_discord_pc::stub_manager::StubManager;
use deck_discord_protocol::{
    ClientMessage,
    Frame,
    GameInfo,
    SteamAppId,
};
use hashbrown::HashMap;
use parking_lot::RwLock;
use tokio::io::{
    AsyncReadExt,
    AsyncWriteExt,
};
use tokio::net::{
    TcpListener,
    UnixListener,
    UnixStream,
};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

#[expect(
    clippy::too_many_lines,
    reason = "full end-to-end test covering pairing, stub relay, SDK IPC tunnel, and teardown"
)]
#[tokio::test]
async fn end_to_end_pairing_stub_and_ipc_relay() {
    let tmp = tempfile::tempdir().expect("tempdir");

    // 1. Create a fake stub script so we don't depend on prebuilt binaries.
    let fake_stub = tmp.path().join("fake-stub");
    std::fs::write(&fake_stub, "#!/bin/sh\nsleep 5\n").expect("write stub");
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&fake_stub, std::fs::Permissions::from_mode(0o755))
            .expect("chmod stub");
    }

    // 2. Start a mock Discord IPC echo server on the "PC".
    let mock_discord_sock = tmp.path().join("pc-discord-ipc-0");
    let mock_listener = UnixListener::bind(&mock_discord_sock).expect("bind mock discord ipc");
    let shutdown = CancellationToken::new();
    let echo_shutdown = shutdown.child_token();
    let echo_task = tokio::spawn(async move {
        tokio::select! {
            () = echo_shutdown.cancelled() => {},
            accepted = mock_listener.accept() => {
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
    });

    // 3. Start PC TCP relay server on ephemeral localhost port.
    let db_json = r#"[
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
    let db = DetectableDb::from_json_bytes(db_json.as_bytes()).expect("parse db");
    let pc_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind pc tcp");
    let pc_port = pc_listener.local_addr().expect("pc addr").port();

    let pc_state = DaemonState::new(
        "pc-test".to_owned(),
        "test-pc".to_owned(),
        pc_port,
        "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef".to_owned(),
        db.len(),
        false,
    );
    let pin = pc_state.open_pairing_window(Duration::from_secs(60));
    let stub_manager = Arc::new(tokio::sync::Mutex::new(StubManager::new(
        tmp.path().join("stubs"),
        StubMode::Isolated,
        Some(fake_stub),
    )));
    let pc_ctx = Arc::new(ServerContext {
        state: Arc::clone(&pc_state),
        db: Arc::new(RwLock::new(db)),
        stub_manager: Arc::clone(&stub_manager),
        rpc_presence: Arc::new(tokio::sync::Mutex::new(RpcPresenceManager::new())),
        custom_mappings: HashMap::new(),
        discord_ipc_override: Some(mock_discord_sock),
        heartbeat_timeout: Duration::from_secs(10),
        cache_dir: tmp.path().to_path_buf(),
    });
    let pc_task = tokio::spawn(run_tcp_listener(
        pc_listener,
        pc_ctx,
        shutdown.child_token(),
    ));

    // 4. Pair from the Deck side using the 6-digit PIN.
    let paired = pair_with_pc("127.0.0.1", pc_port, &pin, "Steam Deck Test")
        .await
        .expect("pair with pc");
    assert_eq!(paired.pc_hostname, "test-pc");

    // 5. Connect authenticated Deck LAN client + Deck Unix IPC listener.
    let deck_cfg = DeckConfig {
        enabled: true,
        stub_relay_enabled: true,
        ipc_tunnel_enabled: true,
        proton_auto_bridge: false,
        pc_host: Some("127.0.0.1".to_owned()),
        pc_port,
        auth_token: Some(paired.auth_token),
        device_name: "Steam Deck Test".to_owned(),
        ipc_bridge_port: 0,
        ..DeckConfig::default()
    };
    let deck_state = DeckState::new(&deck_cfg, String::new(), false);
    let registry = IpcRegistry::new();
    let (to_lan_tx, to_lan_rx) = mpsc::channel::<Frame>(64);

    let deck_sock = tmp.path().join("deck-discord-ipc-0");
    let (_lan_tx, lan_rx) = tokio::sync::watch::channel(deck_cfg.lan_desired_state());
    let lan_task = tokio::spawn(run_connection_loop(
        lan_rx,
        Arc::clone(&deck_state),
        Arc::clone(&registry),
        to_lan_rx,
        shutdown.child_token(),
    ));
    let ipc_task = tokio::spawn(run_ipc_listeners(
        Arc::<Path>::from(deck_sock.as_path()),
        0,
        Arc::clone(&registry),
        to_lan_tx.clone(),
        Arc::clone(&deck_state),
        shutdown.child_token(),
    ));

    // Wait for authenticated connection.
    let mut rx = deck_state.subscribe();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if rx.borrow().connection_state == ConnectionState::Connected {
                break;
            }
            rx.changed().await.expect("state watch open");
        }
    })
    .await
    .expect("connected to pc");

    // 6. Test stub relay: GameStarted spawns stub on PC and pushes PcStatus.
    let game = GameInfo {
        app_id: Some(SteamAppId(424_242)),
        name: "Test Quest Game".to_owned(),
        install_dir: Some("TestQuest".to_owned()),
        exe_path: "Z:\\steamapps\\common\\TestQuest\\quest.exe".to_owned(),
        exe_name: "quest.exe".to_owned(),
        is_proton: true,
        is_non_steam: false,
        launch_args: vec![],
    };
    to_lan_tx
        .send(Frame::client_message(&ClientMessage::GameStarted(game)).expect("encode start"))
        .await
        .expect("send start");

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if rx
                .borrow()
                .pc_status
                .as_ref()
                .is_some_and(|st| st.presence.is_stub())
            {
                break;
            }
            rx.changed().await.expect("state watch open");
        }
    })
    .await
    .expect("pc stub started");
    assert_eq!(
        deck_state
            .snapshot()
            .pc_status
            .as_ref()
            .and_then(|st| st.presence.matched_game_name()),
        Some("Test Quest Game")
    );

    // 7. Test SDK IPC tunnel: raw Discord IPC bytes tunnel end-to-end.
    tokio::time::timeout(Duration::from_secs(5), async {
        while !deck_sock.exists() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("deck socket bound");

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

    // 8. Test stub relay stop & clean teardown.
    to_lan_tx
        .send(Frame::client_message(&ClientMessage::GameStopped).expect("encode stop"))
        .await
        .expect("send stop");
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if !rx
                .borrow()
                .pc_status
                .as_ref()
                .is_some_and(|st| st.presence.is_stub())
            {
                break;
            }
            rx.changed().await.expect("state watch open");
        }
    })
    .await
    .expect("pc stub stopped");

    shutdown.cancel();
    let _ = lan_task.await;
    let _ = ipc_task.await;
    let _ = pc_task.await;
    let _ = echo_task.await;
}

#[expect(
    clippy::expect_used,
    reason = "integration test helper asserting mock Discord IPC writes"
)]
async fn write_mock_discord_packet<W>(writer: &mut W, opcode: u32, payload: &[u8])
where
    W: AsyncWriteExt + Unpin,
{
    let len = u32::try_from(payload.len()).expect("payload fits in u32");
    let mut header = [0_u8; 8];
    header[..4].copy_from_slice(&opcode.to_le_bytes());
    header[4..].copy_from_slice(&len.to_le_bytes());
    writer.write_all(&header).await.expect("write header");
    writer.write_all(payload).await.expect("write payload");
    writer.flush().await.expect("flush packet");
}

#[expect(
    clippy::expect_used,
    reason = "integration test helper asserting mock Discord IPC reads"
)]
async fn read_mock_discord_packet<R>(reader: &mut R) -> (u32, serde_json::Value)
where
    R: AsyncReadExt + Unpin,
{
    let mut header = [0_u8; 8];
    reader.read_exact(&mut header).await.expect("read header");
    let opcode = u32::from_le_bytes([header[0], header[1], header[2], header[3]]);
    let len = usize::try_from(u32::from_le_bytes([
        header[4], header[5], header[6], header[7],
    ]))
    .expect("len fits in usize");
    let mut payload = vec![0_u8; len];
    reader.read_exact(&mut payload).await.expect("read payload");
    let json = serde_json::from_slice(&payload).expect("parse json");
    (opcode, json)
}

#[expect(
    clippy::too_many_lines,
    reason = "end-to-end test covering pairing, empty-executable RPC fallback, and clear on stop"
)]
#[tokio::test]
async fn end_to_end_rpc_fallback_for_empty_executables() {
    let tmp = tempfile::tempdir().expect("tempdir");

    let mock_discord_sock = tmp.path().join("pc-discord-ipc-0");
    let mock_listener = UnixListener::bind(&mock_discord_sock).expect("bind mock discord ipc");
    let rpc_server = tokio::spawn(async move {
        let (stream, _) = mock_listener.accept().await.expect("accept rpc client");
        let (mut reader, mut writer) = tokio::io::split(stream);

        let (op, hs) = read_mock_discord_packet(&mut reader).await;
        assert_eq!(op, 0);
        assert_eq!(hs["client_id"], "1428172026623037490");
        let ready = serde_json::to_vec(&serde_json::json!({ "cmd": "DISPATCH", "evt": "READY" }))
            .expect("encode ready");
        write_mock_discord_packet(&mut writer, 1, &ready).await;

        let (op, set_cmd) = read_mock_discord_packet(&mut reader).await;
        assert_eq!(op, 1);
        assert_eq!(set_cmd["cmd"], "SET_ACTIVITY");
        assert!(set_cmd["args"]["activity"]["timestamps"]["start"].is_u64());
        let nonce = set_cmd["nonce"].as_str().expect("nonce").to_owned();
        let ack = serde_json::to_vec(&serde_json::json!({ "cmd": "SET_ACTIVITY", "nonce": nonce }))
            .expect("encode ack");
        write_mock_discord_packet(&mut writer, 1, &ack).await;

        let (clear_op, clear_cmd) = read_mock_discord_packet(&mut reader).await;
        assert_eq!(clear_op, 1);
        assert_eq!(clear_cmd["cmd"], "SET_ACTIVITY");
        assert!(clear_cmd["args"].get("activity").is_none());
    });

    let db_json = r#"[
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
    let db = DetectableDb::from_json_bytes(db_json.as_bytes()).expect("parse db");
    let pc_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind pc tcp");
    let pc_port = pc_listener.local_addr().expect("pc addr").port();

    let pc_state = DaemonState::new(
        "pc-test".to_owned(),
        "test-pc".to_owned(),
        pc_port,
        "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef".to_owned(),
        db.len(),
        false,
    );
    let pin = pc_state.open_pairing_window(Duration::from_secs(60));
    let pc_ctx = Arc::new(ServerContext {
        state: Arc::clone(&pc_state),
        db: Arc::new(RwLock::new(db)),
        stub_manager: Arc::new(tokio::sync::Mutex::new(StubManager::new(
            tmp.path().join("stubs"),
            StubMode::Isolated,
            None,
        ))),
        rpc_presence: Arc::new(tokio::sync::Mutex::new(RpcPresenceManager::new())),
        custom_mappings: HashMap::new(),
        discord_ipc_override: Some(mock_discord_sock),
        heartbeat_timeout: Duration::from_secs(10),
        cache_dir: tmp.path().to_path_buf(),
    });
    let shutdown = CancellationToken::new();
    let pc_task = tokio::spawn(run_tcp_listener(
        pc_listener,
        pc_ctx,
        shutdown.child_token(),
    ));

    let paired = pair_with_pc("127.0.0.1", pc_port, &pin, "Steam Deck Test")
        .await
        .expect("pair with pc");

    let deck_cfg = DeckConfig {
        enabled: true,
        stub_relay_enabled: true,
        ipc_tunnel_enabled: false,
        proton_auto_bridge: false,
        pc_host: Some("127.0.0.1".to_owned()),
        pc_port,
        auth_token: Some(paired.auth_token),
        device_name: "Steam Deck Test".to_owned(),
        ipc_bridge_port: 0,
        ..DeckConfig::default()
    };
    let deck_state = DeckState::new(&deck_cfg, String::new(), false);
    let registry = IpcRegistry::new();
    let (to_lan_tx, to_lan_rx) = mpsc::channel::<Frame>(64);
    let (_lan_tx, lan_rx) = tokio::sync::watch::channel(deck_cfg.lan_desired_state());
    let lan_task = tokio::spawn(run_connection_loop(
        lan_rx,
        Arc::clone(&deck_state),
        registry,
        to_lan_rx,
        shutdown.child_token(),
    ));

    let mut rx = deck_state.subscribe();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if rx.borrow().connection_state == ConnectionState::Connected {
                break;
            }
            rx.changed().await.expect("state watch open");
        }
    })
    .await
    .expect("connected to pc");

    let game = GameInfo {
        app_id: Some(SteamAppId(2_057_760)),
        name: "Esoteric Ebb".to_owned(),
        install_dir: Some("Esoteric Ebb".to_owned()),
        exe_path: "Z:\\steamapps\\common\\Esoteric Ebb\\Esoteric Ebb.exe".to_owned(),
        exe_name: "Esoteric Ebb.exe".to_owned(),
        is_proton: true,
        is_non_steam: false,
        launch_args: vec![],
    };
    to_lan_tx
        .send(Frame::client_message(&ClientMessage::GameStarted(game)).expect("encode start"))
        .await
        .expect("send start");

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if rx
                .borrow()
                .pc_status
                .as_ref()
                .is_some_and(|st| st.presence.is_rpc_fallback())
            {
                break;
            }
            rx.changed().await.expect("state watch open");
        }
    })
    .await
    .expect("pc rpc fallback started");
    let snap = deck_state.snapshot();
    let status = snap.pc_status.as_ref().expect("pc status");
    assert!(!status.presence.is_stub());
    assert_eq!(status.presence.matched_game_name(), Some("Esoteric Ebb"));

    to_lan_tx
        .send(Frame::client_message(&ClientMessage::GameStopped).expect("encode stop"))
        .await
        .expect("send stop");
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if !rx
                .borrow()
                .pc_status
                .as_ref()
                .is_some_and(|st| st.presence.is_rpc_fallback())
            {
                break;
            }
            rx.changed().await.expect("state watch open");
        }
    })
    .await
    .expect("pc rpc fallback stopped");

    tokio::time::timeout(Duration::from_secs(5), rpc_server)
        .await
        .expect("rpc server timed out")
        .expect("rpc server panicked");

    shutdown.cancel();
    let _ = lan_task.await;
    let _ = pc_task.await;
}

async fn wait_for_watch<T>(
    rx: &mut tokio::sync::watch::Receiver<T>,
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
    rx: &mut tokio::sync::watch::Receiver<deck_discord_deck::DeckStateSnapshot>,
    target: ConnectionState,
) -> anyhow::Result<()> {
    wait_for_watch(rx, |s| s.connection_state == target, "deck state").await
}

async fn spawn_transition_pc(
    tmp: &std::path::Path,
    shutdown: &CancellationToken,
) -> anyhow::Result<(
    u16,
    String,
    Arc<DaemonState>,
    tokio::task::JoinHandle<anyhow::Result<()>>,
)> {
    let fake_stub = tmp.join("fake-stub");
    std::fs::write(&fake_stub, "#!/bin/sh\nsleep 5\n")?;
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&fake_stub, std::fs::Permissions::from_mode(0o755))?;
    }

    let db_json = r#"[{"id":"88888","name":"Test Transition Game","aliases":[],"executables":[{"name":"trans/game.exe","os":"win32","is_launcher":false}],"third_party_skus":[{"distributor":"steam","id":"77777"}]}]"#;
    let db = DetectableDb::from_json_bytes(db_json.as_bytes())?;
    let pc_listener = TcpListener::bind("127.0.0.1:0").await?;
    let pc_port = pc_listener.local_addr()?.port();

    let pc_state = DaemonState::new(
        "pc-test".to_owned(),
        "test-pc".to_owned(),
        pc_port,
        "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef".to_owned(),
        db.len(),
        false,
    );
    let pin = pc_state.open_pairing_window(Duration::from_secs(60));
    let pc_ctx = Arc::new(ServerContext {
        state: Arc::clone(&pc_state),
        db: Arc::new(RwLock::new(db)),
        stub_manager: Arc::new(tokio::sync::Mutex::new(StubManager::new(
            tmp.join("stubs"),
            StubMode::Isolated,
            Some(fake_stub),
        ))),
        rpc_presence: Arc::new(tokio::sync::Mutex::new(RpcPresenceManager::new())),
        custom_mappings: HashMap::new(),
        discord_ipc_override: None,
        heartbeat_timeout: Duration::from_secs(10),
        cache_dir: tmp.to_path_buf(),
    });
    let pc_task = tokio::spawn(run_tcp_listener(
        pc_listener,
        pc_ctx,
        shutdown.child_token(),
    ));
    Ok((pc_port, pin, pc_state, pc_task))
}

#[tokio::test]
async fn lan_connection_loop_transitions_across_desired_states() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let shutdown = CancellationToken::new();
    let (pc_port, pin, pc_state, pc_task) = spawn_transition_pc(tmp.path(), &shutdown)
        .await
        .expect("spawn pc");
    let paired = pair_with_pc("127.0.0.1", pc_port, &pin, "Steam Deck Test")
        .await
        .expect("pair with pc");

    let deck_cfg = DeckConfig {
        enabled: true,
        pc_host: None,
        pc_port,
        auth_token: None,
        device_name: "Steam Deck Test".to_owned(),
        ..DeckConfig::default()
    };
    let deck_state = DeckState::new(&deck_cfg, String::new(), false);
    let (to_lan_tx, to_lan_rx) = mpsc::channel::<Frame>(16);
    let (lan_tx, lan_rx) = tokio::sync::watch::channel(deck_cfg.lan_desired_state());
    let lan_task = tokio::spawn(run_connection_loop(
        lan_rx,
        Arc::clone(&deck_state),
        IpcRegistry::new(),
        to_lan_rx,
        shutdown.child_token(),
    ));

    let mut deck_rx = deck_state.subscribe();
    let mut pc_rx = pc_state.subscribe();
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
    wait_for_watch(&mut pc_rx, |s| s.deck_connected, "pc connected")
        .await
        .expect("pc connected");

    let game = GameInfo {
        app_id: Some(SteamAppId(77_777)),
        name: "Test Transition Game".to_owned(),
        install_dir: None,
        exe_path: "Z:\\steamapps\\common\\Trans\\game.exe".to_owned(),
        exe_name: "game.exe".to_owned(),
        is_proton: true,
        is_non_steam: false,
        launch_args: vec![],
    };
    let start = Frame::client_message(&ClientMessage::GameStarted(game)).expect("encode start");
    to_lan_tx.send(start).await.expect("send start");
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
    wait_for_watch(
        &mut pc_rx,
        |s| !s.deck_connected && !s.presence.is_stub(),
        "pc stop",
    )
    .await
    .expect("pc stopped");
    let snap = deck_state.snapshot();
    assert!(snap.pc_status.is_none());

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
    wait_for_watch(&mut pc_rx, |s| !s.deck_connected, "pc disconnect")
        .await
        .expect("pc disconnected");

    shutdown.cancel();
    let _ = lan_task.await;
    let _ = pc_task.await;
}
