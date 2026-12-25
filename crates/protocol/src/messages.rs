use serde::{
    Deserialize,
    Serialize,
};

use crate::types::{
    GameInfo,
    OsKind,
    PcStatusSnapshot,
};

/// JSON control messages sent from the Steam Deck daemon to the PC daemon.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ClientMessage {
    /// Requests a long-lived auth token using the temporary 6-digit PIN.
    PairRequest { pin: String, device_name: String },
    /// Responds to the server's random challenge nonce with HMAC-SHA256.
    AuthResponse {
        device_name: String,
        response_hmac_hex: String,
    },
    /// Signals that a game started on the Steam Deck.
    GameStarted(GameInfo),
    /// Periodic keepalive carrying the currently active game.
    GameHeartbeat(GameInfo),
    /// Signals that the previously active game exited.
    GameStopped,
    /// Requests that the PC daemon refresh its cached Discord detectable database.
    RefreshDetectableDb,
    /// Lightweight connection liveness ping.
    Ping,
}

/// JSON control messages sent from the PC daemon to the Steam Deck daemon.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ServerMessage {
    /// Initial handshake greeting sent immediately after TCP connect.
    Hello {
        protocol_version: u16,
        pc_id: String,
        pc_hostname: String,
        pc_os: OsKind,
        nonce_hex: String,
        pairing_open: bool,
    },
    /// Pairing succeeded and issued a long-lived authentication token.
    PairAccepted { auth_token: String },
    /// Pairing failed with a human-readable reason.
    PairRejected { error: String },
    /// Challenge-response authentication succeeded.
    AuthAccepted,
    /// Challenge-response authentication failed with a human-readable reason.
    AuthRejected { error: String },
    /// Live status snapshot pushed to the Steam Deck for display in Decky QAM.
    PcStatus(PcStatusSnapshot),
    /// Reply to [`ClientMessage::Ping`].
    Pong,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{
        DiscordAppId,
        PcPresenceState,
        SteamAppId,
    };

    #[test]
    fn round_trip_client_and_server_messages() {
        let game = GameInfo {
            app_id: Some(SteamAppId(1_245_620)),
            name: "ELDEN RING".to_owned(),
            install_dir: Some("ELDEN RING".to_owned()),
            exe_path: "Z:\\steamapps\\common\\ELDEN RING\\Game\\eldenring.exe".to_owned(),
            exe_name: "eldenring.exe".to_owned(),
            is_proton: true,
            is_non_steam: false,
            launch_args: vec![],
        };
        let msg = ClientMessage::GameStarted(game);
        let json = serde_json::to_vec(&msg).expect("serialize client msg");
        let back: ClientMessage = serde_json::from_slice(&json).expect("deserialize client msg");
        assert_eq!(back, msg);

        let messages = vec![
            ServerMessage::PairAccepted {
                auth_token: "abc123".to_owned(),
            },
            ServerMessage::PairRejected {
                error: "invalid pairing PIN".to_owned(),
            },
            ServerMessage::AuthAccepted,
            ServerMessage::AuthRejected {
                error: "invalid authentication token".to_owned(),
            },
            ServerMessage::PcStatus(PcStatusSnapshot {
                presence: PcPresenceState::Stub {
                    game_name: "ELDEN RING".to_owned(),
                    discord_app_id: Some(DiscordAppId("12345".to_owned())),
                    stub_path: "/tmp/stubs/ELDEN RING/Game/eldenring.exe".to_owned(),
                },
                ipc_active_channels: 1,
                detectable_db_count: 15_000,
            }),
            ServerMessage::PcStatus(PcStatusSnapshot {
                presence: PcPresenceState::PausedForSdkIpc {
                    game_name: "Esoteric Ebb".to_owned(),
                    discord_app_id: DiscordAppId("1428172026623037490".to_owned()),
                },
                ipc_active_channels: 1,
                detectable_db_count: 15_000,
            }),
            ServerMessage::Pong,
        ];
        for status in messages {
            let json = serde_json::to_vec(&status).expect("serialize server msg");
            let back: ServerMessage =
                serde_json::from_slice(&json).expect("deserialize server msg");
            assert_eq!(back, status);
        }
    }
}
