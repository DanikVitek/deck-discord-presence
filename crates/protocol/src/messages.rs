//! JSON control messages exchanged between the Steam Deck and PC daemons.

use core::fmt;

use serde::{
    Deserialize,
    Serialize,
};

use crate::types::{
    AuthToken,
    GameInfo,
    OsKind,
    PcStatusSnapshot,
};

/// JSON control messages sent from the Steam Deck daemon to the PC daemon.
///
/// [`fmt::Debug`] redacts pairing PINs and HMAC authentication responses.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ClientMessage {
    /// Requests a long-lived [`AuthToken`] using the temporary 6-digit PIN.
    PairRequest {
        /// 6-digit pairing PIN entered by the user.
        pin: String,
        /// Friendly name identifying the Steam Deck device.
        device_name: String,
    },
    /// Responds to the server's random challenge nonce with HMAC-SHA256.
    AuthResponse {
        /// Friendly name identifying the Steam Deck device.
        device_name: String,
        /// Hex-encoded HMAC-SHA256 digest of the handshake nonce.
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

impl fmt::Debug for ClientMessage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::PairRequest { device_name, .. } => f
                .debug_struct("PairRequest")
                .field("pin", &"[redacted]")
                .field("device_name", device_name)
                .finish(),
            Self::AuthResponse { device_name, .. } => f
                .debug_struct("AuthResponse")
                .field("device_name", device_name)
                .field("response_hmac_hex", &"[redacted]")
                .finish(),
            Self::GameStarted(game) => f.debug_tuple("GameStarted").field(game).finish(),
            Self::GameHeartbeat(game) => f.debug_tuple("GameHeartbeat").field(game).finish(),
            Self::GameStopped => f.write_str("GameStopped"),
            Self::RefreshDetectableDb => f.write_str("RefreshDetectableDb"),
            Self::Ping => f.write_str("Ping"),
        }
    }
}

/// JSON control messages sent from the PC daemon to the Steam Deck daemon.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ServerMessage {
    /// Initial handshake greeting sent immediately after TCP connect.
    Hello {
        /// Wire protocol version supported by the PC daemon.
        protocol_version: u16,
        /// Stable PC daemon identifier.
        pc_id: String,
        /// Display hostname of the PC.
        pc_hostname: String,
        /// Operating system of the PC.
        pc_os: OsKind,
        /// Hex-encoded challenge nonce for HMAC authentication.
        nonce_hex: String,
        /// Whether a temporary pairing window is currently open.
        pairing_open: bool,
    },
    /// Pairing succeeded and issued a long-lived [`AuthToken`].
    PairAccepted {
        /// Issued long-lived authentication token.
        auth_token: AuthToken,
    },
    /// Pairing failed with a human-readable reason.
    PairRejected {
        /// Reason the pairing attempt was rejected.
        error: String,
    },
    /// Challenge-response authentication succeeded.
    AuthAccepted,
    /// Challenge-response authentication failed with a human-readable reason.
    AuthRejected {
        /// Reason authentication failed.
        error: String,
    },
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
    fn debug_redacts_secrets_in_control_messages() {
        let pair_req = ClientMessage::PairRequest {
            pin: "123456".to_owned(),
            device_name: "Deck".to_owned(),
        };
        let rendered = format!("{pair_req:?}");
        assert!(!rendered.contains("123456"));
        assert!(rendered.contains("[redacted]"));

        let auth_resp = ClientMessage::AuthResponse {
            device_name: "Deck".to_owned(),
            response_hmac_hex: "deadbeef".to_owned(),
        };
        let rendered = format!("{auth_resp:?}");
        assert!(!rendered.contains("deadbeef"));
        assert!(rendered.contains("[redacted]"));

        let pair_acc = ServerMessage::PairAccepted {
            auth_token: AuthToken::from("supersecret"),
        };
        let rendered = format!("{pair_acc:?}");
        assert!(!rendered.contains("supersecret"));
        assert!(rendered.contains("[redacted]"));
    }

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
                auth_token: AuthToken::from("abc123"),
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
