use serde::{
    Deserialize,
    Serialize,
};

use crate::error::ProtocolError;
use crate::types::OsKind;

/// Magic identifier ensuring discovery packets belong to this relay protocol.
pub const DISCOVERY_MAGIC: &str = "deck-discord-presence/v1";

/// UDP LAN auto-discovery packet exchanged on [`crate::DEFAULT_DISCOVERY_PORT`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum DiscoverPacket {
    /// Broadcast request sent by the Steam Deck looking for PC daemons.
    Probe { magic: String },
    /// Reply sent by a PC daemon describing how to connect and whether pairing is open.
    Announce {
        magic: String,
        pc_id: String,
        hostname: String,
        os: OsKind,
        tcp_port: u16,
        protocol_version: u16,
        pairing_open: bool,
    },
}

impl DiscoverPacket {
    /// Constructs a discovery probe packet with the protocol magic.
    #[must_use]
    pub fn probe() -> Self {
        Self::Probe {
            magic: DISCOVERY_MAGIC.to_owned(),
        }
    }

    /// Serializes the packet to JSON bytes for UDP transmission.
    pub fn encode(&self) -> Result<Vec<u8>, ProtocolError> {
        Ok(serde_json::to_vec(self)?)
    }

    /// Deserializes a JSON UDP datagram and verifies the protocol magic string.
    pub fn decode(bytes: &[u8]) -> Result<Self, ProtocolError> {
        let packet: Self = serde_json::from_slice(bytes)?;
        let magic = match &packet {
            Self::Probe { magic } | Self::Announce { magic, .. } => magic.as_str(),
        };
        if magic != DISCOVERY_MAGIC {
            return Err(ProtocolError::InvalidDiscoveryMagic);
        }
        Ok(packet)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip_probe_and_announce() {
        let probe = DiscoverPacket::probe();
        let encoded = probe.encode().expect("encode probe");
        assert_eq!(
            DiscoverPacket::decode(&encoded).expect("decode probe"),
            probe
        );

        let announce = DiscoverPacket::Announce {
            magic: DISCOVERY_MAGIC.to_owned(),
            pc_id: "pc-123".to_owned(),
            hostname: "workstation".to_owned(),
            os: OsKind::Linux,
            tcp_port: 48721,
            protocol_version: 1,
            pairing_open: true,
        };
        let encoded = announce.encode().expect("encode announce");
        assert_eq!(
            DiscoverPacket::decode(&encoded).expect("decode announce"),
            announce
        );
    }

    #[test]
    fn rejects_wrong_magic() {
        let raw = br#"{"kind":"probe","magic":"wrong"}"#;
        let err = DiscoverPacket::decode(raw).expect_err("wrong magic should fail");
        assert!(matches!(err, ProtocolError::InvalidDiscoveryMagic));
    }
}
