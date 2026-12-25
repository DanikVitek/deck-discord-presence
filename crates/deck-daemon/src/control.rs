use core::fmt;

use deck_discord_protocol::AuthToken;
use serde::ser::SerializeMap;
use serde::{
    Deserialize,
    Serialize,
    Serializer,
};
use serde_json::{
    Map,
    Value,
};

/// Partial configuration update accepted by `update_config`.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct ConfigPatch {
    pub enabled: Option<bool>,
    pub stub_relay_enabled: Option<bool>,
    pub ipc_tunnel_enabled: Option<bool>,
    pub proton_auto_bridge: Option<bool>,
    pub poll_interval_ms: Option<u64>,
    pub ipc_bridge_port: Option<u16>,
    pub device_name: Option<String>,
}

/// Parameters accepted by `pair_pc`.
#[derive(Clone, Deserialize)]
pub struct PairParams {
    pub host: String,
    pub port: u16,
    pub pin: String,
}

impl fmt::Debug for PairParams {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PairParams")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("pin", &"[redacted]")
            .finish()
    }
}

/// Parameters accepted by `connect_manual`.
#[derive(Debug, Clone, Deserialize)]
pub struct ManualConnectParams {
    pub host: String,
    pub port: u16,
    pub token: AuthToken,
}

/// Typed NDJSON RPC method decoded from Decky `main.py`.
#[derive(Debug, Clone)]
pub enum RpcCall {
    GetState,
    DiscoverPcs,
    PairPc(PairParams),
    ConnectManual(ManualConnectParams),
    UnpairPc,
    UpdateConfig(ConfigPatch),
    RefreshPcDb,
    GetLaunchOptionCmd,
    Shutdown,
}

/// Incoming newline-delimited JSON-RPC request from Decky `main.py`.
#[derive(Debug, Clone)]
pub struct RpcRequest {
    pub id: u64,
    pub call: RpcCall,
}

/// Error returned when decoding an NDJSON [`RpcRequest`] line fails.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RpcParseError {
    /// Request identifier extracted prior to the parse failure, if present.
    pub id: Option<u64>,
    /// Human-readable parse error description.
    pub message: String,
}

impl RpcParseError {
    fn new(id: Option<u64>, message: impl Into<String>) -> Self {
        Self {
            id,
            message: message.into(),
        }
    }
}

impl fmt::Display for RpcParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl core::error::Error for RpcParseError {}

/// Parses a raw NDJSON line into a typed [`RpcRequest`].
///
/// On error, populates [`RpcParseError::id`] whenever the line contained a valid numeric `id` so
/// the caller can respond immediately instead of timing out the supervisor.
pub fn parse_rpc_request(line: &str) -> Result<RpcRequest, RpcParseError> {
    let value: Value =
        serde_json::from_str(line).map_err(|err| RpcParseError::new(None, err.to_string()))?;
    let obj = value
        .as_object()
        .ok_or_else(|| RpcParseError::new(None, "RPC request must be a JSON object"))?;
    let id = obj
        .get("id")
        .and_then(Value::as_u64)
        .ok_or_else(|| RpcParseError::new(None, "RPC request missing numeric `id`"))?;
    let method = obj
        .get("method")
        .and_then(Value::as_str)
        .ok_or_else(|| RpcParseError::new(Some(id), "RPC request missing string `method`"))?;
    let params = obj
        .get("params")
        .cloned()
        .unwrap_or_else(|| Value::Object(Map::new()));

    let call = match method {
        "get_state" => RpcCall::GetState,
        "discover_pcs" => RpcCall::DiscoverPcs,
        "pair_pc" => RpcCall::PairPc(
            serde_json::from_value(params)
                .map_err(|err| RpcParseError::new(Some(id), err.to_string()))?,
        ),
        "connect_manual" => RpcCall::ConnectManual(
            serde_json::from_value(params)
                .map_err(|err| RpcParseError::new(Some(id), err.to_string()))?,
        ),
        "unpair_pc" => RpcCall::UnpairPc,
        "update_config" => RpcCall::UpdateConfig(
            serde_json::from_value(params)
                .map_err(|err| RpcParseError::new(Some(id), err.to_string()))?,
        ),
        "refresh_pc_db" => RpcCall::RefreshPcDb,
        "get_launch_option_cmd" => RpcCall::GetLaunchOptionCmd,
        "shutdown" => RpcCall::Shutdown,
        other => {
            return Err(RpcParseError::new(
                Some(id),
                format!("unknown method `{other}`"),
            ));
        }
    };

    Ok(RpcRequest { id, call })
}

/// Outgoing newline-delimited JSON-RPC response or unsolicited event.
#[derive(Debug, Clone)]
pub enum RpcOutbound {
    Ok { id: u64, result: Value },
    Err { id: u64, error: String },
    Event { event: &'static str, payload: Value },
}

impl RpcOutbound {
    /// Constructs a successful response envelope.
    #[must_use]
    pub const fn ok(id: u64, result: Value) -> Self {
        Self::Ok { id, result }
    }

    /// Constructs an error response envelope.
    #[must_use]
    pub const fn err(id: u64, error: String) -> Self {
        Self::Err { id, error }
    }

    /// Constructs an unsolicited `state_changed` event envelope.
    #[must_use]
    pub const fn state_changed(payload: Value) -> Self {
        Self::Event {
            event: "state_changed",
            payload,
        }
    }
}

impl Serialize for RpcOutbound {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Ok { id, result } => {
                let mut map = serializer.serialize_map(Some(3))?;
                map.serialize_entry("id", id)?;
                map.serialize_entry("ok", &true)?;
                map.serialize_entry("result", result)?;
                map.end()
            }
            Self::Err { id, error } => {
                let mut map = serializer.serialize_map(Some(3))?;
                map.serialize_entry("id", id)?;
                map.serialize_entry("ok", &false)?;
                map.serialize_entry("error", error)?;
                map.end()
            }
            Self::Event { event, payload } => {
                let mut map = serializer.serialize_map(Some(2))?;
                map.serialize_entry("event", event)?;
                map.serialize_entry("payload", payload)?;
                map.end()
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn parses_all_rpc_methods_with_and_without_params() {
        let cases = [
            r#"{"id":1,"method":"get_state","params":{}}"#,
            r#"{"id":2,"method":"get_state"}"#,
            r#"{"id":3,"method":"discover_pcs","params":{}}"#,
            r#"{"id":4,"method":"pair_pc","params":{"host":"10.0.0.2","port":48721,"pin":"123456"}}"#,
            r#"{"id":5,"method":"connect_manual","params":{"host":"10.0.0.2","port":48721,"token":"abc"}}"#,
            r#"{"id":6,"method":"unpair_pc","params":{}}"#,
            r#"{"id":7,"method":"update_config","params":{"enabled":false}}"#,
            r#"{"id":8,"method":"refresh_pc_db"}"#,
            r#"{"id":9,"method":"get_launch_option_cmd","params":{}}"#,
            r#"{"id":10,"method":"shutdown","params":{}}"#,
        ];

        for (idx, raw) in cases.iter().enumerate() {
            let req = parse_rpc_request(raw).expect("valid rpc request");
            assert_eq!(req.id, u64::try_from(idx + 1).expect("index fits u64"));
        }
    }

    #[test]
    fn reports_id_on_malformed_method_or_params() {
        let err = parse_rpc_request(r#"{"id":42,"method":"unknown","params":{}}"#)
            .expect_err("unknown method");
        assert_eq!(err.id, Some(42));
        assert!(err.message.contains("unknown"));

        let err = parse_rpc_request(r#"{"id":43,"method":"pair_pc","params":{"host":"10.0.0.2"}}"#)
            .expect_err("missing params");
        assert_eq!(err.id, Some(43));

        let err = parse_rpc_request("not json").expect_err("invalid json");
        assert_eq!(err.id, None);
    }

    #[test]
    fn serializes_outbound_envelopes_matching_ndjson_schema() {
        let ok = serde_json::to_value(RpcOutbound::ok(1, json!({"a": 1}))).expect("ok json");
        assert_eq!(ok, json!({"id": 1, "ok": true, "result": {"a": 1}}));

        let err = serde_json::to_value(RpcOutbound::err(2, "boom".to_owned())).expect("err json");
        assert_eq!(err, json!({"id": 2, "ok": false, "error": "boom"}));

        let evt = serde_json::to_value(RpcOutbound::state_changed(json!({"connected": true})))
            .expect("evt json");
        assert_eq!(
            evt,
            json!({"event": "state_changed", "payload": {"connected": true}})
        );
    }
}
