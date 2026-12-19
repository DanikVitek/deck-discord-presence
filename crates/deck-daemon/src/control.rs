use serde::{
    Deserialize,
    Serialize,
};
use serde_json::Value;

/// Incoming newline-delimited JSON-RPC request from Decky `main.py`.
#[derive(Debug, Clone, Deserialize)]
pub struct RpcRequest {
    pub id: u64,
    pub method: String,
    #[serde(default)]
    pub params: Value,
}

/// Outgoing newline-delimited JSON-RPC response or unsolicited event.
#[derive(Debug, Clone, Serialize)]
#[serde(untagged)]
pub enum RpcOutbound {
    Response {
        id: u64,
        ok: bool,
        #[serde(skip_serializing_if = "Option::is_none")]
        result: Option<Value>,
        #[serde(skip_serializing_if = "Option::is_none")]
        error: Option<String>,
    },
    Event {
        event: &'static str,
        payload: Value,
    },
}

impl RpcOutbound {
    /// Constructs a successful response envelope.
    #[must_use]
    pub fn ok(id: u64, result: Value) -> Self {
        Self::Response {
            id,
            ok: true,
            result: Some(result),
            error: None,
        }
    }

    /// Constructs an error response envelope.
    #[must_use]
    pub fn err(id: u64, error: String) -> Self {
        Self::Response {
            id,
            ok: false,
            result: None,
            error: Some(error),
        }
    }

    /// Constructs an unsolicited `state_changed` event envelope.
    #[must_use]
    pub fn state_changed(payload: Value) -> Self {
        Self::Event {
            event: "state_changed",
            payload,
        }
    }
}
