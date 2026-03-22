use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum SequencingMode {
    None,
    PerMessageNonce,
    CrossSequence,
    ExchangeDefined,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum HydrationMode {
    Stateless,
    WebSocketSnapshot,
    RestSnapshotThenWebSocketDelta,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum GapRecoveryPolicy {
    Ignore,
    Resubscribe,
    RefetchSnapshot,
    FullReconnect,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChannelCapability {
    pub channel: String,
    pub supports_snapshot_messages: bool,
    pub supports_delta_messages: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExchangeCapabilities {
    pub public_websocket: bool,
    pub rest_snapshot: bool,
    pub sequencing: SequencingMode,
    pub hydration: HydrationMode,
    pub gap_recovery: GapRecoveryPolicy,
    pub channels: Vec<ChannelCapability>,
}
