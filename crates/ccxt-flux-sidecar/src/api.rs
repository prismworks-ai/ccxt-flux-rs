use ccxt_flux_core::{BookSyncState, EngineHealth, HydrationDecision, MarketType, OrderBook};
use serde::Serialize;

pub const SCHEMA_VERSION: &str = "v1alpha1";

#[derive(Debug, Clone, Serialize)]
pub struct StreamDescriptor {
    pub id: String,
    pub exchange: String,
    pub channel: String,
    pub symbol: String,
    pub depth: u16,
    pub category: String,
    pub market_type: Option<MarketType>,
    pub testnet: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct OrderBookEnvelope {
    pub schema_version: &'static str,
    pub event: String,
    pub recovery_mode: String,
    pub emitted_at_ms: u64,
    pub stream: StreamDescriptor,
    pub decision: HydrationDecision,
    pub sync: BookSyncState,
    pub engine: EngineHealth,
    pub book: OrderBook,
}

#[derive(Debug, Clone, Serialize)]
pub struct StreamHealthResponse {
    pub schema_version: &'static str,
    pub ready: bool,
    pub stream: StreamDescriptor,
    pub engine: EngineHealth,
    pub latest_sync: Option<BookSyncState>,
    pub latest_sequence: Option<u64>,
    pub latest_nonce: Option<u64>,
}

#[derive(Debug, Serialize)]
pub struct ServiceDescriptorResponse {
    pub schema_version: &'static str,
    pub service: &'static str,
    pub version: &'static str,
    pub streams: Vec<StreamDescriptor>,
    pub routes: ServiceRoutes,
}

#[derive(Debug, Serialize)]
pub struct ServiceRoutes {
    pub health: &'static str,
    pub streams: &'static str,
    pub stream_health: &'static str,
    pub stream_current: &'static str,
    pub stream_sse: &'static str,
}

#[derive(Debug, Serialize)]
pub struct ServiceHealthResponse {
    pub schema_version: &'static str,
    pub service: &'static str,
    pub total_streams: usize,
    pub ready_streams: usize,
    pub streams: Vec<StreamHealthSummary>,
}

#[derive(Debug, Clone, Serialize)]
pub struct StreamHealthSummary {
    pub ready: bool,
    pub stream: StreamDescriptor,
    pub engine: EngineHealth,
    pub latest_sync: Option<BookSyncState>,
    pub latest_sequence: Option<u64>,
    pub latest_nonce: Option<u64>,
}

#[derive(Debug, Serialize)]
pub struct StreamListResponse {
    pub schema_version: &'static str,
    pub streams: Vec<StreamDescriptor>,
}

#[derive(Debug, Serialize)]
pub struct ErrorResponse {
    pub schema_version: &'static str,
    pub error: &'static str,
    pub message: String,
}
