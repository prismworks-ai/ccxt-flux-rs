use ccxt_flux_core::{
    BookSyncState, EngineHealth, EnginePhase, HydrationDecision, Kline, Liquidation, MarketType,
    OrderBook, Ticker, Trade,
};
use serde::Serialize;

pub const SCHEMA_VERSION: &str = "v1alpha1";

#[derive(Debug, Clone, Serialize)]
pub struct StreamDescriptor {
    pub id: String,
    pub exchange: String,
    pub channel: String,
    pub symbol: String,
    pub channel_parameter: Option<String>,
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
    #[serde(flatten)]
    pub book: OrderBook,
}

#[derive(Debug, Clone, Serialize)]
pub struct TradeEnvelope {
    pub schema_version: &'static str,
    pub event: String,
    pub recovery_mode: String,
    pub emitted_at_ms: u64,
    pub stream: StreamDescriptor,
    pub engine: EngineHealth,
    #[serde(flatten)]
    pub trade: Trade,
}

#[derive(Debug, Clone, Serialize)]
pub struct TickerEnvelope {
    pub schema_version: &'static str,
    pub event: String,
    pub recovery_mode: String,
    pub emitted_at_ms: u64,
    pub stream: StreamDescriptor,
    pub engine: EngineHealth,
    #[serde(flatten)]
    pub ticker: Ticker,
}

#[derive(Debug, Clone, Serialize)]
pub struct KlineEnvelope {
    pub schema_version: &'static str,
    pub event: String,
    pub recovery_mode: String,
    pub emitted_at_ms: u64,
    pub stream: StreamDescriptor,
    pub engine: EngineHealth,
    #[serde(flatten)]
    pub kline: Kline,
}

#[derive(Debug, Clone, Serialize)]
pub struct LiquidationEnvelope {
    pub schema_version: &'static str,
    pub event: String,
    pub recovery_mode: String,
    pub emitted_at_ms: u64,
    pub stream: StreamDescriptor,
    pub engine: EngineHealth,
    #[serde(flatten)]
    pub liquidation: Liquidation,
}

#[derive(Debug, Clone, Serialize)]
#[serde(untagged)]
pub enum StreamEnvelope {
    OrderBook(OrderBookEnvelope),
    Trade(TradeEnvelope),
    Ticker(TickerEnvelope),
    Kline(KlineEnvelope),
    Liquidation(LiquidationEnvelope),
}

#[derive(Debug, Clone, Serialize)]
pub struct HeartbeatEvent {
    pub schema_version: &'static str,
    pub event: &'static str,
    pub emitted_at_ms: u64,
    pub stream: StreamDescriptor,
}

#[derive(Debug, Clone, Serialize)]
pub struct WarningEvent {
    pub schema_version: &'static str,
    pub event: &'static str,
    pub skipped: u64,
    pub message: &'static str,
}

impl StreamEnvelope {
    pub fn event_name(&self) -> &str {
        match self {
            Self::OrderBook(envelope) => &envelope.event,
            Self::Trade(envelope) => &envelope.event,
            Self::Ticker(envelope) => &envelope.event,
            Self::Kline(envelope) => &envelope.event,
            Self::Liquidation(envelope) => &envelope.event,
        }
    }

    pub fn stream(&self) -> &StreamDescriptor {
        match self {
            Self::OrderBook(envelope) => &envelope.stream,
            Self::Trade(envelope) => &envelope.stream,
            Self::Ticker(envelope) => &envelope.stream,
            Self::Kline(envelope) => &envelope.stream,
            Self::Liquidation(envelope) => &envelope.stream,
        }
    }

    pub fn engine(&self) -> &EngineHealth {
        match self {
            Self::OrderBook(envelope) => &envelope.engine,
            Self::Trade(envelope) => &envelope.engine,
            Self::Ticker(envelope) => &envelope.engine,
            Self::Kline(envelope) => &envelope.engine,
            Self::Liquidation(envelope) => &envelope.engine,
        }
    }

    pub fn latest_sync(&self) -> Option<BookSyncState> {
        match self {
            Self::OrderBook(envelope) => Some(envelope.sync.clone()),
            Self::Trade(_) | Self::Ticker(_) | Self::Kline(_) | Self::Liquidation(_) => None,
        }
    }

    pub fn latest_sequence(&self) -> Option<u64> {
        match self {
            Self::OrderBook(envelope) => envelope.book.sequence,
            Self::Trade(_) | Self::Ticker(_) | Self::Kline(_) | Self::Liquidation(_) => None,
        }
    }

    pub fn latest_nonce(&self) -> Option<u64> {
        match self {
            Self::OrderBook(envelope) => envelope.book.nonce,
            Self::Trade(_) | Self::Ticker(_) | Self::Kline(_) | Self::Liquidation(_) => None,
        }
    }

    pub fn ready(&self) -> bool {
        match self {
            Self::OrderBook(envelope) => envelope.sync.status == ccxt_flux_core::SyncStatus::Live,
            Self::Trade(envelope) => envelope.engine.phase == EnginePhase::Live,
            Self::Ticker(envelope) => envelope.engine.phase == EnginePhase::Live,
            Self::Kline(envelope) => envelope.engine.phase == EnginePhase::Live,
            Self::Liquidation(envelope) => envelope.engine.phase == EnginePhase::Live,
        }
    }

    pub fn as_order_book(&self) -> Option<&OrderBookEnvelope> {
        match self {
            Self::OrderBook(envelope) => Some(envelope),
            Self::Trade(_) | Self::Ticker(_) | Self::Kline(_) | Self::Liquidation(_) => None,
        }
    }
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
