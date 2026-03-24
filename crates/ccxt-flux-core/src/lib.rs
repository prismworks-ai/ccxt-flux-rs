pub mod adapter;
pub mod capability;
pub mod hydration;
pub mod market;
pub mod model;
pub mod observability;
pub mod payload;
pub mod prelude;
pub mod runtime;
pub mod state;
pub mod transport;

pub use adapter::{
    AdapterDescriptor, AdapterError, ExchangeAdapter, HydrationPolicyProvider, OrderBookProjector,
    PublicMarketDataAdapter, SnapshotSource, StreamChannel, StreamSubscription,
};
pub use capability::{
    ChannelCapability, ExchangeCapabilities, GapRecoveryPolicy, HydrationMode, SequencingMode,
};
pub use hydration::{
    BTreeOrderBookProjector, HydrationConfig, HydrationDecision, HydrationOutcome,
    OrderBookHydrator,
};
pub use market::{MarketRef, MarketType};
pub use model::{Kline, Liquidation, MarketEvent, OrderBook, OrderBookLevel, Ticker, Trade};
pub use payload::{CapturedPayload, JsonlPayloadCapture, PayloadSource};
pub use runtime::{
    AsyncMarketDataEngine, EngineHealth, EnginePhase, HttpOrderBookSnapshotClient,
    ManagedOrderBookEvent, ManagedOrderBookStream, ManagedOrderBookUpdate, OrderBookBootstrap,
    PublicStreamConnection, ReconnectPolicy, ReconnectState, RecoveryMode, SnapshotClient,
    TokioWebSocketConnection,
};
pub use state::{BookSyncState, SequenceWindow, SyncStatus};
pub use transport::{HeartbeatPolicy, SubscriptionRequest, WebSocketConfig, WebSocketEndpoint};
