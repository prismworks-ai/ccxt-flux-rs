use crate::{
    capability::{ExchangeCapabilities, HydrationMode},
    market::{MarketRef, MarketType},
    model::{MarketEvent, OrderBook},
    transport::{SubscriptionRequest, WebSocketConfig},
};
use thiserror::Error;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StreamChannel {
    Trade,
    Ticker,
    Kline { interval: String },
    AllLiquidation,
    OrderBook { depth: u16 },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamSubscription {
    pub market: MarketRef,
    pub channel: StreamChannel,
}

impl StreamSubscription {
    pub fn trade(symbol: impl Into<String>) -> Self {
        Self {
            market: MarketRef::spot(symbol),
            channel: StreamChannel::Trade,
        }
    }

    pub fn ticker(symbol: impl Into<String>) -> Self {
        Self {
            market: MarketRef::spot(symbol),
            channel: StreamChannel::Ticker,
        }
    }

    pub fn kline(symbol: impl Into<String>, interval: impl Into<String>) -> Self {
        Self {
            market: MarketRef::spot(symbol),
            channel: StreamChannel::Kline {
                interval: interval.into(),
            },
        }
    }

    pub fn all_liquidation(symbol: impl Into<String>) -> Self {
        Self {
            market: MarketRef::spot(symbol),
            channel: StreamChannel::AllLiquidation,
        }
    }

    pub fn order_book(symbol: impl Into<String>, depth: u16) -> Self {
        Self {
            market: MarketRef::spot(symbol),
            channel: StreamChannel::OrderBook { depth },
        }
    }

    pub fn with_market_type(mut self, market_type: MarketType) -> Self {
        self.market.market_type = Some(market_type);
        self
    }
}

#[derive(Debug, Error)]
pub enum AdapterError {
    #[error("unsupported message format")]
    UnsupportedMessage,
    #[error("unsupported channel: {0}")]
    UnsupportedChannel(String),
    #[error("unsupported market type: {0}")]
    UnsupportedMarketType(String),
    #[error("invalid message: {0}")]
    InvalidMessage(String),
    #[error("invalid configuration: {0}")]
    InvalidConfiguration(String),
    #[error("transport error: {0}")]
    Transport(String),
}

pub trait AdapterDescriptor: Send + Sync {
    fn exchange_id(&self) -> &'static str;
    fn capabilities(&self) -> ExchangeCapabilities;
}

pub trait PublicMarketDataAdapter: Send + Sync {
    fn websocket_config(&self) -> WebSocketConfig;

    fn subscription_request(
        &self,
        subscriptions: &[StreamSubscription],
    ) -> Result<SubscriptionRequest, AdapterError>;

    fn parse_message(&self, message: &str) -> Result<Vec<MarketEvent>, AdapterError>;
}

pub trait SnapshotSource: Send + Sync {
    fn supports_snapshot(&self, subscription: &StreamSubscription) -> bool;

    fn snapshot_path(
        &self,
        subscription: &StreamSubscription,
    ) -> Result<Option<String>, AdapterError>;
}

pub trait HydrationPolicyProvider: Send + Sync {
    fn hydration_mode(&self, subscription: &StreamSubscription) -> HydrationMode;
}

pub trait ExchangeAdapter:
    AdapterDescriptor + PublicMarketDataAdapter + SnapshotSource + HydrationPolicyProvider
{
}

impl<T> ExchangeAdapter for T where
    T: AdapterDescriptor + PublicMarketDataAdapter + SnapshotSource + HydrationPolicyProvider
{
}

pub trait OrderBookProjector: Send + Sync {
    fn apply_snapshot(&mut self, snapshot: &OrderBook);
    fn apply_delta(&mut self, delta: &OrderBook) -> Result<(), AdapterError>;
    fn snapshot(&self, template: &OrderBook) -> OrderBook;
}
