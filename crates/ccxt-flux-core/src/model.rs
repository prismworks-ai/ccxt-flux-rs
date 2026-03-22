use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Ticker {
    pub exchange: String,
    pub symbol: String,
    pub timestamp_ms: i64,
    pub bid: Option<Decimal>,
    pub ask: Option<Decimal>,
    pub last: Option<Decimal>,
    pub base_volume: Option<Decimal>,
    pub quote_volume: Option<Decimal>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Trade {
    pub exchange: String,
    pub symbol: String,
    pub trade_id: Option<String>,
    pub timestamp_ms: i64,
    pub side: Option<String>,
    pub price: Decimal,
    pub amount: Decimal,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct OrderBookLevel {
    pub price: Decimal,
    pub amount: Decimal,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct OrderBook {
    pub exchange: String,
    pub symbol: String,
    pub timestamp_ms: i64,
    pub nonce: Option<u64>,
    pub sequence: Option<u64>,
    pub bids: Vec<OrderBookLevel>,
    pub asks: Vec<OrderBookLevel>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum MarketEvent {
    Ticker(Ticker),
    Trade(Trade),
    OrderBookSnapshot(OrderBook),
    OrderBookDelta(OrderBook),
}
