use ccxt_flux_core::{
    AdapterDescriptor, AdapterError, AsyncMarketDataEngine, BTreeOrderBookProjector,
    ChannelCapability, ExchangeCapabilities, GapRecoveryPolicy, HeartbeatPolicy,
    HttpOrderBookSnapshotClient, HydrationConfig, HydrationMode, HydrationPolicyProvider, Kline,
    Liquidation, ManagedOrderBookStream, MarketEvent, MarketType, OrderBook, OrderBookHydrator,
    OrderBookLevel, PublicMarketDataAdapter, ReconnectPolicy, SequencingMode, SnapshotSource,
    StreamChannel, StreamSubscription, SubscriptionRequest, Ticker, TokioWebSocketConnection,
    Trade, WebSocketConfig, WebSocketEndpoint,
};
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::Value;
use std::{cmp::Ordering, collections::BTreeSet, str::FromStr};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BybitMarketCategory {
    Spot,
    Linear,
    Inverse,
    Option,
}

impl BybitMarketCategory {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Spot => "spot",
            Self::Linear => "linear",
            Self::Inverse => "inverse",
            Self::Option => "option",
        }
    }

    pub fn websocket_url(self, testnet: bool) -> &'static str {
        match (self, testnet) {
            (Self::Spot, false) => "wss://stream.bybit.com/v5/public/spot",
            (Self::Linear, false) => "wss://stream.bybit.com/v5/public/linear",
            (Self::Inverse, false) => "wss://stream.bybit.com/v5/public/inverse",
            (Self::Option, false) => "wss://stream.bybit.com/v5/public/option",
            (Self::Spot, true) => "wss://stream-testnet.bybit.com/v5/public/spot",
            (Self::Linear, true) => "wss://stream-testnet.bybit.com/v5/public/linear",
            (Self::Inverse, true) => "wss://stream-testnet.bybit.com/v5/public/inverse",
            (Self::Option, true) => "wss://stream-testnet.bybit.com/v5/public/option",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BybitAdapter {
    category: BybitMarketCategory,
    testnet: bool,
}

type BybitSnapshotParser = fn(&str, &str) -> Result<OrderBook, AdapterError>;
pub type BybitEngine = AsyncMarketDataEngine<
    BybitAdapter,
    TokioWebSocketConnection,
    HttpOrderBookSnapshotClient<BybitSnapshotParser>,
>;

impl BybitAdapter {
    pub fn new(category: BybitMarketCategory, testnet: bool) -> Self {
        Self { category, testnet }
    }

    pub fn category(&self) -> BybitMarketCategory {
        self.category
    }

    pub fn testnet(&self) -> bool {
        self.testnet
    }

    pub fn websocket_url(&self) -> &'static str {
        self.category.websocket_url(self.testnet)
    }

    pub fn rest_base_url(&self) -> &'static str {
        if self.testnet {
            "https://api-testnet.bybit.com"
        } else {
            "https://api.bybit.com"
        }
    }

    pub fn market_type(&self) -> MarketType {
        match self.category {
            BybitMarketCategory::Spot => MarketType::Spot,
            BybitMarketCategory::Linear => MarketType::PerpetualLinear,
            BybitMarketCategory::Inverse => MarketType::PerpetualInverse,
            BybitMarketCategory::Option => MarketType::Option,
        }
    }

    pub fn order_book_subscription(
        &self,
        symbol: impl Into<String>,
        depth: u16,
    ) -> StreamSubscription {
        StreamSubscription::order_book(symbol, depth).with_market_type(self.market_type())
    }

    pub fn snapshot_client(&self) -> HttpOrderBookSnapshotClient<BybitSnapshotParser> {
        HttpOrderBookSnapshotClient::new(
            self.rest_base_url(),
            parse_bybit_orderbook_snapshot as BybitSnapshotParser,
        )
    }

    pub fn into_engine(self) -> BybitEngine {
        let snapshot_client = self.snapshot_client();
        let connection = TokioWebSocketConnection::new();
        AsyncMarketDataEngine::new(self, connection, snapshot_client)
    }

    pub fn subscribe_order_book(
        self,
        symbol: impl Into<String>,
        depth: u16,
    ) -> ManagedOrderBookStream {
        let subscription = self.order_book_subscription(symbol, depth);
        self.into_engine().managed_order_book_stream(
            subscription,
            default_order_book_hydrator,
            ReconnectPolicy::default(),
        )
    }

    pub fn parse_orderbook_snapshot_response(body: &str) -> Result<OrderBook, AdapterError> {
        let envelope: BybitRestOrderBookEnvelope = serde_json::from_str(body)
            .map_err(|err| AdapterError::InvalidMessage(err.to_string()))?;

        if envelope.ret_code != 0 {
            return Err(AdapterError::Transport(format!(
                "bybit snapshot returned error {}: {}",
                envelope.ret_code, envelope.ret_msg
            )));
        }

        let data = envelope.result;
        let update_id = required_u64("snapshot update id", data.update_id)?;
        let sequence = required_u64("snapshot sequence", data.sequence)?;
        Ok(OrderBook {
            exchange: "bybit".to_string(),
            symbol: data.symbol,
            timestamp_ms: data.matching_engine_ts.unwrap_or(data.timestamp_ms),
            nonce: Some(update_id),
            sequence: Some(sequence),
            bids: parse_book_levels("bids", data.bids, BookLevelMode::SnapshotBids)?,
            asks: parse_book_levels("asks", data.asks, BookLevelMode::SnapshotAsks)?,
        })
    }

    fn topic_for_subscription(
        &self,
        subscription: &StreamSubscription,
    ) -> Result<String, AdapterError> {
        self.ensure_market_compatibility(subscription)?;

        match subscription.channel {
            StreamChannel::Trade => Ok(format!(
                "publicTrade.{}",
                subscription.market.exchange_symbol
            )),
            StreamChannel::Ticker => Ok(format!("tickers.{}", subscription.market.exchange_symbol)),
            StreamChannel::Kline { ref interval } => Ok(format!(
                "kline.{interval}.{}",
                subscription.market.exchange_symbol
            )),
            StreamChannel::AllLiquidation => Ok(format!(
                "allLiquidation.{}",
                subscription.market.exchange_symbol
            )),
            StreamChannel::OrderBook { depth } => Ok(format!(
                "orderbook.{depth}.{}",
                subscription.market.exchange_symbol
            )),
        }
    }

    fn ensure_market_compatibility(
        &self,
        subscription: &StreamSubscription,
    ) -> Result<(), AdapterError> {
        if let Some(market_type) = subscription.market.market_type {
            let compatible = matches!(
                (self.category, market_type),
                (BybitMarketCategory::Spot, MarketType::Spot)
                    | (BybitMarketCategory::Linear, MarketType::PerpetualLinear)
                    | (BybitMarketCategory::Linear, MarketType::FutureLinear)
                    | (BybitMarketCategory::Inverse, MarketType::PerpetualInverse)
                    | (BybitMarketCategory::Inverse, MarketType::FutureInverse)
                    | (BybitMarketCategory::Option, MarketType::Option)
            );

            if !compatible {
                return Err(AdapterError::UnsupportedMarketType(format!(
                    "{market_type:?} is incompatible with Bybit category {}",
                    self.category.as_str()
                )));
            }
        }

        Ok(())
    }

    fn parse_trade_message(
        &self,
        topic: &str,
        message: &str,
    ) -> Result<Vec<MarketEvent>, AdapterError> {
        let envelope: BybitTradeEnvelope = serde_json::from_str(message)
            .map_err(|err| AdapterError::InvalidMessage(err.to_string()))?;
        let expected_symbol = parse_topic_symbol(topic, "publicTrade.")?;

        envelope
            .data
            .into_iter()
            .map(|trade| {
                ensure_symbol_matches(expected_symbol, &trade.symbol)?;
                Ok(MarketEvent::Trade(Trade {
                    exchange: self.exchange_id().to_string(),
                    symbol: trade.symbol,
                    trade_id: trade.trade_id,
                    timestamp_ms: trade.timestamp_ms,
                    side: trade.side,
                    price: parse_positive_decimal("trade price", &trade.price)?,
                    amount: parse_positive_decimal("trade amount", &trade.amount)?,
                }))
            })
            .collect()
    }

    fn parse_ticker_message(
        &self,
        topic: &str,
        message: &str,
    ) -> Result<Vec<MarketEvent>, AdapterError> {
        let envelope: BybitTickerEnvelope = serde_json::from_str(message)
            .map_err(|err| AdapterError::InvalidMessage(err.to_string()))?;
        let data = envelope.data;
        let expected_symbol = parse_topic_symbol(topic, "tickers.")?;
        ensure_symbol_matches(expected_symbol, &data.symbol)?;

        let bid = data
            .bid1_price
            .or(data.bid_price)
            .map(|value| parse_positive_decimal("ticker bid", &value))
            .transpose()?;
        let ask = data
            .ask1_price
            .or(data.ask_price)
            .map(|value| parse_positive_decimal("ticker ask", &value))
            .transpose()?;
        let last = data
            .last_price
            .map(|value| parse_positive_decimal("ticker last", &value))
            .transpose()?;
        let base_volume = data
            .volume_24h
            .map(|value| parse_non_negative_decimal("ticker base volume", &value))
            .transpose()?;
        let quote_volume = data
            .turnover_24h
            .map(|value| parse_non_negative_decimal("ticker quote volume", &value))
            .transpose()?;

        Ok(vec![MarketEvent::Ticker(Ticker {
            exchange: self.exchange_id().to_string(),
            symbol: data.symbol,
            timestamp_ms: envelope.ts,
            bid,
            ask,
            last,
            base_volume,
            quote_volume,
        })])
    }

    fn parse_orderbook_message(
        &self,
        topic: &str,
        message: &str,
    ) -> Result<Vec<MarketEvent>, AdapterError> {
        let envelope: BybitOrderBookEnvelope = serde_json::from_str(message)
            .map_err(|err| AdapterError::InvalidMessage(err.to_string()))?;
        let data = envelope.data;
        let update_id = required_u64("orderbook update id", data.update_id)?;
        let sequence = required_u64("orderbook sequence", data.sequence)?;
        let topic = parse_orderbook_topic(topic)?;

        ensure_symbol_matches(topic.symbol, &data.symbol)?;

        let level_mode = match envelope.kind.as_str() {
            "snapshot" => {
                if topic.depth == 1 {
                    BookLevelMode::SnapshotLevelOne
                } else {
                    BookLevelMode::SnapshotBidsAsks
                }
            }
            "delta" if update_id == 1 => BookLevelMode::SnapshotBidsAsks,
            "delta" => BookLevelMode::Delta,
            other => {
                return Err(AdapterError::InvalidMessage(format!(
                    "unsupported orderbook message type: {other}"
                )));
            }
        };

        if topic.depth == 1 && envelope.kind != "snapshot" {
            return Err(AdapterError::InvalidMessage(
                "Bybit level 1 orderbook stream must emit snapshot messages".to_string(),
            ));
        }

        let order_book = OrderBook {
            exchange: self.exchange_id().to_string(),
            symbol: data.symbol,
            timestamp_ms: data.matching_engine_ts.unwrap_or(envelope.ts),
            nonce: Some(update_id),
            sequence: Some(sequence),
            bids: parse_book_levels(
                "bids",
                data.bids,
                match level_mode {
                    BookLevelMode::SnapshotLevelOne | BookLevelMode::SnapshotBidsAsks => {
                        BookLevelMode::SnapshotBids
                    }
                    BookLevelMode::Delta => BookLevelMode::Delta,
                    BookLevelMode::SnapshotAsks | BookLevelMode::SnapshotBids => unreachable!(),
                },
            )?,
            asks: parse_book_levels(
                "asks",
                data.asks,
                match level_mode {
                    BookLevelMode::SnapshotLevelOne | BookLevelMode::SnapshotBidsAsks => {
                        BookLevelMode::SnapshotAsks
                    }
                    BookLevelMode::Delta => BookLevelMode::Delta,
                    BookLevelMode::SnapshotAsks | BookLevelMode::SnapshotBids => unreachable!(),
                },
            )?,
        };

        let event = match envelope.kind.as_str() {
            "snapshot" => MarketEvent::OrderBookSnapshot(order_book),
            "delta" if update_id == 1 => MarketEvent::OrderBookSnapshot(order_book),
            "delta" => MarketEvent::OrderBookDelta(order_book),
            other => {
                return Err(AdapterError::InvalidMessage(format!(
                    "unsupported orderbook message type: {other}"
                )));
            }
        };

        Ok(vec![event])
    }

    fn parse_kline_message(
        &self,
        topic: &str,
        message: &str,
    ) -> Result<Vec<MarketEvent>, AdapterError> {
        let envelope: BybitKlineEnvelope = serde_json::from_str(message)
            .map_err(|err| AdapterError::InvalidMessage(err.to_string()))?;
        let topic = parse_kline_topic(topic)?;

        envelope
            .data
            .into_iter()
            .map(|kline| {
                if kline.interval != topic.interval {
                    return Err(AdapterError::InvalidMessage(format!(
                        "kline interval mismatch: expected {}, got {}",
                        topic.interval, kline.interval
                    )));
                }

                Ok(MarketEvent::Kline(Kline {
                    exchange: self.exchange_id().to_string(),
                    symbol: topic.symbol.to_string(),
                    interval: topic.interval.to_string(),
                    start_ms: kline.start,
                    end_ms: kline.end,
                    timestamp_ms: kline.timestamp,
                    open: parse_positive_decimal("kline open", &kline.open)?,
                    close: parse_positive_decimal("kline close", &kline.close)?,
                    high: parse_positive_decimal("kline high", &kline.high)?,
                    low: parse_positive_decimal("kline low", &kline.low)?,
                    volume: parse_non_negative_decimal("kline volume", &kline.volume)?,
                    turnover: parse_non_negative_decimal("kline turnover", &kline.turnover)?,
                    confirm: kline.confirm,
                }))
            })
            .collect()
    }

    fn parse_all_liquidation_message(
        &self,
        topic: &str,
        message: &str,
    ) -> Result<Vec<MarketEvent>, AdapterError> {
        let envelope: BybitAllLiquidationEnvelope = serde_json::from_str(message)
            .map_err(|err| AdapterError::InvalidMessage(err.to_string()))?;
        let expected_symbol = parse_topic_symbol(topic, "allLiquidation.")?;

        envelope
            .data
            .into_iter()
            .map(|entry| {
                ensure_symbol_matches(expected_symbol, &entry.symbol)?;
                Ok(MarketEvent::Liquidation(Liquidation {
                    exchange: self.exchange_id().to_string(),
                    symbol: entry.symbol,
                    timestamp_ms: entry.timestamp_ms,
                    side: entry.side,
                    size: parse_positive_decimal("liquidation size", &entry.size)?,
                    bankruptcy_price: parse_positive_decimal(
                        "liquidation bankruptcy price",
                        &entry.bankruptcy_price,
                    )?,
                }))
            })
            .collect()
    }
}

pub fn default_order_book_hydrator() -> OrderBookHydrator<BTreeOrderBookProjector> {
    OrderBookHydrator::new(
        HydrationConfig {
            sequencing: SequencingMode::CrossSequence,
            gap_recovery: GapRecoveryPolicy::RefetchSnapshot,
            max_buffered_deltas: 1_024,
            require_strict_increment: false,
        },
        BTreeOrderBookProjector::default(),
    )
}

fn parse_bybit_orderbook_snapshot(path: &str, body: &str) -> Result<OrderBook, AdapterError> {
    let _ = path;
    BybitAdapter::parse_orderbook_snapshot_response(body)
}

impl AdapterDescriptor for BybitAdapter {
    fn exchange_id(&self) -> &'static str {
        "bybit"
    }

    fn capabilities(&self) -> ExchangeCapabilities {
        ExchangeCapabilities {
            public_websocket: true,
            rest_snapshot: true,
            sequencing: SequencingMode::CrossSequence,
            hydration: HydrationMode::RestSnapshotThenWebSocketDelta,
            gap_recovery: GapRecoveryPolicy::RefetchSnapshot,
            channels: vec![
                ChannelCapability {
                    channel: "trade".to_string(),
                    supports_snapshot_messages: true,
                    supports_delta_messages: false,
                },
                ChannelCapability {
                    channel: "ticker".to_string(),
                    supports_snapshot_messages: true,
                    supports_delta_messages: true,
                },
                ChannelCapability {
                    channel: "kline".to_string(),
                    supports_snapshot_messages: true,
                    supports_delta_messages: false,
                },
                ChannelCapability {
                    channel: "allLiquidation".to_string(),
                    supports_snapshot_messages: true,
                    supports_delta_messages: false,
                },
                ChannelCapability {
                    channel: "orderbook".to_string(),
                    supports_snapshot_messages: true,
                    supports_delta_messages: true,
                },
            ],
        }
    }
}

impl PublicMarketDataAdapter for BybitAdapter {
    fn websocket_config(&self) -> WebSocketConfig {
        WebSocketConfig {
            endpoint: WebSocketEndpoint {
                url: self.websocket_url().to_string(),
            },
            heartbeat: HeartbeatPolicy::TextFrame {
                message: "{\"op\":\"ping\"}".to_string(),
                interval_secs: 20,
            },
        }
    }

    fn subscription_request(
        &self,
        subscriptions: &[StreamSubscription],
    ) -> Result<SubscriptionRequest, AdapterError> {
        let args = subscriptions
            .iter()
            .map(|subscription| self.topic_for_subscription(subscription))
            .collect::<Result<Vec<_>, _>>()?;

        Ok(SubscriptionRequest {
            op: "subscribe".to_string(),
            args,
        })
    }

    fn parse_message(&self, message: &str) -> Result<Vec<MarketEvent>, AdapterError> {
        let value: Value = serde_json::from_str(message)
            .map_err(|err| AdapterError::InvalidMessage(err.to_string()))?;

        if is_control_frame(&value) {
            return parse_control_message(&value);
        }

        let topic = value
            .get("topic")
            .and_then(Value::as_str)
            .ok_or_else(|| AdapterError::InvalidMessage("missing topic".to_string()))?;

        if topic.starts_with("publicTrade.") {
            return self.parse_trade_message(topic, message);
        }

        if topic.starts_with("tickers.") {
            return self.parse_ticker_message(topic, message);
        }

        if topic.starts_with("kline.") {
            return self.parse_kline_message(topic, message);
        }

        if topic.starts_with("allLiquidation.") {
            return self.parse_all_liquidation_message(topic, message);
        }

        if topic.starts_with("orderbook.") {
            return self.parse_orderbook_message(topic, message);
        }

        Err(AdapterError::UnsupportedMessage)
    }
}

impl SnapshotSource for BybitAdapter {
    fn supports_snapshot(&self, subscription: &StreamSubscription) -> bool {
        matches!(subscription.channel, StreamChannel::OrderBook { .. })
    }

    fn snapshot_path(
        &self,
        subscription: &StreamSubscription,
    ) -> Result<Option<String>, AdapterError> {
        self.ensure_market_compatibility(subscription)?;

        if let StreamChannel::OrderBook { depth } = subscription.channel {
            return Ok(Some(format!(
                "/v5/market/orderbook?category={}&symbol={}&limit={depth}",
                self.category.as_str(),
                subscription.market.exchange_symbol
            )));
        }

        Ok(None)
    }
}

impl HydrationPolicyProvider for BybitAdapter {
    fn hydration_mode(&self, subscription: &StreamSubscription) -> HydrationMode {
        match subscription.channel {
            StreamChannel::OrderBook { .. } => HydrationMode::RestSnapshotThenWebSocketDelta,
            StreamChannel::Trade
            | StreamChannel::Ticker
            | StreamChannel::Kline { .. }
            | StreamChannel::AllLiquidation => HydrationMode::Stateless,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BookLevelMode {
    SnapshotBidsAsks,
    SnapshotLevelOne,
    SnapshotBids,
    SnapshotAsks,
    Delta,
}

fn parse_book_levels(
    side: &str,
    levels: Vec<[String; 2]>,
    mode: BookLevelMode,
) -> Result<Vec<OrderBookLevel>, AdapterError> {
    let mut parsed = Vec::with_capacity(levels.len());
    let mut seen_prices = BTreeSet::new();

    for [price, amount] in levels {
        let price = parse_positive_decimal(&format!("{side} price"), &price)?;
        let amount = match mode {
            BookLevelMode::Delta => parse_non_negative_decimal(&format!("{side} amount"), &amount)?,
            BookLevelMode::SnapshotBidsAsks
            | BookLevelMode::SnapshotLevelOne
            | BookLevelMode::SnapshotBids
            | BookLevelMode::SnapshotAsks => {
                parse_positive_decimal(&format!("{side} amount"), &amount)?
            }
        };

        if !seen_prices.insert(price) {
            return Err(AdapterError::InvalidMessage(format!(
                "duplicate {side} price level: {price}"
            )));
        }

        parsed.push(OrderBookLevel { price, amount });
    }

    match mode {
        BookLevelMode::SnapshotBids | BookLevelMode::SnapshotLevelOne => {
            ensure_sorted(&parsed, side, Ordering::Greater)?
        }
        BookLevelMode::SnapshotAsks => ensure_sorted(&parsed, side, Ordering::Less)?,
        BookLevelMode::SnapshotBidsAsks | BookLevelMode::Delta => {}
    }

    Ok(parsed)
}

fn parse_decimal(field: &str, value: &str) -> Result<Decimal, AdapterError> {
    Decimal::from_str(value).map_err(|err| {
        AdapterError::InvalidMessage(format!("invalid decimal for {field}: {value}: {err}"))
    })
}

fn parse_positive_decimal(field: &str, value: &str) -> Result<Decimal, AdapterError> {
    let parsed = parse_decimal(field, value)?;
    if parsed <= Decimal::ZERO {
        return Err(AdapterError::InvalidMessage(format!(
            "{field} must be positive: {value}"
        )));
    }
    Ok(parsed)
}

fn parse_non_negative_decimal(field: &str, value: &str) -> Result<Decimal, AdapterError> {
    let parsed = parse_decimal(field, value)?;
    if parsed < Decimal::ZERO {
        return Err(AdapterError::InvalidMessage(format!(
            "{field} must be non-negative: {value}"
        )));
    }
    Ok(parsed)
}

fn required_u64(field: &str, value: Option<u64>) -> Result<u64, AdapterError> {
    value.ok_or_else(|| AdapterError::InvalidMessage(format!("missing {field}")))
}

fn parse_control_message(value: &Value) -> Result<Vec<MarketEvent>, AdapterError> {
    if value.get("topic").is_some() || value.get("type").is_some() {
        return Err(AdapterError::InvalidMessage(
            "Bybit control frame must not include topic or type fields".to_string(),
        ));
    }

    let op = value.get("op").and_then(Value::as_str);
    let success = value.get("success").and_then(Value::as_bool);
    let ret_code = value
        .get("retCode")
        .or_else(|| value.get("ret_code"))
        .and_then(Value::as_i64);
    let message = value
        .get("ret_msg")
        .or_else(|| value.get("retMsg"))
        .and_then(Value::as_str)
        .unwrap_or("unknown control message");

    if matches!(success, Some(false)) || matches!(ret_code, Some(code) if code != 0) {
        let category = if ret_code.is_some_and(is_rate_limit_code)
            || contains_any_ignore_ascii_case(
                message,
                &["frequency protection", "too frequent", "rate limit"],
            ) {
            "rate limit failure"
        } else if ret_code.is_some_and(is_service_restart_code)
            || contains_any_ignore_ascii_case(message, &["restarting", "internal server error"])
        {
            "service restart failure"
        } else if ret_code == Some(10003)
            || contains_any_ignore_ascii_case(message, &["too many sessions"])
        {
            "session saturation failure"
        } else {
            "failure"
        };

        let code_label = ret_code
            .map(|code| format!(" code={code}"))
            .unwrap_or_default();
        let op_label = op.map(|op| format!(" op={op}")).unwrap_or_default();
        return Err(AdapterError::Transport(format!(
            "bybit control {category}:{code_label}{op_label} {message}"
        )));
    }

    if matches!(
        op,
        Some("ping" | "pong" | "subscribe" | "unsubscribe" | "auth")
    ) {
        return Ok(Vec::new());
    }

    Ok(Vec::new())
}

fn is_control_frame(value: &Value) -> bool {
    value.get("op").is_some()
        || value.get("success").is_some()
        || value.get("retCode").is_some()
        || value.get("ret_code").is_some()
}

fn is_rate_limit_code(code: i64) -> bool {
    matches!(code, 10403 | 10429 | 20003)
}

fn is_service_restart_code(code: i64) -> bool {
    matches!(code, 10016 | 10019)
}

fn contains_any_ignore_ascii_case(haystack: &str, needles: &[&str]) -> bool {
    let haystack = haystack.to_ascii_lowercase();
    needles
        .iter()
        .any(|needle| haystack.contains(&needle.to_ascii_lowercase()))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ParsedOrderBookTopic<'a> {
    depth: u16,
    symbol: &'a str,
}

struct ParsedKlineTopic<'a> {
    interval: &'a str,
    symbol: &'a str,
}

fn parse_orderbook_topic(topic: &str) -> Result<ParsedOrderBookTopic<'_>, AdapterError> {
    let mut parts = topic.split('.');
    let root = parts.next();
    let depth = parts.next();
    let symbol = parts.next();

    match (root, depth, symbol) {
        (Some("orderbook"), Some(depth), Some(symbol)) if !symbol.is_empty() => {
            let depth = depth.parse::<u16>().map_err(|err| {
                AdapterError::InvalidMessage(format!(
                    "invalid orderbook topic depth {depth}: {err}"
                ))
            })?;
            Ok(ParsedOrderBookTopic { depth, symbol })
        }
        _ => Err(AdapterError::InvalidMessage(format!(
            "invalid orderbook topic: {topic}"
        ))),
    }
}

fn parse_kline_topic(topic: &str) -> Result<ParsedKlineTopic<'_>, AdapterError> {
    let mut parts = topic.split('.');
    let root = parts.next();
    let interval = parts.next();
    let symbol = parts.next();

    match (root, interval, symbol) {
        (Some("kline"), Some(interval), Some(symbol))
            if !interval.is_empty() && !symbol.is_empty() =>
        {
            Ok(ParsedKlineTopic { interval, symbol })
        }
        _ => Err(AdapterError::InvalidMessage(format!(
            "invalid kline topic: {topic}"
        ))),
    }
}

fn parse_topic_symbol<'a>(topic: &'a str, prefix: &str) -> Result<&'a str, AdapterError> {
    let symbol = topic
        .strip_prefix(prefix)
        .filter(|symbol| !symbol.is_empty())
        .ok_or_else(|| AdapterError::InvalidMessage(format!("invalid topic: {topic}")))?;
    Ok(symbol)
}

fn ensure_symbol_matches(expected: &str, actual: &str) -> Result<(), AdapterError> {
    if expected != actual {
        return Err(AdapterError::InvalidMessage(format!(
            "topic symbol mismatch: expected {expected}, got {actual}"
        )));
    }
    Ok(())
}

fn ensure_sorted(
    levels: &[OrderBookLevel],
    side: &str,
    expected_ordering: Ordering,
) -> Result<(), AdapterError> {
    for window in levels.windows(2) {
        let left = window[0].price;
        let right = window[1].price;
        let is_valid = match expected_ordering {
            Ordering::Greater => left > right,
            Ordering::Less => left < right,
            Ordering::Equal => left == right,
        };

        if !is_valid {
            let direction = match expected_ordering {
                Ordering::Greater => "descending",
                Ordering::Less => "ascending",
                Ordering::Equal => "equal",
            };
            return Err(AdapterError::InvalidMessage(format!(
                "{side} snapshot levels must be strictly {direction}"
            )));
        }
    }

    Ok(())
}

#[derive(Debug, Deserialize)]
struct BybitTradeEnvelope {
    data: Vec<BybitTradeData>,
}

#[derive(Debug, Deserialize)]
struct BybitTradeData {
    #[serde(rename = "T")]
    timestamp_ms: i64,
    #[serde(rename = "s")]
    symbol: String,
    #[serde(rename = "S")]
    side: Option<String>,
    #[serde(rename = "v")]
    amount: String,
    #[serde(rename = "p")]
    price: String,
    #[serde(rename = "i")]
    trade_id: Option<String>,
}

#[derive(Debug, Deserialize)]
struct BybitTickerEnvelope {
    ts: i64,
    data: BybitTickerData,
}

#[derive(Debug, Deserialize)]
struct BybitTickerData {
    symbol: String,
    #[serde(rename = "bid1Price")]
    bid1_price: Option<String>,
    #[serde(rename = "bidPrice")]
    bid_price: Option<String>,
    #[serde(rename = "ask1Price")]
    ask1_price: Option<String>,
    #[serde(rename = "askPrice")]
    ask_price: Option<String>,
    #[serde(rename = "lastPrice")]
    last_price: Option<String>,
    #[serde(rename = "volume24h")]
    volume_24h: Option<String>,
    #[serde(rename = "turnover24h")]
    turnover_24h: Option<String>,
}

#[derive(Debug, Deserialize)]
struct BybitKlineEnvelope {
    data: Vec<BybitKlineData>,
}

#[derive(Debug, Deserialize)]
struct BybitKlineData {
    start: i64,
    end: i64,
    interval: String,
    open: String,
    close: String,
    high: String,
    low: String,
    volume: String,
    turnover: String,
    confirm: bool,
    timestamp: i64,
}

#[derive(Debug, Deserialize)]
struct BybitAllLiquidationEnvelope {
    data: Vec<BybitAllLiquidationData>,
}

#[derive(Debug, Deserialize)]
struct BybitAllLiquidationData {
    #[serde(rename = "T")]
    timestamp_ms: i64,
    #[serde(rename = "s")]
    symbol: String,
    #[serde(rename = "S")]
    side: String,
    #[serde(rename = "v")]
    size: String,
    #[serde(rename = "p")]
    bankruptcy_price: String,
}

#[derive(Debug, Deserialize)]
struct BybitOrderBookEnvelope {
    #[serde(rename = "type")]
    kind: String,
    ts: i64,
    data: BybitOrderBookData,
}

#[derive(Debug, Deserialize)]
struct BybitOrderBookData {
    #[serde(rename = "s")]
    symbol: String,
    #[serde(rename = "b")]
    bids: Vec<[String; 2]>,
    #[serde(rename = "a")]
    asks: Vec<[String; 2]>,
    #[serde(rename = "u")]
    update_id: Option<u64>,
    #[serde(rename = "seq")]
    sequence: Option<u64>,
    #[serde(rename = "cts")]
    matching_engine_ts: Option<i64>,
}

#[derive(Debug, Deserialize)]
struct BybitRestOrderBookEnvelope {
    #[serde(rename = "retCode")]
    ret_code: i64,
    #[serde(rename = "retMsg")]
    ret_msg: String,
    result: BybitRestOrderBookData,
}

#[derive(Debug, Deserialize)]
struct BybitRestOrderBookData {
    #[serde(rename = "s")]
    symbol: String,
    #[serde(rename = "b")]
    bids: Vec<[String; 2]>,
    #[serde(rename = "a")]
    asks: Vec<[String; 2]>,
    #[serde(rename = "ts")]
    timestamp_ms: i64,
    #[serde(rename = "u")]
    update_id: Option<u64>,
    #[serde(rename = "seq")]
    sequence: Option<u64>,
    #[serde(rename = "cts")]
    matching_engine_ts: Option<i64>,
}

#[cfg(test)]
mod tests {
    use super::{BybitAdapter, BybitMarketCategory};
    use ccxt_flux_core::{
        AdapterDescriptor, AdapterError, HeartbeatPolicy, HydrationMode, HydrationPolicyProvider,
        MarketEvent, MarketType, PublicMarketDataAdapter, SequencingMode, SnapshotSource,
        StreamSubscription,
    };
    use rust_decimal::Decimal;

    #[test]
    fn builds_public_topics_for_bybit() {
        let adapter = BybitAdapter::new(BybitMarketCategory::Linear, false);
        let request = adapter
            .subscription_request(&[
                StreamSubscription::trade("BTCUSDT").with_market_type(MarketType::PerpetualLinear),
                StreamSubscription::ticker("BTCUSDT").with_market_type(MarketType::PerpetualLinear),
                StreamSubscription::order_book("BTCUSDT", 50)
                    .with_market_type(MarketType::PerpetualLinear),
            ])
            .expect("request");

        assert_eq!(
            request.args,
            vec![
                "publicTrade.BTCUSDT",
                "tickers.BTCUSDT",
                "orderbook.50.BTCUSDT"
            ]
        );
        assert_eq!(request.op, "subscribe");
        assert_eq!(
            adapter.websocket_url(),
            "wss://stream.bybit.com/v5/public/linear"
        );
    }

    #[test]
    fn parses_trade_messages() {
        let adapter = BybitAdapter::new(BybitMarketCategory::Linear, false);
        let events = adapter
            .parse_message(
                r#"{
                    "topic":"publicTrade.BTCUSDT",
                    "type":"snapshot",
                    "ts":1672304486868,
                    "data":[{
                        "T":1672304486865,
                        "s":"BTCUSDT",
                        "S":"Buy",
                        "v":"0.001",
                        "p":"16578.50",
                        "i":"20f43950-d8dd-5b31-9112-a178eb6023af"
                    }]
                }"#,
            )
            .expect("trade parse");

        assert_eq!(events.len(), 1);
        match &events[0] {
            MarketEvent::Trade(trade) => {
                assert_eq!(trade.exchange, "bybit");
                assert_eq!(trade.symbol, "BTCUSDT");
                assert_eq!(trade.side.as_deref(), Some("Buy"));
                assert_eq!(trade.price, Decimal::from_str_exact("16578.50").unwrap());
                assert_eq!(trade.amount, Decimal::from_str_exact("0.001").unwrap());
            }
            other => panic!("unexpected event: {other:?}"),
        }
    }

    #[test]
    fn parses_ticker_messages() {
        let adapter = BybitAdapter::new(BybitMarketCategory::Linear, false);
        let events = adapter
            .parse_message(
                r#"{
                    "topic":"tickers.BTCUSDT",
                    "type":"snapshot",
                    "data":{
                        "symbol":"BTCUSDT",
                        "lastPrice":"66666.60",
                        "turnover24h":"4936790807.6521",
                        "volume24h":"73191.3870",
                        "bid1Price":"66666.60",
                        "ask1Price":"66666.70"
                    },
                    "cs":9532239429,
                    "ts":1760325052630
                }"#,
            )
            .expect("ticker parse");

        assert_eq!(events.len(), 1);
        match &events[0] {
            MarketEvent::Ticker(ticker) => {
                assert_eq!(ticker.exchange, "bybit");
                assert_eq!(ticker.symbol, "BTCUSDT");
                assert_eq!(
                    ticker.last,
                    Some(Decimal::from_str_exact("66666.60").unwrap())
                );
                assert_eq!(
                    ticker.bid,
                    Some(Decimal::from_str_exact("66666.60").unwrap())
                );
                assert_eq!(
                    ticker.ask,
                    Some(Decimal::from_str_exact("66666.70").unwrap())
                );
            }
            other => panic!("unexpected event: {other:?}"),
        }
    }

    #[test]
    fn parses_orderbook_snapshot_messages() {
        let adapter = BybitAdapter::new(BybitMarketCategory::Spot, false);
        let events = adapter
            .parse_message(
                r#"{
                    "topic":"orderbook.50.BTCUSDT",
                    "type":"snapshot",
                    "ts":1672304484978,
                    "data":{
                        "s":"BTCUSDT",
                        "b":[["16493.50","0.006"]],
                        "a":[["16611.00","0.029"]],
                        "u":18521288,
                        "seq":7961638724,
                        "cts":1672304484976
                    }
                }"#,
            )
            .expect("orderbook parse");

        assert_eq!(events.len(), 1);
        match &events[0] {
            MarketEvent::OrderBookSnapshot(book) => {
                assert_eq!(book.exchange, "bybit");
                assert_eq!(book.timestamp_ms, 1672304484976);
                assert_eq!(book.nonce, Some(18521288));
                assert_eq!(book.sequence, Some(7961638724));
                assert_eq!(book.bids.len(), 1);
                assert_eq!(book.asks.len(), 1);
            }
            other => panic!("unexpected event: {other:?}"),
        }
    }

    #[test]
    fn ignores_subscription_ack_messages() {
        let adapter = BybitAdapter::new(BybitMarketCategory::Spot, true);
        let events = adapter
            .parse_message(r#"{"success":true,"ret_msg":"subscribe","op":"subscribe"}"#)
            .expect("ack parse");

        assert!(events.is_empty());
        assert_eq!(
            adapter.websocket_url(),
            "wss://stream-testnet.bybit.com/v5/public/spot"
        );
    }

    #[test]
    fn exposes_standardized_capabilities_and_snapshot_path() {
        let adapter = BybitAdapter::new(BybitMarketCategory::Spot, false);
        let capabilities = adapter.capabilities();
        let subscription = StreamSubscription::order_book("BTCUSDT", 50);

        assert!(capabilities.public_websocket);
        assert!(capabilities.rest_snapshot);
        assert_eq!(capabilities.sequencing, SequencingMode::CrossSequence);
        assert_eq!(
            adapter.hydration_mode(&subscription),
            HydrationMode::RestSnapshotThenWebSocketDelta
        );
        assert_eq!(
            adapter.snapshot_path(&subscription).unwrap(),
            Some("/v5/market/orderbook?category=spot&symbol=BTCUSDT&limit=50".to_string())
        );
        assert_eq!(adapter.rest_base_url(), "https://api.bybit.com");
        match adapter.websocket_config().heartbeat {
            HeartbeatPolicy::TextFrame {
                message,
                interval_secs,
            } => {
                assert_eq!(message, "{\"op\":\"ping\"}");
                assert_eq!(interval_secs, 20);
            }
            other => panic!("unexpected heartbeat policy: {other:?}"),
        }
    }

    #[test]
    fn parses_rest_orderbook_snapshot_response() {
        let book = BybitAdapter::parse_orderbook_snapshot_response(
            r#"{
                "retCode": 0,
                "retMsg": "OK",
                "result": {
                    "s": "BTCUSDT",
                    "a": [["65557.7", "16.606555"]],
                    "b": [["65485.47", "47.081829"]],
                    "ts": 1716863719031,
                    "u": 230704,
                    "seq": 1432604333,
                    "cts": 1716863718905
                },
                "retExtInfo": {},
                "time": 1716863719382
            }"#,
        )
        .expect("rest snapshot parse");

        assert_eq!(book.exchange, "bybit");
        assert_eq!(book.symbol, "BTCUSDT");
        assert_eq!(book.sequence, Some(1432604333));
        assert_eq!(book.nonce, Some(230704));
        assert_eq!(book.timestamp_ms, 1716863718905);
    }

    #[test]
    fn rejects_control_messages_with_failures() {
        let adapter = BybitAdapter::new(BybitMarketCategory::Spot, false);
        let error = adapter
            .parse_message(r#"{"success":false,"ret_msg":"too many sessions","op":"subscribe"}"#)
            .expect_err("control failure should error");

        match error {
            AdapterError::Transport(message) => assert!(message.contains("too many sessions")),
            other => panic!("unexpected error: {other:?}"),
        }
    }

    #[test]
    fn classifies_rate_limit_and_restart_control_failures() {
        let adapter = BybitAdapter::new(BybitMarketCategory::Spot, false);

        let rate_limit = adapter
            .parse_message(
                r#"{"success":false,"retCode":10429,"retMsg":"System level frequency protection","op":"subscribe"}"#,
            )
            .expect_err("rate limit failure should error");
        match rate_limit {
            AdapterError::Transport(message) => {
                assert!(message.contains("rate limit failure"));
                assert!(message.contains("10429"));
            }
            other => panic!("unexpected error: {other:?}"),
        }

        let restart = adapter
            .parse_message(
                r#"{"retCode":10019,"retMsg":"ws trade service is restarting","op":"subscribe"}"#,
            )
            .expect_err("restart failure should error");
        match restart {
            AdapterError::Transport(message) => {
                assert!(message.contains("service restart failure"));
                assert!(message.contains("10019"));
            }
            other => panic!("unexpected error: {other:?}"),
        }
    }

    #[test]
    fn ignores_pong_acknowledgements() {
        let adapter = BybitAdapter::new(BybitMarketCategory::Spot, false);
        let events = adapter
            .parse_message(r#"{"success":true,"ret_msg":"pong","op":"pong","conn_id":"abc"}"#)
            .expect("pong ack should be ignored");

        assert!(events.is_empty());
    }

    #[test]
    fn rejects_hybrid_control_and_market_data_frames() {
        let adapter = BybitAdapter::new(BybitMarketCategory::Spot, false);
        let error = adapter
            .parse_message(
                r#"{
                    "success": true,
                    "op": "subscribe",
                    "topic": "orderbook.50.BTCUSDT",
                    "type": "snapshot",
                    "data": {"s": "BTCUSDT"}
                }"#,
            )
            .expect_err("hybrid control and market payload should fail");

        match error {
            AdapterError::InvalidMessage(message) => {
                assert!(message.contains("must not include topic or type"))
            }
            other => panic!("unexpected error: {other:?}"),
        }
    }

    #[test]
    fn rejects_orderbook_messages_without_sequence() {
        let adapter = BybitAdapter::new(BybitMarketCategory::Spot, false);
        let error = adapter
            .parse_message(
                r#"{
                    "topic":"orderbook.50.BTCUSDT",
                    "type":"delta",
                    "ts":1672304484978,
                    "data":{
                        "s":"BTCUSDT",
                        "b":[["16493.50","0.006"]],
                        "a":[["16611.00","0.029"]],
                        "u":18521288,
                        "cts":1672304484976
                    }
                }"#,
            )
            .expect_err("missing sequence should fail");

        match error {
            AdapterError::InvalidMessage(message) => {
                assert!(message.contains("missing orderbook sequence"))
            }
            other => panic!("unexpected error: {other:?}"),
        }
    }

    #[test]
    fn rejects_orderbook_messages_without_update_id() {
        let adapter = BybitAdapter::new(BybitMarketCategory::Spot, false);
        let error = adapter
            .parse_message(
                r#"{
                    "topic":"orderbook.50.BTCUSDT",
                    "type":"delta",
                    "ts":1672304484978,
                    "data":{
                        "s":"BTCUSDT",
                        "b":[["16493.50","0.006"]],
                        "a":[["16611.00","0.029"]],
                        "seq":7961638724,
                        "cts":1672304484976
                    }
                }"#,
            )
            .expect_err("missing update id should fail");

        match error {
            AdapterError::InvalidMessage(message) => {
                assert!(message.contains("missing orderbook update id"))
            }
            other => panic!("unexpected error: {other:?}"),
        }
    }

    #[test]
    fn rejects_invalid_orderbook_decimals() {
        let adapter = BybitAdapter::new(BybitMarketCategory::Spot, false);
        let error = adapter
            .parse_message(
                r#"{
                    "topic":"orderbook.50.BTCUSDT",
                    "type":"snapshot",
                    "ts":1672304484978,
                    "data":{
                        "s":"BTCUSDT",
                        "b":[["bad-price","0.006"]],
                        "a":[["16611.00","0.029"]],
                        "u":18521288,
                        "seq":7961638724,
                        "cts":1672304484976
                    }
                }"#,
            )
            .expect_err("invalid decimal should fail");

        match error {
            AdapterError::InvalidMessage(message) => {
                assert!(message.contains("invalid decimal for bids price"))
            }
            other => panic!("unexpected error: {other:?}"),
        }
    }

    #[test]
    fn rejects_rest_snapshot_errors_and_missing_sequence_metadata() {
        let error = BybitAdapter::parse_orderbook_snapshot_response(
            r#"{
                "retCode": 10001,
                "retMsg": "request expired",
                "result": {
                    "s": "BTCUSDT",
                    "a": [],
                    "b": [],
                    "ts": 1716863719031
                }
            }"#,
        )
        .expect_err("non-zero retCode should fail");

        match error {
            AdapterError::Transport(message) => assert!(message.contains("request expired")),
            other => panic!("unexpected error: {other:?}"),
        }

        let missing_sequence = BybitAdapter::parse_orderbook_snapshot_response(
            r#"{
                "retCode": 0,
                "retMsg": "OK",
                "result": {
                    "s": "BTCUSDT",
                    "a": [["65557.7", "16.606555"]],
                    "b": [["65485.47", "47.081829"]],
                    "ts": 1716863719031,
                    "u": 230704,
                    "cts": 1716863718905
                }
            }"#,
        )
        .expect_err("missing sequence should fail");

        match missing_sequence {
            AdapterError::InvalidMessage(message) => {
                assert!(message.contains("missing snapshot sequence"))
            }
            other => panic!("unexpected error: {other:?}"),
        }
    }

    #[test]
    fn reclassifies_restart_delta_as_snapshot() {
        let adapter = BybitAdapter::new(BybitMarketCategory::Spot, false);
        let events = adapter
            .parse_message(
                r#"{
                    "topic":"orderbook.50.BTCUSDT",
                    "type":"delta",
                    "ts":1672304484978,
                    "data":{
                        "s":"BTCUSDT",
                        "b":[["16493.50","0.006"]],
                        "a":[["16611.00","0.029"]],
                        "u":1,
                        "seq":7961638724,
                        "cts":1672304484976
                    }
                }"#,
            )
            .expect("restart snapshot should parse");

        assert_eq!(events.len(), 1);
        match &events[0] {
            MarketEvent::OrderBookSnapshot(book) => {
                assert_eq!(book.nonce, Some(1));
                assert_eq!(book.sequence, Some(7961638724));
            }
            other => panic!("unexpected event: {other:?}"),
        }
    }

    #[test]
    fn rejects_level_one_delta_messages() {
        let adapter = BybitAdapter::new(BybitMarketCategory::Spot, false);
        let error = adapter
            .parse_message(
                r#"{
                    "topic":"orderbook.1.BTCUSDT",
                    "type":"delta",
                    "ts":1672304484978,
                    "data":{
                        "s":"BTCUSDT",
                        "b":[["16493.50","0.006"]],
                        "a":[["16611.00","0.029"]],
                        "u":18521288,
                        "seq":7961638724,
                        "cts":1672304484976
                    }
                }"#,
            )
            .expect_err("level one delta should be rejected");

        match error {
            AdapterError::InvalidMessage(message) => {
                assert!(message.contains("level 1 orderbook stream"))
            }
            other => panic!("unexpected error: {other:?}"),
        }
    }
}
