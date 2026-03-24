use ccxt_flux_adapters::{BybitAdapter, BybitMarketCategory};
use ccxt_flux_core::{
    ChannelCapability, ExchangeCapabilities, GapRecoveryPolicy, HeartbeatPolicy, HydrationMode,
    MarketEvent, MarketType, OrderBook, OrderBookLevel, SequencingMode, StreamSubscription,
    SubscriptionRequest, WebSocketConfig, WebSocketEndpoint,
};
use ccxt_flux_testing::{
    ExpectedAdapterErrorKind, ParseFailureCase, ParseSuccessCase, PublicAdapterConformanceSpec,
    SnapshotExpectation, SubscriptionRequestCase, SubscriptionRequestExpectation,
    assert_public_adapter_conformance,
};
use rust_decimal::Decimal;

#[test]
fn bybit_public_adapter_satisfies_conformance_contract() {
    let adapter = BybitAdapter::new(BybitMarketCategory::Spot, false);

    assert_public_adapter_conformance(
        &adapter,
        PublicAdapterConformanceSpec {
            expected_exchange_id: "bybit",
            expected_capabilities: ExchangeCapabilities {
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
            },
            expected_websocket_config: WebSocketConfig {
                endpoint: WebSocketEndpoint {
                    url: "wss://stream.bybit.com/v5/public/spot".to_string(),
                },
                heartbeat: HeartbeatPolicy::TextFrame {
                    message: "{\"op\":\"ping\"}".to_string(),
                    interval_secs: 20,
                },
            },
            subscription_cases: vec![
                SubscriptionRequestCase {
                    name: "mixed spot subscriptions",
                    subscriptions: vec![
                        StreamSubscription::trade("BTCUSDT"),
                        StreamSubscription::ticker("BTCUSDT"),
                        StreamSubscription::kline("BTCUSDT", "5"),
                        StreamSubscription::all_liquidation("BTCUSDT"),
                        StreamSubscription::order_book("BTCUSDT", 50),
                    ],
                    expected: SubscriptionRequestExpectation::Success(SubscriptionRequest {
                        op: "subscribe".to_string(),
                        args: vec![
                            "publicTrade.BTCUSDT".to_string(),
                            "tickers.BTCUSDT".to_string(),
                            "kline.5.BTCUSDT".to_string(),
                            "allLiquidation.BTCUSDT".to_string(),
                            "orderbook.50.BTCUSDT".to_string(),
                        ],
                    }),
                },
                SubscriptionRequestCase {
                    name: "unsupported market type fails",
                    subscriptions: vec![
                        StreamSubscription::trade("BTC-29MAR24-50000-C")
                            .with_market_type(MarketType::Option),
                    ],
                    expected: SubscriptionRequestExpectation::Error {
                        kind: ExpectedAdapterErrorKind::UnsupportedMarketType,
                        message_substring: Some("Option is incompatible"),
                    },
                },
            ],
            snapshot_cases: vec![
                SnapshotExpectation {
                    name: "orderbook snapshots are supported",
                    subscription: StreamSubscription::order_book("BTCUSDT", 50),
                    expected_supported: true,
                    expected_path: Some(
                        "/v5/market/orderbook?category=spot&symbol=BTCUSDT&limit=50",
                    ),
                    expected_hydration: HydrationMode::RestSnapshotThenWebSocketDelta,
                },
                SnapshotExpectation {
                    name: "ticker snapshots stay stateless",
                    subscription: StreamSubscription::ticker("BTCUSDT"),
                    expected_supported: false,
                    expected_path: None,
                    expected_hydration: HydrationMode::Stateless,
                },
                SnapshotExpectation {
                    name: "kline streams stay stateless",
                    subscription: StreamSubscription::kline("BTCUSDT", "5"),
                    expected_supported: false,
                    expected_path: None,
                    expected_hydration: HydrationMode::Stateless,
                },
                SnapshotExpectation {
                    name: "all liquidation streams stay stateless",
                    subscription: StreamSubscription::all_liquidation("BTCUSDT"),
                    expected_supported: false,
                    expected_path: None,
                    expected_hydration: HydrationMode::Stateless,
                },
            ],
            parse_success_cases: vec![
                ParseSuccessCase {
                    name: "trade snapshot normalizes into a trade event",
                    payload: r#"{
                        "topic":"publicTrade.BTCUSDT",
                        "type":"snapshot",
                        "ts":1672304486868,
                        "data":[{"T":1672304486865,"s":"BTCUSDT","S":"Buy","v":"0.001","p":"16578.50","i":"20f43950-d8dd-5b31-9112-a178eb6023af"}]
                    }"#,
                    expected_events: vec![MarketEvent::Trade(ccxt_flux_core::Trade {
                        exchange: "bybit".to_string(),
                        symbol: "BTCUSDT".to_string(),
                        trade_id: Some("20f43950-d8dd-5b31-9112-a178eb6023af".to_string()),
                        timestamp_ms: 1672304486865,
                        side: Some("Buy".to_string()),
                        price: decimal("16578.50"),
                        amount: decimal("0.001"),
                    })],
                },
                ParseSuccessCase {
                    name: "ticker snapshot normalizes into a ticker event",
                    payload: r#"{
                        "topic":"tickers.BTCUSDT",
                        "type":"snapshot",
                        "data":{"symbol":"BTCUSDT","lastPrice":"66666.60","turnover24h":"4936790807.6521","volume24h":"73191.3870","bid1Price":"66666.60","ask1Price":"66666.70"},
                        "cs":9532239429,
                        "ts":1760325052630
                    }"#,
                    expected_events: vec![MarketEvent::Ticker(ccxt_flux_core::Ticker {
                        exchange: "bybit".to_string(),
                        symbol: "BTCUSDT".to_string(),
                        timestamp_ms: 1760325052630,
                        bid: Some(decimal("66666.60")),
                        ask: Some(decimal("66666.70")),
                        last: Some(decimal("66666.60")),
                        base_volume: Some(decimal("73191.3870")),
                        quote_volume: Some(decimal("4936790807.6521")),
                    })],
                },
                ParseSuccessCase {
                    name: "kline snapshot normalizes into a kline event",
                    payload: r#"{
                        "topic":"kline.5.BTCUSDT",
                        "type":"snapshot",
                        "ts":1672304486000,
                        "data":[{
                            "start":1672304400000,
                            "end":1672304699999,
                            "interval":"5",
                            "open":"16550.00",
                            "close":"16578.50",
                            "high":"16590.00",
                            "low":"16540.00",
                            "volume":"12.345",
                            "turnover":"204321.12",
                            "confirm":false,
                            "timestamp":1672304486865
                        }]
                    }"#,
                    expected_events: vec![MarketEvent::Kline(ccxt_flux_core::Kline {
                        exchange: "bybit".to_string(),
                        symbol: "BTCUSDT".to_string(),
                        interval: "5".to_string(),
                        start_ms: 1672304400000,
                        end_ms: 1672304699999,
                        timestamp_ms: 1672304486865,
                        open: decimal("16550.00"),
                        close: decimal("16578.50"),
                        high: decimal("16590.00"),
                        low: decimal("16540.00"),
                        volume: decimal("12.345"),
                        turnover: decimal("204321.12"),
                        confirm: false,
                    })],
                },
                ParseSuccessCase {
                    name: "all liquidation snapshot normalizes into a liquidation event",
                    payload: r#"{
                        "topic":"allLiquidation.BTCUSDT",
                        "type":"snapshot",
                        "ts":1672304486868,
                        "data":[{"T":1672304486865,"s":"BTCUSDT","S":"Buy","v":"0.001","p":"16578.50"}]
                    }"#,
                    expected_events: vec![MarketEvent::Liquidation(ccxt_flux_core::Liquidation {
                        exchange: "bybit".to_string(),
                        symbol: "BTCUSDT".to_string(),
                        timestamp_ms: 1672304486865,
                        side: "Buy".to_string(),
                        size: decimal("0.001"),
                        bankruptcy_price: decimal("16578.50"),
                    })],
                },
                ParseSuccessCase {
                    name: "orderbook snapshot normalizes into a snapshot event",
                    payload: r#"{
                        "topic":"orderbook.50.BTCUSDT",
                        "type":"snapshot",
                        "ts":1672304484978,
                        "data":{"s":"BTCUSDT","b":[["16493.50","0.006"]],"a":[["16611.00","0.029"]],"u":18521288,"seq":7961638724,"cts":1672304484976}
                    }"#,
                    expected_events: vec![MarketEvent::OrderBookSnapshot(OrderBook {
                        exchange: "bybit".to_string(),
                        symbol: "BTCUSDT".to_string(),
                        timestamp_ms: 1672304484976,
                        nonce: Some(18521288),
                        sequence: Some(7961638724),
                        bids: vec![OrderBookLevel {
                            price: decimal("16493.50"),
                            amount: decimal("0.006"),
                        }],
                        asks: vec![OrderBookLevel {
                            price: decimal("16611.00"),
                            amount: decimal("0.029"),
                        }],
                    })],
                },
                ParseSuccessCase {
                    name: "restart delta is promoted to a snapshot event",
                    payload: r#"{
                        "topic":"orderbook.50.BTCUSDT",
                        "type":"delta",
                        "ts":1672304484978,
                        "data":{"s":"BTCUSDT","b":[["16493.50","0.006"]],"a":[["16611.00","0.029"]],"u":1,"seq":7961638724,"cts":1672304484976}
                    }"#,
                    expected_events: vec![MarketEvent::OrderBookSnapshot(OrderBook {
                        exchange: "bybit".to_string(),
                        symbol: "BTCUSDT".to_string(),
                        timestamp_ms: 1672304484976,
                        nonce: Some(1),
                        sequence: Some(7961638724),
                        bids: vec![OrderBookLevel {
                            price: decimal("16493.50"),
                            amount: decimal("0.006"),
                        }],
                        asks: vec![OrderBookLevel {
                            price: decimal("16611.00"),
                            amount: decimal("0.029"),
                        }],
                    })],
                },
                ParseSuccessCase {
                    name: "subscribe acknowledgement is ignored",
                    payload: r#"{"success":true,"ret_msg":"subscribe","op":"subscribe"}"#,
                    expected_events: vec![],
                },
                ParseSuccessCase {
                    name: "pong acknowledgement is ignored",
                    payload: r#"{"success":true,"ret_msg":"pong","op":"pong","conn_id":"abc"}"#,
                    expected_events: vec![],
                },
            ],
            parse_failure_cases: vec![
                ParseFailureCase {
                    name: "control failure surfaces transport error",
                    payload: r#"{"success":false,"ret_msg":"too many sessions","op":"subscribe"}"#,
                    expected_error_kind: ExpectedAdapterErrorKind::Transport,
                    expected_message_substring: Some("too many sessions"),
                },
                ParseFailureCase {
                    name: "rate limit control codes are classified explicitly",
                    payload: r#"{"success":false,"retCode":10429,"retMsg":"System level frequency protection","op":"subscribe"}"#,
                    expected_error_kind: ExpectedAdapterErrorKind::Transport,
                    expected_message_substring: Some("rate limit failure"),
                },
                ParseFailureCase {
                    name: "service restart control codes are classified explicitly",
                    payload: r#"{"retCode":10019,"retMsg":"ws trade service is restarting","op":"subscribe"}"#,
                    expected_error_kind: ExpectedAdapterErrorKind::Transport,
                    expected_message_substring: Some("service restart failure"),
                },
                ParseFailureCase {
                    name: "hybrid control and topic payloads are rejected",
                    payload: r#"{"success":true,"op":"subscribe","topic":"orderbook.50.BTCUSDT","type":"snapshot","data":{"s":"BTCUSDT"}}"#,
                    expected_error_kind: ExpectedAdapterErrorKind::InvalidMessage,
                    expected_message_substring: Some("must not include topic or type"),
                },
                ParseFailureCase {
                    name: "missing sequence is rejected",
                    payload: r#"{
                        "topic":"orderbook.50.BTCUSDT",
                        "type":"delta",
                        "ts":1672304484978,
                        "data":{"s":"BTCUSDT","b":[["16493.50","0.006"]],"a":[["16611.00","0.029"]],"u":18521288,"cts":1672304484976}
                    }"#,
                    expected_error_kind: ExpectedAdapterErrorKind::InvalidMessage,
                    expected_message_substring: Some("missing orderbook sequence"),
                },
                ParseFailureCase {
                    name: "level one deltas are rejected",
                    payload: r#"{
                        "topic":"orderbook.1.BTCUSDT",
                        "type":"delta",
                        "ts":1672304484978,
                        "data":{"s":"BTCUSDT","b":[["16493.50","0.006"]],"a":[["16611.00","0.029"]],"u":18521288,"seq":7961638724,"cts":1672304484976}
                    }"#,
                    expected_error_kind: ExpectedAdapterErrorKind::InvalidMessage,
                    expected_message_substring: Some("level 1 orderbook stream"),
                },
                ParseFailureCase {
                    name: "topic symbol mismatch is rejected",
                    payload: r#"{
                        "topic":"orderbook.50.BTCUSDT",
                        "type":"snapshot",
                        "ts":1672304484978,
                        "data":{"s":"ETHUSDT","b":[["16493.50","0.006"]],"a":[["16611.00","0.029"]],"u":18521288,"seq":7961638724,"cts":1672304484976}
                    }"#,
                    expected_error_kind: ExpectedAdapterErrorKind::InvalidMessage,
                    expected_message_substring: Some("topic symbol mismatch"),
                },
                ParseFailureCase {
                    name: "kline interval mismatch is rejected",
                    payload: r#"{
                        "topic":"kline.5.BTCUSDT",
                        "type":"snapshot",
                        "data":[{
                            "start":1672304400000,
                            "end":1672304699999,
                            "interval":"1",
                            "open":"16550.00",
                            "close":"16578.50",
                            "high":"16590.00",
                            "low":"16540.00",
                            "volume":"12.345",
                            "turnover":"204321.12",
                            "confirm":false,
                            "timestamp":1672304486865
                        }]
                    }"#,
                    expected_error_kind: ExpectedAdapterErrorKind::InvalidMessage,
                    expected_message_substring: Some("kline interval mismatch"),
                },
                ParseFailureCase {
                    name: "unsorted snapshot bids are rejected",
                    payload: r#"{
                        "topic":"orderbook.50.BTCUSDT",
                        "type":"snapshot",
                        "ts":1672304484978,
                        "data":{"s":"BTCUSDT","b":[["100.0","1.0"],["101.0","1.0"]],"a":[["102.0","1.0"],["103.0","1.0"]],"u":18521288,"seq":7961638724,"cts":1672304484976}
                    }"#,
                    expected_error_kind: ExpectedAdapterErrorKind::InvalidMessage,
                    expected_message_substring: Some(
                        "bids snapshot levels must be strictly descending",
                    ),
                },
                ParseFailureCase {
                    name: "duplicate delta price levels are rejected",
                    payload: r#"{
                        "topic":"orderbook.50.BTCUSDT",
                        "type":"delta",
                        "ts":1672304484978,
                        "data":{"s":"BTCUSDT","b":[["100.0","1.0"],["100.0","2.0"]],"a":[["101.0","1.0"]],"u":18521288,"seq":7961638724,"cts":1672304484976}
                    }"#,
                    expected_error_kind: ExpectedAdapterErrorKind::InvalidMessage,
                    expected_message_substring: Some("duplicate bids price level"),
                },
            ],
        },
    );
}

fn decimal(value: &str) -> Decimal {
    Decimal::from_str_exact(value).expect("valid decimal literal")
}
