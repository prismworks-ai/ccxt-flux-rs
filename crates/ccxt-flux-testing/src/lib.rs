use ccxt_flux_core::{
    AdapterError, BTreeOrderBookProjector, BookSyncState, CapturedPayload, ExchangeAdapter,
    ExchangeCapabilities, HydrationConfig, HydrationDecision, HydrationMode, HydrationOutcome,
    Kline, Liquidation, MarketEvent, OrderBook, OrderBookHydrator, OrderBookLevel, PayloadSource,
    StreamSubscription, SubscriptionRequest, Ticker, Trade, WebSocketConfig,
};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ReplayFrame {
    pub timestamp_ms: i64,
    pub payload: String,
}

#[derive(Debug, Clone, PartialEq)]
pub enum ReplayStep {
    Snapshot(OrderBook),
    Delta(OrderBook),
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ReplayReport {
    pub decisions: Vec<HydrationDecision>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct CapturedOrderBookReplayReport {
    pub decisions: Vec<HydrationDecision>,
    pub snapshot_messages: usize,
    pub websocket_messages: usize,
    pub final_state: BookSyncState,
    pub final_book: Option<OrderBook>,
}

#[derive(Debug, Clone)]
pub struct PublicAdapterConformanceSpec<'a> {
    pub expected_exchange_id: &'a str,
    pub expected_capabilities: ExchangeCapabilities,
    pub expected_websocket_config: WebSocketConfig,
    pub subscription_cases: Vec<SubscriptionRequestCase<'a>>,
    pub snapshot_cases: Vec<SnapshotExpectation<'a>>,
    pub parse_success_cases: Vec<ParseSuccessCase<'a>>,
    pub parse_failure_cases: Vec<ParseFailureCase<'a>>,
}

#[derive(Debug, Clone)]
pub struct SubscriptionRequestCase<'a> {
    pub name: &'a str,
    pub subscriptions: Vec<StreamSubscription>,
    pub expected: SubscriptionRequestExpectation<'a>,
}

#[derive(Debug, Clone)]
pub enum SubscriptionRequestExpectation<'a> {
    Success(SubscriptionRequest),
    Error {
        kind: ExpectedAdapterErrorKind,
        message_substring: Option<&'a str>,
    },
}

#[derive(Debug, Clone)]
pub struct SnapshotExpectation<'a> {
    pub name: &'a str,
    pub subscription: StreamSubscription,
    pub expected_supported: bool,
    pub expected_path: Option<&'a str>,
    pub expected_hydration: HydrationMode,
}

#[derive(Debug, Clone)]
pub struct ParseSuccessCase<'a> {
    pub name: &'a str,
    pub payload: &'a str,
    pub expected_events: Vec<MarketEvent>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExpectedAdapterErrorKind {
    UnsupportedMessage,
    UnsupportedChannel,
    UnsupportedMarketType,
    InvalidMessage,
    InvalidConfiguration,
    Transport,
}

#[derive(Debug, Clone)]
pub struct ParseFailureCase<'a> {
    pub name: &'a str,
    pub payload: &'a str,
    pub expected_error_kind: ExpectedAdapterErrorKind,
    pub expected_message_substring: Option<&'a str>,
}

pub fn run_order_book_replay(
    config: HydrationConfig,
    steps: impl IntoIterator<Item = ReplayStep>,
) -> Result<(OrderBookHydrator<BTreeOrderBookProjector>, ReplayReport), ccxt_flux_core::AdapterError>
{
    let mut hydrator = OrderBookHydrator::new(config, BTreeOrderBookProjector::default());
    let mut report = ReplayReport::default();

    for step in steps {
        let outcome: HydrationOutcome = match step {
            ReplayStep::Snapshot(snapshot) => hydrator.ingest_snapshot(snapshot)?,
            ReplayStep::Delta(delta) => hydrator.ingest_delta(delta)?,
        };
        report.decisions.push(outcome.decision);
    }

    Ok((hydrator, report))
}

pub fn parse_captured_payloads_jsonl(input: &str) -> Result<Vec<CapturedPayload>, AdapterError> {
    input
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| {
            serde_json::from_str(line).map_err(|err| {
                AdapterError::InvalidMessage(format!("invalid captured payload: {err}"))
            })
        })
        .collect()
}

pub fn run_captured_order_book_replay<A, F>(
    adapter: &A,
    config: HydrationConfig,
    payloads: impl IntoIterator<Item = CapturedPayload>,
    parse_snapshot: F,
) -> Result<CapturedOrderBookReplayReport, AdapterError>
where
    A: ExchangeAdapter,
    F: Fn(&str, &str) -> Result<OrderBook, AdapterError>,
{
    let mut hydrator = OrderBookHydrator::new(config, BTreeOrderBookProjector::default());
    let mut decisions = Vec::new();
    let mut snapshot_messages = 0;
    let mut websocket_messages = 0;

    for payload in payloads {
        match payload.source {
            PayloadSource::Snapshot => {
                snapshot_messages += 1;
                let path = payload.path.as_deref().ok_or_else(|| {
                    AdapterError::InvalidMessage(
                        "captured snapshot payload missing path".to_string(),
                    )
                })?;
                let snapshot = parse_snapshot(path, &payload.payload)?;
                let outcome = hydrator.ingest_snapshot(snapshot)?;
                decisions.push(outcome.decision);
            }
            PayloadSource::WebSocket => {
                websocket_messages += 1;
                let events = adapter.parse_message(&payload.payload)?;
                for event in events {
                    let outcome = match event {
                        MarketEvent::OrderBookSnapshot(book) => hydrator.ingest_snapshot(book)?,
                        MarketEvent::OrderBookDelta(book) => hydrator.ingest_delta(book)?,
                        MarketEvent::Ticker(_)
                        | MarketEvent::Trade(_)
                        | MarketEvent::Kline(_)
                        | MarketEvent::Liquidation(_) => continue,
                    };
                    decisions.push(outcome.decision);
                }
            }
        }
    }

    let final_book = hydrator
        .template()
        .map(|template| hydrator.projector().snapshot(template));

    Ok(CapturedOrderBookReplayReport {
        decisions,
        snapshot_messages,
        websocket_messages,
        final_state: hydrator.state().clone(),
        final_book,
    })
}

pub fn assert_public_adapter_conformance<A: ExchangeAdapter>(
    adapter: &A,
    spec: PublicAdapterConformanceSpec<'_>,
) {
    assert_eq!(adapter.exchange_id(), spec.expected_exchange_id);
    assert_eq!(adapter.capabilities(), spec.expected_capabilities);
    assert_eq!(adapter.websocket_config(), spec.expected_websocket_config);

    for case in spec.subscription_cases {
        match (
            &case.expected,
            adapter.subscription_request(&case.subscriptions),
        ) {
            (SubscriptionRequestExpectation::Success(expected_request), Ok(request)) => {
                assert_eq!(
                    request, *expected_request,
                    "subscription case `{}`",
                    case.name
                );
            }
            (
                SubscriptionRequestExpectation::Error {
                    kind,
                    message_substring,
                },
                Err(error),
            ) => {
                assert_eq!(
                    classify_adapter_error(&error),
                    *kind,
                    "subscription case `{}`",
                    case.name
                );
                if let Some(expected_substring) = message_substring {
                    assert!(
                        error.to_string().contains(expected_substring),
                        "subscription case `{}` expected `{expected_substring}` in `{error}`",
                        case.name
                    );
                }
            }
            (SubscriptionRequestExpectation::Success(_), Err(error)) => {
                panic!("subscription case `{}` failed: {error}", case.name);
            }
            (SubscriptionRequestExpectation::Error { .. }, Ok(request)) => {
                panic!(
                    "subscription case `{}` unexpectedly succeeded with {:?}",
                    case.name, request
                );
            }
        }
    }

    for case in spec.snapshot_cases {
        let supported = adapter.supports_snapshot(&case.subscription);
        assert_eq!(
            supported, case.expected_supported,
            "snapshot support case `{}`",
            case.name
        );

        let hydration = adapter.hydration_mode(&case.subscription);
        assert_eq!(
            hydration, case.expected_hydration,
            "hydration mode case `{}`",
            case.name
        );

        let path = adapter
            .snapshot_path(&case.subscription)
            .unwrap_or_else(|err| panic!("snapshot path case `{}` failed: {err}", case.name));
        assert_eq!(
            path.as_deref(),
            case.expected_path,
            "snapshot path case `{}`",
            case.name
        );

        if !supported {
            assert!(
                path.is_none(),
                "snapshot path case `{}` unexpectedly returned a path for an unsupported snapshot",
                case.name
            );
        }
    }

    for case in spec.parse_success_cases {
        let events = adapter
            .parse_message(case.payload)
            .unwrap_or_else(|err| panic!("parse case `{}` failed: {err}", case.name));
        assert_eq!(events, case.expected_events, "parse case `{}`", case.name);
        for event in &events {
            assert_market_event_invariants(adapter.exchange_id(), case.name, event);
        }
    }

    for case in spec.parse_failure_cases {
        let error = adapter.parse_message(case.payload).expect_err(&format!(
            "parse failure case `{}` unexpectedly succeeded",
            case.name
        ));

        assert_eq!(
            classify_adapter_error(&error),
            case.expected_error_kind,
            "parse failure case `{}`",
            case.name
        );

        if let Some(expected_substring) = case.expected_message_substring {
            assert!(
                error.to_string().contains(expected_substring),
                "parse failure case `{}` expected `{expected_substring}` in `{error}`",
                case.name
            );
        }
    }
}

fn classify_adapter_error(error: &AdapterError) -> ExpectedAdapterErrorKind {
    match error {
        AdapterError::UnsupportedMessage => ExpectedAdapterErrorKind::UnsupportedMessage,
        AdapterError::UnsupportedChannel(_) => ExpectedAdapterErrorKind::UnsupportedChannel,
        AdapterError::UnsupportedMarketType(_) => ExpectedAdapterErrorKind::UnsupportedMarketType,
        AdapterError::InvalidMessage(_) => ExpectedAdapterErrorKind::InvalidMessage,
        AdapterError::InvalidConfiguration(_) => ExpectedAdapterErrorKind::InvalidConfiguration,
        AdapterError::Transport(_) => ExpectedAdapterErrorKind::Transport,
    }
}

fn assert_market_event_invariants(exchange_id: &str, case_name: &str, event: &MarketEvent) {
    match event {
        MarketEvent::Ticker(ticker) => assert_ticker_invariants(exchange_id, case_name, ticker),
        MarketEvent::Trade(trade) => assert_trade_invariants(exchange_id, case_name, trade),
        MarketEvent::Kline(kline) => assert_kline_invariants(exchange_id, case_name, kline),
        MarketEvent::Liquidation(liquidation) => {
            assert_liquidation_invariants(exchange_id, case_name, liquidation)
        }
        MarketEvent::OrderBookSnapshot(book) | MarketEvent::OrderBookDelta(book) => {
            assert_order_book_invariants(exchange_id, case_name, book)
        }
    }
}

fn assert_ticker_invariants(exchange_id: &str, case_name: &str, ticker: &Ticker) {
    assert_eq!(
        ticker.exchange, exchange_id,
        "ticker exchange mismatch in `{case_name}`"
    );
    assert!(
        !ticker.symbol.is_empty(),
        "ticker symbol missing in `{case_name}`"
    );
    assert!(
        ticker.timestamp_ms > 0,
        "ticker timestamp missing in `{case_name}`"
    );

    if let Some(bid) = ticker.bid {
        assert!(
            bid > Decimal::ZERO,
            "ticker bid must be positive in `{case_name}`"
        );
    }
    if let Some(ask) = ticker.ask {
        assert!(
            ask > Decimal::ZERO,
            "ticker ask must be positive in `{case_name}`"
        );
    }
    if let Some(last) = ticker.last {
        assert!(
            last > Decimal::ZERO,
            "ticker last price must be positive in `{case_name}`"
        );
    }
}

fn assert_trade_invariants(exchange_id: &str, case_name: &str, trade: &Trade) {
    assert_eq!(
        trade.exchange, exchange_id,
        "trade exchange mismatch in `{case_name}`"
    );
    assert!(
        !trade.symbol.is_empty(),
        "trade symbol missing in `{case_name}`"
    );
    assert!(
        trade.timestamp_ms > 0,
        "trade timestamp missing in `{case_name}`"
    );
    assert!(
        trade.price > Decimal::ZERO,
        "trade price must be positive in `{case_name}`"
    );
    assert!(
        trade.amount > Decimal::ZERO,
        "trade amount must be positive in `{case_name}`"
    );
}

fn assert_order_book_invariants(exchange_id: &str, case_name: &str, book: &OrderBook) {
    assert_eq!(
        book.exchange, exchange_id,
        "order book exchange mismatch in `{case_name}`"
    );
    assert!(
        !book.symbol.is_empty(),
        "order book symbol missing in `{case_name}`"
    );
    assert!(
        book.timestamp_ms > 0,
        "order book timestamp missing in `{case_name}`"
    );
    for level in &book.bids {
        assert_order_book_level(case_name, "bids", level);
    }
    for level in &book.asks {
        assert_order_book_level(case_name, "asks", level);
    }
}

fn assert_kline_invariants(exchange_id: &str, case_name: &str, kline: &Kline) {
    assert_eq!(
        kline.exchange, exchange_id,
        "kline exchange mismatch in `{case_name}`"
    );
    assert!(
        !kline.symbol.is_empty(),
        "kline symbol missing in `{case_name}`"
    );
    assert!(
        !kline.interval.is_empty(),
        "kline interval missing in `{case_name}`"
    );
    assert!(
        kline.start_ms > 0 && kline.end_ms >= kline.start_ms,
        "kline window invalid in `{case_name}`"
    );
    assert!(
        kline.timestamp_ms > 0,
        "kline timestamp missing in `{case_name}`"
    );
    assert!(
        kline.open > Decimal::ZERO
            && kline.close > Decimal::ZERO
            && kline.high > Decimal::ZERO
            && kline.low > Decimal::ZERO,
        "kline prices must be positive in `{case_name}`"
    );
    assert!(
        kline.volume >= Decimal::ZERO && kline.turnover >= Decimal::ZERO,
        "kline volumes must be non-negative in `{case_name}`"
    );
}

fn assert_liquidation_invariants(exchange_id: &str, case_name: &str, liquidation: &Liquidation) {
    assert_eq!(
        liquidation.exchange, exchange_id,
        "liquidation exchange mismatch in `{case_name}`"
    );
    assert!(
        !liquidation.symbol.is_empty(),
        "liquidation symbol missing in `{case_name}`"
    );
    assert!(
        liquidation.timestamp_ms > 0,
        "liquidation timestamp missing in `{case_name}`"
    );
    assert!(
        !liquidation.side.is_empty(),
        "liquidation side missing in `{case_name}`"
    );
    assert!(
        liquidation.size > Decimal::ZERO,
        "liquidation size must be positive in `{case_name}`"
    );
    assert!(
        liquidation.bankruptcy_price > Decimal::ZERO,
        "liquidation bankruptcy price must be positive in `{case_name}`"
    );
}

fn assert_order_book_level(case_name: &str, side: &str, level: &OrderBookLevel) {
    assert!(
        level.price > Decimal::ZERO,
        "{side} price must be positive in `{case_name}`"
    );
    assert!(
        level.amount >= Decimal::ZERO,
        "{side} amount must be non-negative in `{case_name}`"
    );
}

#[cfg(test)]
mod tests {
    use super::{ReplayStep, run_order_book_replay};
    use ccxt_flux_core::{
        GapRecoveryPolicy, HydrationConfig, HydrationDecision, OrderBook, OrderBookLevel,
        SequencingMode, SyncStatus,
    };
    use rust_decimal::Decimal;

    #[test]
    fn replays_buffered_deltas_after_snapshot() {
        let config = HydrationConfig {
            sequencing: SequencingMode::CrossSequence,
            gap_recovery: GapRecoveryPolicy::RefetchSnapshot,
            max_buffered_deltas: 16,
            require_strict_increment: false,
        };

        let (hydrator, report) = run_order_book_replay(
            config,
            [
                ReplayStep::Delta(book(
                    Some(100),
                    vec![level("100.0", "2.0")],
                    vec![level("101.0", "2.5")],
                )),
                ReplayStep::Snapshot(book(
                    Some(99),
                    vec![level("100.0", "1.0")],
                    vec![level("101.0", "3.0")],
                )),
            ],
        )
        .expect("replay");

        assert_eq!(
            report.decisions,
            vec![HydrationDecision::Buffered, HydrationDecision::Applied]
        );
        assert_eq!(hydrator.state().status, SyncStatus::Live);

        let final_book = hydrator.projector().snapshot(&book(None, vec![], vec![]));
        assert_eq!(
            final_book.bids[0].amount,
            Decimal::from_str_exact("2.0").unwrap()
        );
        assert_eq!(
            final_book.asks[0].amount,
            Decimal::from_str_exact("2.5").unwrap()
        );
    }

    #[test]
    fn flags_resync_when_strict_sequence_gaps_are_detected() {
        let config = HydrationConfig {
            sequencing: SequencingMode::PerMessageNonce,
            gap_recovery: GapRecoveryPolicy::RefetchSnapshot,
            max_buffered_deltas: 16,
            require_strict_increment: true,
        };

        let (hydrator, report) = run_order_book_replay(
            config,
            [
                ReplayStep::Snapshot(book(
                    Some(10),
                    vec![level("100.0", "1.0")],
                    vec![level("101.0", "1.0")],
                )),
                ReplayStep::Delta(book(
                    Some(12),
                    vec![level("100.0", "2.0")],
                    vec![level("101.0", "1.0")],
                )),
            ],
        )
        .expect("replay");

        assert_eq!(
            report.decisions,
            vec![
                HydrationDecision::Applied,
                HydrationDecision::ResyncRequired
            ]
        );
        assert_eq!(hydrator.state().status, SyncStatus::ResyncRequired);
    }

    #[test]
    fn ignores_stale_cross_sequence_deltas_after_snapshot() {
        let config = HydrationConfig {
            sequencing: SequencingMode::CrossSequence,
            gap_recovery: GapRecoveryPolicy::RefetchSnapshot,
            max_buffered_deltas: 16,
            require_strict_increment: false,
        };

        let (hydrator, report) = run_order_book_replay(
            config,
            [
                ReplayStep::Snapshot(book(
                    Some(25),
                    vec![level("100.0", "1.0")],
                    vec![level("101.0", "1.0")],
                )),
                ReplayStep::Delta(book(
                    Some(24),
                    vec![level("100.0", "9.0")],
                    vec![level("101.0", "9.0")],
                )),
            ],
        )
        .expect("replay");

        assert_eq!(
            report.decisions,
            vec![HydrationDecision::Applied, HydrationDecision::Ignored]
        );
        assert_eq!(hydrator.state().status, SyncStatus::Live);

        let final_book = hydrator.projector().snapshot(&book(None, vec![], vec![]));
        assert_eq!(
            final_book.bids[0].amount,
            Decimal::from_str_exact("1.0").unwrap()
        );
        assert_eq!(
            final_book.asks[0].amount,
            Decimal::from_str_exact("1.0").unwrap()
        );
    }

    #[test]
    fn resyncs_when_pre_snapshot_buffer_capacity_is_exhausted() {
        let config = HydrationConfig {
            sequencing: SequencingMode::CrossSequence,
            gap_recovery: GapRecoveryPolicy::RefetchSnapshot,
            max_buffered_deltas: 1,
            require_strict_increment: false,
        };

        let (hydrator, report) = run_order_book_replay(
            config,
            [
                ReplayStep::Delta(book(
                    Some(100),
                    vec![level("100.0", "2.0")],
                    vec![level("101.0", "2.0")],
                )),
                ReplayStep::Delta(book(
                    Some(101),
                    vec![level("100.0", "3.0")],
                    vec![level("101.0", "3.0")],
                )),
            ],
        )
        .expect("replay");

        assert_eq!(
            report.decisions,
            vec![
                HydrationDecision::Buffered,
                HydrationDecision::ResyncRequired
            ]
        );
        assert_eq!(hydrator.state().status, SyncStatus::ResyncRequired);
    }

    fn book(
        sequence: Option<u64>,
        bids: Vec<OrderBookLevel>,
        asks: Vec<OrderBookLevel>,
    ) -> OrderBook {
        OrderBook {
            exchange: "test".to_string(),
            symbol: "BTC/USDT".to_string(),
            timestamp_ms: 1_700_000_000_000,
            nonce: sequence,
            sequence,
            bids,
            asks,
        }
    }

    fn level(price: &str, amount: &str) -> OrderBookLevel {
        OrderBookLevel {
            price: Decimal::from_str_exact(price).unwrap(),
            amount: Decimal::from_str_exact(amount).unwrap(),
        }
    }
}
