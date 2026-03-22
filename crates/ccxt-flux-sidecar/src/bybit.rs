use crate::{
    api::{OrderBookEnvelope, SCHEMA_VERSION},
    cli::{BybitCategoryArg, StreamConfig},
    registry::StreamState,
};
use ccxt_flux_adapters::{BybitAdapter, BybitMarketCategory};
use ccxt_flux_core::{
    AdapterDescriptor, AdapterError, AsyncMarketDataEngine, BTreeOrderBookProjector,
    GapRecoveryPolicy, HttpOrderBookSnapshotClient, HydrationConfig, HydrationDecision,
    HydrationOutcome, JsonlPayloadCapture, OrderBook, OrderBookBootstrap, OrderBookHydrator,
    PublicStreamConnection, ReconnectPolicy, ReconnectState, RecoveryMode, SequencingMode,
    SnapshotClient, StreamChannel, StreamSubscription, TokioWebSocketConnection,
};
use std::{
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};
use tracing::{info, warn};

type BybitSnapshotParser = fn(&str, &str) -> Result<OrderBook, AdapterError>;
pub async fn run_stream(
    config: StreamConfig,
    state: Arc<StreamState>,
    capture: Option<Arc<JsonlPayloadCapture>>,
    reconnect_policy: ReconnectPolicy,
) -> Result<(), AdapterError> {
    let adapter = BybitAdapter::new(map_category(config.category), config.testnet);
    let subscription = build_subscription(&config);
    let snapshot_client = {
        let capture = capture.clone();
        let symbol = subscription.market.exchange_symbol.clone();
        HttpOrderBookSnapshotClient::new(
            adapter.rest_base_url(),
            parse_bybit_snapshot as BybitSnapshotParser,
        )
        .with_capture_hook(move |path, body| {
            if let Some(capture) = &capture {
                if let Err(error) =
                    capture.record_snapshot("bybit", Some(&symbol), Some("orderbook"), path, body)
                {
                    warn!(path, error = %error, "failed to capture snapshot payload");
                }
            }
        })
    };

    let connection = TokioWebSocketConnection::new();
    let engine = AsyncMarketDataEngine::new(adapter, connection, snapshot_client);
    run_stream_with_engine(config, state, capture, engine, reconnect_policy, None).await
}

async fn run_stream_with_engine<C, S>(
    config: StreamConfig,
    state: Arc<StreamState>,
    capture: Option<Arc<JsonlPayloadCapture>>,
    mut engine: AsyncMarketDataEngine<BybitAdapter, C, S>,
    reconnect_policy: ReconnectPolicy,
    stop_after_publishes: Option<usize>,
) -> Result<(), AdapterError>
where
    C: PublicStreamConnection,
    S: SnapshotClient,
{
    let subscription = build_subscription(&config);
    let mut health = ccxt_flux_core::EngineHealth::default();
    let mut reconnect_state = ReconnectState::new(reconnect_policy);
    let mut publish_count = 0usize;

    let OrderBookBootstrap {
        mut hydrator,
        outcome,
    } = establish(
        &mut engine,
        &subscription,
        &mut health,
        &mut reconnect_state,
        RecoveryMode::Startup,
        "initial bootstrap",
    )
    .await?;
    publish_projected_book(&state, &hydrator, &outcome, &health, "bootstrap", "startup").await;
    publish_count += 1;
    if should_stop_after_publish(publish_count, stop_after_publishes) {
        return Ok(());
    }

    loop {
        match engine.next_raw_message().await {
            Ok(Some(message)) => {
                if let Some(capture) = &capture {
                    if let Err(error) = capture.record_ws(
                        engine.adapter().exchange_id(),
                        Some(subscription.market.exchange_symbol.as_str()),
                        Some("orderbook"),
                        &message,
                    ) {
                        warn!(error = %error, "failed to capture websocket payload");
                    }
                }

                let outcomes = match engine
                    .parse_message(&message)
                    .and_then(|events| engine.apply_order_book_events(&events, &mut hydrator))
                {
                    Ok(outcomes) => outcomes,
                    Err(error) => {
                        let bootstrap = establish(
                            &mut engine,
                            &subscription,
                            &mut health,
                            &mut reconnect_state,
                            RecoveryMode::Reconnect,
                            &format!("parse/apply error: {error}"),
                        )
                        .await?;
                        hydrator = bootstrap.hydrator;
                        publish_projected_book(
                            &state,
                            &hydrator,
                            &bootstrap.outcome,
                            &health,
                            "bootstrap",
                            "reconnect",
                        )
                        .await;
                        publish_count += 1;
                        if should_stop_after_publish(publish_count, stop_after_publishes) {
                            return Ok(());
                        }
                        continue;
                    }
                };

                for outcome in outcomes {
                    if outcome.decision == HydrationDecision::ResyncRequired {
                        let bootstrap = establish(
                            &mut engine,
                            &subscription,
                            &mut health,
                            &mut reconnect_state,
                            RecoveryMode::Resync,
                            "hydration requested resync",
                        )
                        .await?;
                        hydrator = bootstrap.hydrator;
                        publish_projected_book(
                            &state,
                            &hydrator,
                            &bootstrap.outcome,
                            &health,
                            "bootstrap",
                            "resync",
                        )
                        .await;
                        publish_count += 1;
                        if should_stop_after_publish(publish_count, stop_after_publishes) {
                            return Ok(());
                        }
                        break;
                    }

                    publish_projected_book(
                        &state,
                        &hydrator,
                        &outcome,
                        &health,
                        "update",
                        "steady_state",
                    )
                    .await;
                    publish_count += 1;
                    if should_stop_after_publish(publish_count, stop_after_publishes) {
                        return Ok(());
                    }
                }
            }
            Ok(None) => {
                let bootstrap = establish(
                    &mut engine,
                    &subscription,
                    &mut health,
                    &mut reconnect_state,
                    RecoveryMode::Reconnect,
                    "stream closed",
                )
                .await?;
                hydrator = bootstrap.hydrator;
                publish_projected_book(
                    &state,
                    &hydrator,
                    &bootstrap.outcome,
                    &health,
                    "bootstrap",
                    "reconnect",
                )
                .await;
                publish_count += 1;
                if should_stop_after_publish(publish_count, stop_after_publishes) {
                    return Ok(());
                }
            }
            Err(error) => {
                let bootstrap = establish(
                    &mut engine,
                    &subscription,
                    &mut health,
                    &mut reconnect_state,
                    RecoveryMode::Reconnect,
                    &format!("stream error: {error}"),
                )
                .await?;
                hydrator = bootstrap.hydrator;
                publish_projected_book(
                    &state,
                    &hydrator,
                    &bootstrap.outcome,
                    &health,
                    "bootstrap",
                    "reconnect",
                )
                .await;
                publish_count += 1;
                if should_stop_after_publish(publish_count, stop_after_publishes) {
                    return Ok(());
                }
            }
        }
    }
}

fn build_subscription(config: &StreamConfig) -> StreamSubscription {
    StreamSubscription {
        market: ccxt_flux_core::MarketRef::new(config.symbol.clone(), config.market_type),
        channel: StreamChannel::OrderBook {
            depth: config.depth,
        },
    }
}

fn build_hydrator() -> OrderBookHydrator<BTreeOrderBookProjector> {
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

async fn establish<C, S>(
    engine: &mut AsyncMarketDataEngine<BybitAdapter, C, S>,
    subscription: &StreamSubscription,
    health: &mut ccxt_flux_core::EngineHealth,
    reconnect_state: &mut ReconnectState,
    recovery_mode: RecoveryMode,
    reason: &str,
) -> Result<OrderBookBootstrap<BTreeOrderBookProjector>, AdapterError>
where
    C: PublicStreamConnection,
    S: SnapshotClient,
{
    let bootstrap = engine
        .establish_order_book(
            subscription,
            build_hydrator,
            health,
            reconnect_state,
            recovery_mode,
            reason,
        )
        .await?;

    info!(
        exchange = engine.adapter().exchange_id(),
        symbol = subscription.market.exchange_symbol.as_str(),
        phase = ?health.phase,
        recovery_mode = ?recovery_mode,
        failures = health.consecutive_failures,
        recovered = health.successful_reconnects,
        resyncs = health.resync_count,
        "order book established"
    );

    Ok(bootstrap)
}

fn should_stop_after_publish(publish_count: usize, stop_after_publishes: Option<usize>) -> bool {
    stop_after_publishes.is_some_and(|limit| publish_count >= limit)
}

async fn publish_projected_book(
    state: &Arc<StreamState>,
    hydrator: &OrderBookHydrator<BTreeOrderBookProjector>,
    outcome: &HydrationOutcome,
    health: &ccxt_flux_core::EngineHealth,
    event: &str,
    recovery_mode: &str,
) {
    state.set_health(health.clone()).await;

    let Some(template) = hydrator.template() else {
        return;
    };

    let envelope = OrderBookEnvelope {
        schema_version: SCHEMA_VERSION,
        event: event.to_string(),
        recovery_mode: recovery_mode.to_string(),
        emitted_at_ms: unix_timestamp_ms(),
        stream: state.descriptor().clone(),
        decision: outcome.decision.clone(),
        sync: outcome.state.clone(),
        engine: health.clone(),
        book: hydrator.projector().snapshot(template),
    };

    state.publish(envelope).await;
}

fn map_category(category: BybitCategoryArg) -> BybitMarketCategory {
    match category {
        BybitCategoryArg::Spot => BybitMarketCategory::Spot,
        BybitCategoryArg::Linear => BybitMarketCategory::Linear,
        BybitCategoryArg::Inverse => BybitMarketCategory::Inverse,
        BybitCategoryArg::Option => BybitMarketCategory::Option,
    }
}

fn parse_bybit_snapshot(_path: &str, body: &str) -> Result<OrderBook, AdapterError> {
    BybitAdapter::parse_orderbook_snapshot_response(body)
}

fn unix_timestamp_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[cfg(test)]
mod tests {
    use super::{
        build_hydrator, build_subscription, map_category, publish_projected_book,
        run_stream_with_engine,
    };
    use crate::{
        api::StreamDescriptor,
        cli::{BybitCategoryArg, ExchangeKind, StreamConfig, StreamKind},
        registry::StreamState,
    };
    use async_trait::async_trait;
    use ccxt_flux_adapters::BybitMarketCategory;
    use ccxt_flux_core::{
        AdapterError, AsyncMarketDataEngine, BTreeOrderBookProjector, EngineHealth,
        HydrationDecision, MarketType, OrderBook, OrderBookHydrator, PublicStreamConnection,
        ReconnectPolicy, RecoveryMode, SnapshotClient, SubscriptionRequest, SyncStatus,
        WebSocketConfig,
    };
    use rust_decimal::Decimal;
    use std::{
        collections::VecDeque,
        sync::{Arc, Mutex},
    };

    #[test]
    fn builds_subscription_and_maps_category() {
        let config = StreamConfig {
            id: "bybit-spot-btcusdt-orderbook-50".to_string(),
            exchange: ExchangeKind::Bybit,
            channel: StreamKind::OrderBook,
            symbol: "BTCUSDT".to_string(),
            depth: 50,
            category: BybitCategoryArg::Spot,
            market_type: Some(MarketType::Spot),
            testnet: false,
        };

        let subscription = build_subscription(&config);
        assert_eq!(subscription.market.exchange_symbol, "BTCUSDT");
        assert_eq!(
            map_category(BybitCategoryArg::Linear),
            BybitMarketCategory::Linear
        );
        match subscription.channel {
            ccxt_flux_core::StreamChannel::OrderBook { depth } => assert_eq!(depth, 50),
            other => panic!("unexpected channel: {other:?}"),
        }
    }

    #[tokio::test]
    async fn publishes_projected_book_to_stream_state() {
        let state = Arc::new(StreamState::new(StreamDescriptor {
            id: "bybit-spot-btcusdt-orderbook-50".to_string(),
            exchange: "bybit".to_string(),
            channel: "orderbook".to_string(),
            symbol: "BTCUSDT".to_string(),
            depth: 50,
            category: "spot".to_string(),
            market_type: Some(MarketType::Spot),
            testnet: false,
        }));
        let mut hydrator: OrderBookHydrator<BTreeOrderBookProjector> = build_hydrator();
        let snapshot = OrderBook {
            exchange: "bybit".to_string(),
            symbol: "BTCUSDT".to_string(),
            timestamp_ms: 1,
            nonce: Some(10),
            sequence: Some(20),
            bids: vec![ccxt_flux_core::OrderBookLevel {
                price: Decimal::from_str_exact("100.0").unwrap(),
                amount: Decimal::from_str_exact("1.0").unwrap(),
            }],
            asks: vec![ccxt_flux_core::OrderBookLevel {
                price: Decimal::from_str_exact("101.0").unwrap(),
                amount: Decimal::from_str_exact("1.0").unwrap(),
            }],
        };
        let outcome = hydrator.ingest_snapshot(snapshot).expect("snapshot");
        let health = EngineHealth::default();

        publish_projected_book(&state, &hydrator, &outcome, &health, "bootstrap", "startup").await;

        let latest = state.latest().await.expect("latest event");
        assert_eq!(latest.schema_version, crate::api::SCHEMA_VERSION);
        assert_eq!(latest.decision, HydrationDecision::Applied);
        assert_eq!(latest.book.sequence, Some(20));
        assert_eq!(latest.recovery_mode, "startup");
        let _ = RecoveryMode::Startup;
    }

    #[derive(Debug, Default)]
    struct ScriptedConnectionState {
        connect_calls: usize,
        close_calls: usize,
        sent_requests: Vec<SubscriptionRequest>,
        connect_results: VecDeque<Result<(), AdapterError>>,
        next_messages: VecDeque<Result<Option<String>, AdapterError>>,
    }

    #[derive(Clone, Debug)]
    struct ScriptedConnection {
        state: Arc<Mutex<ScriptedConnectionState>>,
    }

    impl ScriptedConnection {
        fn new(
            connect_results: impl IntoIterator<Item = Result<(), AdapterError>>,
            next_messages: impl IntoIterator<Item = Result<Option<String>, AdapterError>>,
        ) -> (Self, Arc<Mutex<ScriptedConnectionState>>) {
            let state = Arc::new(Mutex::new(ScriptedConnectionState {
                connect_calls: 0,
                close_calls: 0,
                sent_requests: Vec::new(),
                connect_results: connect_results.into_iter().collect(),
                next_messages: next_messages.into_iter().collect(),
            }));

            (
                Self {
                    state: Arc::clone(&state),
                },
                state,
            )
        }
    }

    #[async_trait]
    impl PublicStreamConnection for ScriptedConnection {
        async fn connect(&mut self, _config: &WebSocketConfig) -> Result<(), AdapterError> {
            let mut state = self.state.lock().expect("connect lock");
            state.connect_calls += 1;
            state.connect_results.pop_front().unwrap_or(Ok(()))
        }

        async fn send_json(&mut self, request: &SubscriptionRequest) -> Result<(), AdapterError> {
            let mut state = self.state.lock().expect("send lock");
            state.sent_requests.push(request.clone());
            Ok(())
        }

        async fn next_text(&mut self) -> Result<Option<String>, AdapterError> {
            let mut state = self.state.lock().expect("next_text lock");
            state.next_messages.pop_front().unwrap_or(Ok(None))
        }

        async fn close(&mut self) -> Result<(), AdapterError> {
            let mut state = self.state.lock().expect("close lock");
            state.close_calls += 1;
            Ok(())
        }
    }

    #[derive(Debug)]
    struct ScriptedSnapshotClient {
        results: Mutex<VecDeque<Result<OrderBook, AdapterError>>>,
    }

    impl ScriptedSnapshotClient {
        fn new(results: impl IntoIterator<Item = Result<OrderBook, AdapterError>>) -> Self {
            Self {
                results: Mutex::new(results.into_iter().collect()),
            }
        }
    }

    #[async_trait]
    impl SnapshotClient for ScriptedSnapshotClient {
        async fn fetch_order_book_snapshot(&self, _path: &str) -> Result<OrderBook, AdapterError> {
            self.results
                .lock()
                .expect("snapshot lock")
                .pop_front()
                .unwrap_or_else(|| {
                    Err(AdapterError::Transport(
                        "missing scripted snapshot response".to_string(),
                    ))
                })
        }
    }

    fn sample_stream_config() -> StreamConfig {
        StreamConfig {
            id: "bybit-spot-btcusdt-orderbook-50".to_string(),
            exchange: ExchangeKind::Bybit,
            channel: StreamKind::OrderBook,
            symbol: "BTCUSDT".to_string(),
            depth: 50,
            category: BybitCategoryArg::Spot,
            market_type: Some(MarketType::Spot),
            testnet: false,
        }
    }

    fn sample_snapshot(
        update_id: u64,
        sequence: u64,
        bid_price: &str,
        bid_amount: &str,
        ask_price: &str,
        ask_amount: &str,
    ) -> OrderBook {
        OrderBook {
            exchange: "bybit".to_string(),
            symbol: "BTCUSDT".to_string(),
            timestamp_ms: sequence as i64,
            nonce: Some(update_id),
            sequence: Some(sequence),
            bids: vec![ccxt_flux_core::OrderBookLevel {
                price: Decimal::from_str_exact(bid_price).unwrap(),
                amount: Decimal::from_str_exact(bid_amount).unwrap(),
            }],
            asks: vec![ccxt_flux_core::OrderBookLevel {
                price: Decimal::from_str_exact(ask_price).unwrap(),
                amount: Decimal::from_str_exact(ask_amount).unwrap(),
            }],
        }
    }

    fn bybit_subscribe_ack() -> String {
        r#"{"success":true,"ret_msg":"subscribe","op":"subscribe"}"#.to_string()
    }

    fn bybit_delta_message(update_id: u64, sequence: u64) -> String {
        format!(
            r#"{{
                "topic":"orderbook.50.BTCUSDT",
                "type":"delta",
                "ts":1672304484978,
                "data":{{
                    "s":"BTCUSDT",
                    "b":[["100.0","0"],["99.5","2.0"]],
                    "a":[["101.0","1.5"]],
                    "u":{update_id},
                    "seq":{sequence},
                    "cts":1672304484976
                }}
            }}"#
        )
    }

    #[tokio::test]
    async fn runner_applies_live_deltas_to_stream_state() {
        let config = sample_stream_config();
        let state = Arc::new(StreamState::new(config.descriptor()));
        let (connection, _handle) = ScriptedConnection::new(
            [],
            [
                Ok(Some(bybit_subscribe_ack())),
                Ok(Some(bybit_delta_message(11, 21))),
            ],
        );
        let snapshot_client = ScriptedSnapshotClient::new([Ok(sample_snapshot(
            10, 20, "100.0", "1.0", "101.0", "1.0",
        ))]);
        let engine = AsyncMarketDataEngine::new(
            ccxt_flux_adapters::BybitAdapter::new(BybitMarketCategory::Spot, false),
            connection,
            snapshot_client,
        );

        run_stream_with_engine(
            config,
            Arc::clone(&state),
            None,
            engine,
            ReconnectPolicy::default(),
            Some(2),
        )
        .await
        .expect("runner should apply delta");

        let latest = state.latest().await.expect("latest event");
        assert_eq!(latest.event, "update");
        assert_eq!(latest.recovery_mode, "steady_state");
        assert_eq!(latest.sync.status, SyncStatus::Live);
        assert_eq!(latest.book.sequence, Some(21));
        assert_eq!(
            latest.book.bids[0].price,
            Decimal::from_str_exact("99.5").unwrap()
        );
        assert_eq!(
            latest.book.asks[0].amount,
            Decimal::from_str_exact("1.5").unwrap()
        );
    }

    #[tokio::test]
    async fn runner_reconnects_after_stream_close() {
        let config = sample_stream_config();
        let state = Arc::new(StreamState::new(config.descriptor()));
        let (connection, handle) = ScriptedConnection::new([], [Ok(None)]);
        let snapshot_client = ScriptedSnapshotClient::new([
            Ok(sample_snapshot(10, 20, "100.0", "1.0", "101.0", "1.0")),
            Ok(sample_snapshot(30, 40, "200.0", "3.0", "201.0", "4.0")),
        ]);
        let engine = AsyncMarketDataEngine::new(
            ccxt_flux_adapters::BybitAdapter::new(BybitMarketCategory::Spot, false),
            connection,
            snapshot_client,
        );

        run_stream_with_engine(
            config,
            Arc::clone(&state),
            None,
            engine,
            ReconnectPolicy::default(),
            Some(2),
        )
        .await
        .expect("runner should reconnect");

        let latest = state.latest().await.expect("latest event");
        assert_eq!(latest.event, "bootstrap");
        assert_eq!(latest.recovery_mode, "reconnect");
        assert_eq!(latest.engine.successful_reconnects, 1);
        assert_eq!(latest.book.sequence, Some(40));
        assert_eq!(
            latest.book.bids[0].price,
            Decimal::from_str_exact("200.0").unwrap()
        );

        let state = handle.lock().expect("handle lock");
        assert_eq!(state.connect_calls, 2);
        assert_eq!(state.close_calls, 2);
        assert_eq!(state.sent_requests.len(), 2);
    }

    #[tokio::test]
    async fn runner_reconnects_after_parse_errors() {
        let config = sample_stream_config();
        let state = Arc::new(StreamState::new(config.descriptor()));
        let (connection, handle) = ScriptedConnection::new(
            [],
            [
                Ok(Some(bybit_subscribe_ack())),
                Ok(Some("{bad json".to_string())),
            ],
        );
        let snapshot_client = ScriptedSnapshotClient::new([
            Ok(sample_snapshot(10, 20, "100.0", "1.0", "101.0", "1.0")),
            Ok(sample_snapshot(50, 60, "300.0", "5.0", "301.0", "6.0")),
        ]);
        let engine = AsyncMarketDataEngine::new(
            ccxt_flux_adapters::BybitAdapter::new(BybitMarketCategory::Spot, false),
            connection,
            snapshot_client,
        );

        run_stream_with_engine(
            config,
            Arc::clone(&state),
            None,
            engine,
            ReconnectPolicy::default(),
            Some(2),
        )
        .await
        .expect("runner should recover from parse error");

        let latest = state.latest().await.expect("latest event");
        assert_eq!(latest.event, "bootstrap");
        assert_eq!(latest.recovery_mode, "reconnect");
        assert_eq!(latest.book.sequence, Some(60));
        assert_eq!(latest.engine.successful_reconnects, 1);

        let state = handle.lock().expect("handle lock");
        assert_eq!(state.connect_calls, 2);
        assert_eq!(state.sent_requests.len(), 2);
    }
}
