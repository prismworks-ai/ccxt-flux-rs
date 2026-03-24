use crate::{
    api::{
        KlineEnvelope, LiquidationEnvelope, OrderBookEnvelope, SCHEMA_VERSION, StreamEnvelope,
        TickerEnvelope, TradeEnvelope,
    },
    cli::{BybitCategoryArg, StreamConfig, StreamKind},
    registry::StreamState,
};
use ccxt_flux_adapters::{BybitAdapter, BybitMarketCategory, default_order_book_hydrator};
use ccxt_flux_core::{
    AdapterDescriptor, AdapterError, AsyncMarketDataEngine, BTreeOrderBookProjector,
    HttpOrderBookSnapshotClient, HydrationDecision, HydrationOutcome, JsonlPayloadCapture, Kline,
    Liquidation, MarketEvent, OrderBook, OrderBookBootstrap, OrderBookHydrator,
    PublicStreamConnection, ReconnectPolicy, ReconnectState, RecoveryMode, SnapshotClient,
    StreamChannel, StreamSubscription, Ticker, TokioWebSocketConnection, Trade,
};
use std::{
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::time::sleep;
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
    let capture_channel = match config.channel {
        StreamKind::OrderBook => Some("orderbook"),
        StreamKind::Trade => Some("trade"),
        StreamKind::Ticker => Some("ticker"),
        StreamKind::Kline => Some("kline"),
        StreamKind::AllLiquidation => Some("allLiquidation"),
    };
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
                    capture.record_snapshot("bybit", Some(&symbol), capture_channel, path, body)
                {
                    warn!(path, error = %error, "failed to capture snapshot payload");
                }
            }
        })
    };

    let connection = TokioWebSocketConnection::new();
    let engine = AsyncMarketDataEngine::new(adapter, connection, snapshot_client);
    match config.channel {
        StreamKind::OrderBook => {
            run_order_book_stream_with_engine(
                config,
                state,
                capture,
                engine,
                reconnect_policy,
                None,
            )
            .await
        }
        StreamKind::Trade | StreamKind::Ticker | StreamKind::Kline | StreamKind::AllLiquidation => {
            run_stateless_stream_with_engine(config, state, capture, engine, reconnect_policy, None)
                .await
        }
    }
}

async fn run_order_book_stream_with_engine<C, S>(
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
                        Some(config.channel.as_str()),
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

async fn run_stateless_stream_with_engine<C, S>(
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
    let mut recovery_mode = "startup";

    establish_stateless_stream(
        &mut engine,
        &subscription,
        &mut health,
        &mut reconnect_state,
        RecoveryMode::Startup,
        "initial bootstrap",
    )
    .await?;
    state.set_health(health.clone()).await;

    loop {
        match engine.next_raw_message().await {
            Ok(Some(message)) => {
                if let Some(capture) = &capture {
                    if let Err(error) = capture.record_ws(
                        engine.adapter().exchange_id(),
                        Some(subscription.market.exchange_symbol.as_str()),
                        Some(config.channel.as_str()),
                        &message,
                    ) {
                        warn!(error = %error, "failed to capture websocket payload");
                    }
                }

                let events = match engine.parse_message(&message) {
                    Ok(events) => events,
                    Err(error) => {
                        establish_stateless_stream(
                            &mut engine,
                            &subscription,
                            &mut health,
                            &mut reconnect_state,
                            RecoveryMode::Reconnect,
                            &format!("parse error: {error}"),
                        )
                        .await?;
                        state.set_health(health.clone()).await;
                        recovery_mode = "reconnect";
                        continue;
                    }
                };

                for event in events {
                    let Some(event) = extract_stateless_event(event, config.channel) else {
                        continue;
                    };

                    publish_stateless_event(&state, event, &health, recovery_mode).await;
                    publish_count += 1;
                    recovery_mode = "steady_state";
                    if should_stop_after_publish(publish_count, stop_after_publishes) {
                        return Ok(());
                    }
                }
            }
            Ok(None) => {
                establish_stateless_stream(
                    &mut engine,
                    &subscription,
                    &mut health,
                    &mut reconnect_state,
                    RecoveryMode::Reconnect,
                    "stream closed",
                )
                .await?;
                state.set_health(health.clone()).await;
                recovery_mode = "reconnect";
            }
            Err(error) => {
                establish_stateless_stream(
                    &mut engine,
                    &subscription,
                    &mut health,
                    &mut reconnect_state,
                    RecoveryMode::Reconnect,
                    &format!("stream error: {error}"),
                )
                .await?;
                state.set_health(health.clone()).await;
                recovery_mode = "reconnect";
            }
        }
    }
}

fn build_subscription(config: &StreamConfig) -> StreamSubscription {
    StreamSubscription {
        market: ccxt_flux_core::MarketRef::new(config.symbol.clone(), config.market_type),
        channel: match config.channel {
            StreamKind::OrderBook => StreamChannel::OrderBook {
                depth: config
                    .channel_parameter
                    .as_deref()
                    .expect("orderbook depth")
                    .parse()
                    .expect("valid orderbook depth"),
            },
            StreamKind::Trade => StreamChannel::Trade,
            StreamKind::Ticker => StreamChannel::Ticker,
            StreamKind::Kline => StreamChannel::Kline {
                interval: config.channel_parameter.clone().expect("kline interval"),
            },
            StreamKind::AllLiquidation => StreamChannel::AllLiquidation,
        },
    }
}

fn build_hydrator() -> OrderBookHydrator<BTreeOrderBookProjector> {
    default_order_book_hydrator()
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

async fn establish_stateless_stream<C, S>(
    engine: &mut AsyncMarketDataEngine<BybitAdapter, C, S>,
    subscription: &StreamSubscription,
    health: &mut ccxt_flux_core::EngineHealth,
    reconnect_state: &mut ReconnectState,
    recovery_mode: RecoveryMode,
    reason: &str,
) -> Result<(), AdapterError>
where
    C: PublicStreamConnection,
    S: SnapshotClient,
{
    match recovery_mode {
        RecoveryMode::Startup => health.mark_connecting(),
        RecoveryMode::Reconnect => health.mark_reconnecting(reason),
        RecoveryMode::Resync => health.mark_resyncing(reason),
    }

    loop {
        let connect_result =
            if matches!(recovery_mode, RecoveryMode::Startup) && reconnect_state.attempts() == 0 {
                engine
                    .connect_and_subscribe(std::slice::from_ref(subscription))
                    .await
            } else {
                engine
                    .reconnect_and_subscribe(std::slice::from_ref(subscription))
                    .await
            };

        match connect_result {
            Ok(_) => {
                if matches!(recovery_mode, RecoveryMode::Startup) {
                    health.mark_live();
                } else {
                    health.mark_recovered();
                }
                reconnect_state.reset();
                info!(
                    exchange = engine.adapter().exchange_id(),
                    symbol = subscription.market.exchange_symbol.as_str(),
                    phase = ?health.phase,
                    recovery_mode = ?recovery_mode,
                    failures = health.consecutive_failures,
                    recovered = health.successful_reconnects,
                    "stateless stream established"
                );
                return Ok(());
            }
            Err(error) => {
                let delay = reconnect_state.fail_and_get_delay();
                health.mark_reconnecting(format!("{reason}: {error}"));
                warn!(
                    exchange = engine.adapter().exchange_id(),
                    symbol = subscription.market.exchange_symbol.as_str(),
                    recovery_mode = ?recovery_mode,
                    delay_ms = delay.as_millis(),
                    error = %error,
                    "stateless stream connect failed; retrying"
                );
                sleep(delay).await;
            }
        }
    }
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

    let envelope = StreamEnvelope::OrderBook(OrderBookEnvelope {
        schema_version: SCHEMA_VERSION,
        event: event.to_string(),
        recovery_mode: recovery_mode.to_string(),
        emitted_at_ms: unix_timestamp_ms(),
        stream: state.descriptor().clone(),
        decision: outcome.decision.clone(),
        sync: outcome.state.clone(),
        engine: health.clone(),
        book: hydrator.projector().snapshot(template),
    });

    state.publish(envelope).await;
}

async fn publish_stateless_event(
    state: &Arc<StreamState>,
    event: StatelessEvent,
    health: &ccxt_flux_core::EngineHealth,
    recovery_mode: &str,
) {
    state.set_health(health.clone()).await;

    let envelope = match event {
        StatelessEvent::Trade(trade) => StreamEnvelope::Trade(TradeEnvelope {
            schema_version: SCHEMA_VERSION,
            event: "trade".to_string(),
            recovery_mode: recovery_mode.to_string(),
            emitted_at_ms: unix_timestamp_ms(),
            stream: state.descriptor().clone(),
            engine: health.clone(),
            trade,
        }),
        StatelessEvent::Ticker(ticker) => StreamEnvelope::Ticker(TickerEnvelope {
            schema_version: SCHEMA_VERSION,
            event: "ticker".to_string(),
            recovery_mode: recovery_mode.to_string(),
            emitted_at_ms: unix_timestamp_ms(),
            stream: state.descriptor().clone(),
            engine: health.clone(),
            ticker,
        }),
        StatelessEvent::Kline(kline) => StreamEnvelope::Kline(KlineEnvelope {
            schema_version: SCHEMA_VERSION,
            event: "kline".to_string(),
            recovery_mode: recovery_mode.to_string(),
            emitted_at_ms: unix_timestamp_ms(),
            stream: state.descriptor().clone(),
            engine: health.clone(),
            kline,
        }),
        StatelessEvent::Liquidation(liquidation) => {
            StreamEnvelope::Liquidation(LiquidationEnvelope {
                schema_version: SCHEMA_VERSION,
                event: "allLiquidation".to_string(),
                recovery_mode: recovery_mode.to_string(),
                emitted_at_ms: unix_timestamp_ms(),
                stream: state.descriptor().clone(),
                engine: health.clone(),
                liquidation,
            })
        }
    };

    state.publish(envelope).await;
}

enum StatelessEvent {
    Trade(Trade),
    Ticker(Ticker),
    Kline(Kline),
    Liquidation(Liquidation),
}

fn extract_stateless_event(event: MarketEvent, channel: StreamKind) -> Option<StatelessEvent> {
    match (channel, event) {
        (StreamKind::Trade, MarketEvent::Trade(trade)) => Some(StatelessEvent::Trade(trade)),
        (StreamKind::Ticker, MarketEvent::Ticker(ticker)) => Some(StatelessEvent::Ticker(ticker)),
        (StreamKind::Kline, MarketEvent::Kline(kline)) => Some(StatelessEvent::Kline(kline)),
        (StreamKind::AllLiquidation, MarketEvent::Liquidation(liquidation)) => {
            Some(StatelessEvent::Liquidation(liquidation))
        }
        _ => None,
    }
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
        run_order_book_stream_with_engine, run_stateless_stream_with_engine,
    };
    use crate::{
        api::{StreamDescriptor, StreamEnvelope},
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
            channel_parameter: Some("50".to_string()),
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
            channel_parameter: Some("50".to_string()),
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
        let StreamEnvelope::OrderBook(latest) = latest else {
            panic!("expected order book envelope");
        };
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
            channel_parameter: Some("50".to_string()),
            category: BybitCategoryArg::Spot,
            market_type: Some(MarketType::Spot),
            testnet: false,
        }
    }

    fn sample_trade_stream_config() -> StreamConfig {
        StreamConfig {
            id: "bybit-spot-btcusdt-trade".to_string(),
            exchange: ExchangeKind::Bybit,
            channel: StreamKind::Trade,
            symbol: "BTCUSDT".to_string(),
            channel_parameter: None,
            category: BybitCategoryArg::Spot,
            market_type: Some(MarketType::Spot),
            testnet: false,
        }
    }

    fn sample_ticker_stream_config() -> StreamConfig {
        StreamConfig {
            id: "bybit-spot-btcusdt-ticker".to_string(),
            exchange: ExchangeKind::Bybit,
            channel: StreamKind::Ticker,
            symbol: "BTCUSDT".to_string(),
            channel_parameter: None,
            category: BybitCategoryArg::Spot,
            market_type: Some(MarketType::Spot),
            testnet: false,
        }
    }

    fn sample_kline_stream_config() -> StreamConfig {
        StreamConfig {
            id: "bybit-spot-btcusdt-kline-5".to_string(),
            exchange: ExchangeKind::Bybit,
            channel: StreamKind::Kline,
            symbol: "BTCUSDT".to_string(),
            channel_parameter: Some("5".to_string()),
            category: BybitCategoryArg::Spot,
            market_type: Some(MarketType::Spot),
            testnet: false,
        }
    }

    fn sample_liquidation_stream_config() -> StreamConfig {
        StreamConfig {
            id: "bybit-linear-btcusdt-allliquidation".to_string(),
            exchange: ExchangeKind::Bybit,
            channel: StreamKind::AllLiquidation,
            symbol: "BTCUSDT".to_string(),
            channel_parameter: None,
            category: BybitCategoryArg::Linear,
            market_type: Some(MarketType::PerpetualLinear),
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

    fn bybit_trade_message() -> String {
        r#"{
            "topic":"publicTrade.BTCUSDT",
            "type":"snapshot",
            "ts":1672304486868,
            "data":[
                {
                    "T":1672304486865,
                    "s":"BTCUSDT",
                    "S":"Buy",
                    "v":"0.001",
                    "p":"16578.50",
                    "L":"PlusTick",
                    "i":"20f43950-d8dd-5b31-9112-a178eb6023af",
                    "BT":false
                }
            ]
        }"#
        .to_string()
    }

    fn bybit_ticker_message() -> String {
        r#"{
            "topic":"tickers.BTCUSDT",
            "type":"snapshot",
            "cs":1,
            "ts":1672304486868,
            "data":{
                "symbol":"BTCUSDT",
                "bid1Price":"16578.40",
                "ask1Price":"16578.60",
                "lastPrice":"16578.50",
                "volume24h":"12.345",
                "turnover24h":"204567.89"
            }
        }"#
        .to_string()
    }

    fn bybit_kline_message() -> String {
        r#"{
            "topic":"kline.5.BTCUSDT",
            "type":"snapshot",
            "ts":1672304486868,
            "data":[
                {
                    "start":1672304400000,
                    "end":1672304699999,
                    "interval":"5",
                    "open":"16550.00",
                    "close":"16578.50",
                    "high":"16590.00",
                    "low":"16540.00",
                    "volume":"12.345",
                    "turnover":"204567.89",
                    "confirm":false,
                    "timestamp":1672304486865
                }
            ]
        }"#
        .to_string()
    }

    fn bybit_liquidation_message() -> String {
        r#"{
            "topic":"allLiquidation.BTCUSDT",
            "type":"snapshot",
            "ts":1672304486868,
            "data":[
                {
                    "T":1672304486865,
                    "s":"BTCUSDT",
                    "S":"Buy",
                    "v":"0.001",
                    "p":"16578.50"
                }
            ]
        }"#
        .to_string()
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

        run_order_book_stream_with_engine(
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
        let StreamEnvelope::OrderBook(latest) = latest else {
            panic!("expected order book envelope");
        };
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

        run_order_book_stream_with_engine(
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
        let StreamEnvelope::OrderBook(latest) = latest else {
            panic!("expected order book envelope");
        };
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

        run_order_book_stream_with_engine(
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
        let StreamEnvelope::OrderBook(latest) = latest else {
            panic!("expected order book envelope");
        };
        assert_eq!(latest.event, "bootstrap");
        assert_eq!(latest.recovery_mode, "reconnect");
        assert_eq!(latest.book.sequence, Some(60));
        assert_eq!(latest.engine.successful_reconnects, 1);

        let state = handle.lock().expect("handle lock");
        assert_eq!(state.connect_calls, 2);
        assert_eq!(state.sent_requests.len(), 2);
    }

    #[tokio::test]
    async fn runner_publishes_trade_events_to_stream_state() {
        let config = sample_trade_stream_config();
        let state = Arc::new(StreamState::new(config.descriptor()));
        let (connection, handle) = ScriptedConnection::new(
            [],
            [
                Ok(Some(bybit_subscribe_ack())),
                Ok(Some(bybit_trade_message())),
            ],
        );
        let snapshot_client = ScriptedSnapshotClient::new([]);
        let engine = AsyncMarketDataEngine::new(
            ccxt_flux_adapters::BybitAdapter::new(BybitMarketCategory::Spot, false),
            connection,
            snapshot_client,
        );

        run_stateless_stream_with_engine(
            config,
            Arc::clone(&state),
            None,
            engine,
            ReconnectPolicy::default(),
            Some(1),
        )
        .await
        .expect("runner should publish trade");

        let latest = state.latest().await.expect("latest event");
        let StreamEnvelope::Trade(latest) = latest else {
            panic!("expected trade envelope");
        };
        assert_eq!(latest.event, "trade");
        assert_eq!(latest.recovery_mode, "startup");
        assert_eq!(latest.engine.phase, ccxt_flux_core::EnginePhase::Live);
        assert_eq!(latest.trade.symbol, "BTCUSDT");
        assert_eq!(
            latest.trade.price,
            Decimal::from_str_exact("16578.50").unwrap()
        );

        let state = handle.lock().expect("handle lock");
        assert_eq!(state.connect_calls, 1);
        assert_eq!(state.sent_requests.len(), 1);
    }

    #[tokio::test]
    async fn runner_publishes_ticker_events_to_stream_state() {
        let config = sample_ticker_stream_config();
        let state = Arc::new(StreamState::new(config.descriptor()));
        let (connection, handle) = ScriptedConnection::new(
            [],
            [
                Ok(Some(bybit_subscribe_ack())),
                Ok(Some(bybit_ticker_message())),
            ],
        );
        let snapshot_client = ScriptedSnapshotClient::new([]);
        let engine = AsyncMarketDataEngine::new(
            ccxt_flux_adapters::BybitAdapter::new(BybitMarketCategory::Spot, false),
            connection,
            snapshot_client,
        );

        run_stateless_stream_with_engine(
            config,
            Arc::clone(&state),
            None,
            engine,
            ReconnectPolicy::default(),
            Some(1),
        )
        .await
        .expect("runner should publish ticker");

        let latest = state.latest().await.expect("latest event");
        let StreamEnvelope::Ticker(latest) = latest else {
            panic!("expected ticker envelope");
        };
        assert_eq!(latest.event, "ticker");
        assert_eq!(latest.recovery_mode, "startup");
        assert_eq!(latest.engine.phase, ccxt_flux_core::EnginePhase::Live);
        assert_eq!(latest.ticker.symbol, "BTCUSDT");
        assert_eq!(
            latest.ticker.last,
            Some(Decimal::from_str_exact("16578.50").unwrap())
        );

        let state = handle.lock().expect("handle lock");
        assert_eq!(state.connect_calls, 1);
        assert_eq!(state.sent_requests.len(), 1);
    }

    #[tokio::test]
    async fn runner_publishes_kline_events_to_stream_state() {
        let config = sample_kline_stream_config();
        let state = Arc::new(StreamState::new(config.descriptor()));
        let (connection, handle) = ScriptedConnection::new(
            [],
            [
                Ok(Some(bybit_subscribe_ack())),
                Ok(Some(bybit_kline_message())),
            ],
        );
        let snapshot_client = ScriptedSnapshotClient::new([]);
        let engine = AsyncMarketDataEngine::new(
            ccxt_flux_adapters::BybitAdapter::new(BybitMarketCategory::Spot, false),
            connection,
            snapshot_client,
        );

        run_stateless_stream_with_engine(
            config,
            Arc::clone(&state),
            None,
            engine,
            ReconnectPolicy::default(),
            Some(1),
        )
        .await
        .expect("runner should publish kline");

        let latest = state.latest().await.expect("latest event");
        let StreamEnvelope::Kline(latest) = latest else {
            panic!("expected kline envelope");
        };
        assert_eq!(latest.event, "kline");
        assert_eq!(latest.recovery_mode, "startup");
        assert_eq!(latest.engine.phase, ccxt_flux_core::EnginePhase::Live);
        assert_eq!(latest.kline.symbol, "BTCUSDT");
        assert_eq!(latest.kline.interval, "5");
        assert_eq!(
            latest.kline.close,
            Decimal::from_str_exact("16578.50").unwrap()
        );

        let state = handle.lock().expect("handle lock");
        assert_eq!(state.connect_calls, 1);
        assert_eq!(state.sent_requests.len(), 1);
    }

    #[tokio::test]
    async fn runner_publishes_liquidation_events_to_stream_state() {
        let config = sample_liquidation_stream_config();
        let state = Arc::new(StreamState::new(config.descriptor()));
        let (connection, handle) = ScriptedConnection::new(
            [],
            [
                Ok(Some(bybit_subscribe_ack())),
                Ok(Some(bybit_liquidation_message())),
            ],
        );
        let snapshot_client = ScriptedSnapshotClient::new([]);
        let engine = AsyncMarketDataEngine::new(
            ccxt_flux_adapters::BybitAdapter::new(BybitMarketCategory::Linear, false),
            connection,
            snapshot_client,
        );

        run_stateless_stream_with_engine(
            config,
            Arc::clone(&state),
            None,
            engine,
            ReconnectPolicy::default(),
            Some(1),
        )
        .await
        .expect("runner should publish liquidation");

        let latest = state.latest().await.expect("latest event");
        let StreamEnvelope::Liquidation(latest) = latest else {
            panic!("expected liquidation envelope");
        };
        assert_eq!(latest.event, "allLiquidation");
        assert_eq!(latest.recovery_mode, "startup");
        assert_eq!(latest.engine.phase, ccxt_flux_core::EnginePhase::Live);
        assert_eq!(latest.liquidation.symbol, "BTCUSDT");
        assert_eq!(latest.liquidation.side, "Buy");
        assert_eq!(
            latest.liquidation.bankruptcy_price,
            Decimal::from_str_exact("16578.50").unwrap()
        );

        let state = handle.lock().expect("handle lock");
        assert_eq!(state.connect_calls, 1);
        assert_eq!(state.sent_requests.len(), 1);
    }
}
