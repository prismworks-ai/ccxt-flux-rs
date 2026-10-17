use ccxt_flux_adapters::{BybitAdapter, BybitMarketCategory};
use ccxt_flux_core::{
    AdapterError, AsyncMarketDataEngine, BTreeOrderBookProjector, EngineHealth, EnginePhase,
    GapRecoveryPolicy, HttpOrderBookSnapshotClient, HydrationConfig, HydrationDecision, OrderBook,
    OrderBookBootstrap, OrderBookHydrator, ReconnectPolicy, ReconnectState, RecoveryMode,
    SequencingMode, StreamSubscription, TokioWebSocketConnection,
};
use tokio::time::{Duration, Instant, timeout};

#[tokio::test]
#[ignore = "requires live Bybit network"]
async fn bybit_live_bootstrap_and_receive_updates() -> Result<(), AdapterError> {
    let mut engine = build_engine();
    let subscription = build_subscription();
    let mut health = EngineHealth::default();
    let mut reconnect_state = build_reconnect_state();

    let OrderBookBootstrap {
        mut hydrator,
        outcome,
    } = timeout(
        Duration::from_secs(20),
        engine.establish_order_book(
            &subscription,
            || build_hydrator(false),
            &mut health,
            &mut reconnect_state,
            RecoveryMode::Startup,
            "live bootstrap test",
        ),
    )
    .await
    .unwrap_or_else(|error| panic!("bootstrap timeout: {error}; health: {health:?}"))?;

    assert_eq!(outcome.decision, HydrationDecision::Applied);
    assert_eq!(health.phase, EnginePhase::Live);

    let outcomes = timeout(
        Duration::from_secs(10),
        engine.next_hydration_updates(&mut hydrator),
    )
    .await
    .expect("update timeout")?
    .expect("stream should remain open");
    assert!(!outcomes.is_empty());

    engine.close().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires live Bybit network"]
async fn bybit_live_reconnect_and_resync_rebootstrap() -> Result<(), AdapterError> {
    let mut engine = build_engine();
    let subscription = build_subscription();
    let mut health = EngineHealth::default();
    let mut reconnect_state = build_reconnect_state();

    let _startup_bootstrap = timeout(
        Duration::from_secs(20),
        engine.establish_order_book(
            &subscription,
            || build_hydrator(false),
            &mut health,
            &mut reconnect_state,
            RecoveryMode::Startup,
            "live reconnect test startup",
        ),
    )
    .await
    .unwrap_or_else(|error| panic!("startup timeout: {error}; health: {health:?}"))?;

    engine.close().await?;

    let reconnect_bootstrap = timeout(
        Duration::from_secs(20),
        engine.establish_order_book(
            &subscription,
            || build_hydrator(false),
            &mut health,
            &mut reconnect_state,
            RecoveryMode::Reconnect,
            "live reconnect test reconnect",
        ),
    )
    .await
    .unwrap_or_else(|error| panic!("reconnect timeout: {error}; health: {health:?}"))?;
    let hydrator = reconnect_bootstrap.hydrator;

    assert_eq!(
        reconnect_bootstrap.outcome.decision,
        HydrationDecision::Applied
    );
    assert_eq!(health.phase, EnginePhase::Live);
    assert!(health.successful_reconnects >= 1);

    let template = hydrator.template().cloned().expect("bootstrapped template");
    let mut strict_hydrator = build_hydrator(true);
    strict_hydrator.ingest_snapshot(template.clone())?;

    let mut invalid_delta = template;
    if let Some(sequence) = invalid_delta.sequence {
        invalid_delta.sequence = Some(sequence + 100);
    } else if let Some(nonce) = invalid_delta.nonce {
        invalid_delta.nonce = Some(nonce + 100);
    } else {
        panic!("live Bybit snapshot did not contain sequence or nonce");
    }

    let resync_outcome = strict_hydrator.ingest_delta(invalid_delta)?;
    assert_eq!(resync_outcome.decision, HydrationDecision::ResyncRequired);

    let resync_bootstrap = timeout(
        Duration::from_secs(20),
        engine.establish_order_book(
            &subscription,
            || build_hydrator(false),
            &mut health,
            &mut reconnect_state,
            RecoveryMode::Resync,
            "live reconnect test resync",
        ),
    )
    .await
    .unwrap_or_else(|error| panic!("resync timeout: {error}; health: {health:?}"))?;

    assert_eq!(
        resync_bootstrap.outcome.decision,
        HydrationDecision::Applied
    );
    assert_eq!(health.phase, EnginePhase::Live);
    assert!(health.resync_count >= 1);

    engine.close().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires live Bybit network and extended runtime"]
async fn bybit_live_soak_maintains_live_book_for_window() -> Result<(), AdapterError> {
    let mut engine = build_engine();
    let subscription = build_subscription();
    let mut health = EngineHealth::default();
    let mut reconnect_state = build_reconnect_state();

    let OrderBookBootstrap { mut hydrator, .. } = timeout(
        Duration::from_secs(20),
        engine.establish_order_book(
            &subscription,
            || build_hydrator(false),
            &mut health,
            &mut reconnect_state,
            RecoveryMode::Startup,
            "live soak bootstrap",
        ),
    )
    .await
    .unwrap_or_else(|error| panic!("bootstrap timeout: {error}; health: {health:?}"))?;

    let soak_secs = std::env::var("CCXT_FLUX_BYBIT_SOAK_SECS")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(30);
    let deadline = Instant::now() + Duration::from_secs(soak_secs);
    let mut applied_updates = 0usize;

    while Instant::now() < deadline {
        let outcomes = timeout(
            Duration::from_secs(10),
            engine.next_hydration_updates(&mut hydrator),
        )
        .await
        .expect("soak update timeout")?
        .expect("stream should remain open during soak");

        for outcome in outcomes {
            assert_ne!(outcome.decision, HydrationDecision::ResyncRequired);
            if outcome.decision == HydrationDecision::Applied {
                applied_updates += 1;
            }
        }
    }

    assert!(
        applied_updates > 0,
        "expected at least one applied update during soak"
    );
    assert_eq!(health.phase, EnginePhase::Live);

    engine.close().await?;
    Ok(())
}

fn build_engine() -> AsyncMarketDataEngine<
    BybitAdapter,
    TokioWebSocketConnection,
    HttpOrderBookSnapshotClient<fn(&str, &str) -> Result<OrderBook, AdapterError>>,
> {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("ccxt_flux_core=info")),
        )
        .with_test_writer()
        .try_init();
    let adapter = BybitAdapter::new(BybitMarketCategory::Spot, false);
    let connection = TokioWebSocketConnection::new();
    let snapshot_client = HttpOrderBookSnapshotClient::new(
        adapter.rest_base_url(),
        parse_bybit_snapshot as fn(&str, &str) -> Result<OrderBook, AdapterError>,
    );

    AsyncMarketDataEngine::new(adapter, connection, snapshot_client)
}

fn build_subscription() -> StreamSubscription {
    let symbol = std::env::var("CCXT_FLUX_BYBIT_SYMBOL").unwrap_or_else(|_| "BTCUSDT".to_string());
    StreamSubscription::order_book(symbol, 50)
}

fn build_hydrator(require_strict_increment: bool) -> OrderBookHydrator<BTreeOrderBookProjector> {
    OrderBookHydrator::new(
        HydrationConfig {
            sequencing: SequencingMode::CrossSequence,
            gap_recovery: GapRecoveryPolicy::RefetchSnapshot,
            max_buffered_deltas: 1_024,
            require_strict_increment,
        },
        BTreeOrderBookProjector::default(),
    )
}

fn build_reconnect_state() -> ReconnectState {
    ReconnectState::new(ReconnectPolicy {
        initial_delay: Duration::from_millis(250),
        max_delay: Duration::from_secs(2),
        multiplier: 2,
    })
}

fn parse_bybit_snapshot(_path: &str, body: &str) -> Result<OrderBook, AdapterError> {
    BybitAdapter::parse_orderbook_snapshot_response(body)
}
