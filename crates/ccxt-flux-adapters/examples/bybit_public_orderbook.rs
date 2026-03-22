use ccxt_flux_adapters::{BybitAdapter, BybitMarketCategory};
use ccxt_flux_core::{
    AdapterDescriptor, AdapterError, AsyncMarketDataEngine, BTreeOrderBookProjector, EngineHealth,
    GapRecoveryPolicy, HttpOrderBookSnapshotClient, HydrationConfig, HydrationDecision,
    HydrationOutcome, JsonlPayloadCapture, OrderBook, OrderBookBootstrap, OrderBookHydrator,
    ReconnectPolicy, ReconnectState, RecoveryMode, SequencingMode, StreamSubscription,
    TokioWebSocketConnection,
};
use metrics_exporter_prometheus::PrometheusBuilder;
use std::{env, net::SocketAddr, path::PathBuf, sync::Arc, time::Duration};
use tracing::{info, warn};
use tracing_subscriber::{EnvFilter, fmt};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse()?;
    init_tracing(&cli)?;
    init_metrics(&cli)?;

    let adapter = BybitAdapter::new(cli.category, cli.testnet);
    let subscription = build_subscription(&cli);
    let capture = cli
        .capture_file
        .as_ref()
        .map(JsonlPayloadCapture::create)
        .transpose()?
        .map(Arc::new);
    let connection = TokioWebSocketConnection::new();
    let snapshot_client = {
        let capture = capture.clone();
        let symbol = subscription.market.exchange_symbol.clone();
        HttpOrderBookSnapshotClient::new(adapter.rest_base_url(), parse_bybit_snapshot)
            .with_capture_hook(move |path, body| {
                if let Some(capture) = &capture {
                    if let Err(error) = capture.record_snapshot(
                        "bybit",
                        Some(&symbol),
                        Some("orderbook"),
                        path,
                        body,
                    ) {
                        warn!(path, error = %error, "failed to capture snapshot payload");
                    }
                }
            })
    };
    let mut engine = AsyncMarketDataEngine::new(adapter, connection, snapshot_client);
    let mut health = EngineHealth::default();
    let mut reconnect_state = ReconnectState::new(ReconnectPolicy {
        initial_delay: cli.reconnect_initial_delay,
        max_delay: cli.reconnect_max_delay,
        multiplier: 2,
    });
    let OrderBookBootstrap {
        mut hydrator,
        outcome,
    } = establish_and_log(
        &mut engine,
        &subscription,
        &mut health,
        &mut reconnect_state,
        RecoveryMode::Startup,
        "initial bootstrap",
    )
    .await?;
    log_book_update(&hydrator, &outcome, &health);
    let mut applied_updates = 0usize;
    let mut forced_reconnect_done = false;
    let mut forced_resync_done = false;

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
                    Err(err) => {
                        let bootstrap = establish_and_log(
                            &mut engine,
                            &subscription,
                            &mut health,
                            &mut reconnect_state,
                            RecoveryMode::Reconnect,
                            &format!("parse/apply error: {err}"),
                        )
                        .await?;
                        hydrator = bootstrap.hydrator;
                        log_book_update(&hydrator, &bootstrap.outcome, &health);
                        continue;
                    }
                };

                for outcome in outcomes {
                    if outcome.decision == HydrationDecision::ResyncRequired {
                        warn!(
                            exchange = engine.adapter().exchange_id(),
                            symbol = subscription.market.exchange_symbol.as_str(),
                            "hydration requested resync; re-establishing stream"
                        );
                        let bootstrap = establish_and_log(
                            &mut engine,
                            &subscription,
                            &mut health,
                            &mut reconnect_state,
                            RecoveryMode::Resync,
                            "hydration requested resync",
                        )
                        .await?;
                        hydrator = bootstrap.hydrator;
                        log_book_update(&hydrator, &bootstrap.outcome, &health);
                        break;
                    }

                    if outcome.decision == HydrationDecision::Applied {
                        applied_updates = applied_updates.saturating_add(1);
                    }
                    log_book_update(&hydrator, &outcome, &health);

                    if !forced_reconnect_done
                        && cli
                            .force_reconnect_after_updates
                            .is_some_and(|threshold| applied_updates >= threshold)
                    {
                        forced_reconnect_done = true;
                        warn!(
                            exchange = engine.adapter().exchange_id(),
                            symbol = subscription.market.exchange_symbol.as_str(),
                            applied_updates,
                            "forcing reconnect after configured update threshold"
                        );
                        engine.close().await?;
                        let bootstrap = establish_and_log(
                            &mut engine,
                            &subscription,
                            &mut health,
                            &mut reconnect_state,
                            RecoveryMode::Reconnect,
                            "forced reconnect after configured update threshold",
                        )
                        .await?;
                        hydrator = bootstrap.hydrator;
                        log_book_update(&hydrator, &bootstrap.outcome, &health);
                        break;
                    }

                    if !forced_resync_done
                        && cli
                            .force_resync_after_updates
                            .is_some_and(|threshold| applied_updates >= threshold)
                    {
                        forced_resync_done = true;
                        warn!(
                            exchange = engine.adapter().exchange_id(),
                            symbol = subscription.market.exchange_symbol.as_str(),
                            applied_updates,
                            "forcing resync after configured update threshold"
                        );
                        let bootstrap = establish_and_log(
                            &mut engine,
                            &subscription,
                            &mut health,
                            &mut reconnect_state,
                            RecoveryMode::Resync,
                            "forced resync after configured update threshold",
                        )
                        .await?;
                        hydrator = bootstrap.hydrator;
                        log_book_update(&hydrator, &bootstrap.outcome, &health);
                        break;
                    }
                }
            }
            Ok(None) => {
                let bootstrap = establish_and_log(
                    &mut engine,
                    &subscription,
                    &mut health,
                    &mut reconnect_state,
                    RecoveryMode::Reconnect,
                    "stream closed",
                )
                .await?;
                hydrator = bootstrap.hydrator;
                log_book_update(&hydrator, &bootstrap.outcome, &health);
            }
            Err(err) => {
                let bootstrap = establish_and_log(
                    &mut engine,
                    &subscription,
                    &mut health,
                    &mut reconnect_state,
                    RecoveryMode::Reconnect,
                    &format!("stream error: {err}"),
                )
                .await?;
                hydrator = bootstrap.hydrator;
                log_book_update(&hydrator, &bootstrap.outcome, &health);
            }
        }
    }
}

async fn establish_and_log<P>(
    engine: &mut AsyncMarketDataEngine<
        BybitAdapter,
        TokioWebSocketConnection,
        HttpOrderBookSnapshotClient<P>,
    >,
    subscription: &StreamSubscription,
    health: &mut EngineHealth,
    reconnect_state: &mut ReconnectState,
    recovery_mode: RecoveryMode,
    reason: &str,
) -> Result<OrderBookBootstrap<BTreeOrderBookProjector>, AdapterError>
where
    P: Fn(&str, &str) -> Result<OrderBook, AdapterError> + Send + Sync,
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
        failures = health.consecutive_failures,
        recovered = health.successful_reconnects,
        resyncs = health.resync_count,
        "order book established"
    );

    Ok(bootstrap)
}

fn log_book_update(
    hydrator: &OrderBookHydrator<BTreeOrderBookProjector>,
    outcome: &HydrationOutcome,
    health: &EngineHealth,
) {
    if let Some(template) = hydrator.template() {
        let book = hydrator.projector().snapshot(template);
        let best_bid = book.bids.first();
        let best_ask = book.asks.first();
        info!(
            phase = ?health.phase,
            decision = ?outcome.decision,
            status = ?outcome.state.status,
            sequence = ?book.sequence,
            best_bid = ?best_bid.map(|level| (level.price, level.amount)),
            best_ask = ?best_ask.map(|level| (level.price, level.amount)),
            "hydration update"
        );
    } else {
        info!(
            phase = ?health.phase,
            decision = ?outcome.decision,
            status = ?outcome.state.status,
            "hydration update without projected template"
        );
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

fn build_subscription(cli: &Cli) -> StreamSubscription {
    let subscription = StreamSubscription::order_book(cli.symbol.clone(), cli.depth);

    match cli.category {
        BybitMarketCategory::Spot => subscription,
        BybitMarketCategory::Linear => {
            subscription.with_market_type(ccxt_flux_core::MarketType::PerpetualLinear)
        }
        BybitMarketCategory::Inverse => {
            subscription.with_market_type(ccxt_flux_core::MarketType::PerpetualInverse)
        }
        BybitMarketCategory::Option => {
            subscription.with_market_type(ccxt_flux_core::MarketType::Option)
        }
    }
}

fn parse_bybit_snapshot(_path: &str, body: &str) -> Result<OrderBook, AdapterError> {
    BybitAdapter::parse_orderbook_snapshot_response(body)
}

#[derive(Debug, Clone)]
struct Cli {
    symbol: String,
    depth: u16,
    category: BybitMarketCategory,
    testnet: bool,
    json_logs: bool,
    prometheus_listen: Option<SocketAddr>,
    capture_file: Option<PathBuf>,
    reconnect_initial_delay: Duration,
    reconnect_max_delay: Duration,
    force_reconnect_after_updates: Option<usize>,
    force_resync_after_updates: Option<usize>,
}

impl Cli {
    fn parse() -> Result<Self, Box<dyn std::error::Error>> {
        let mut symbol = String::from("BTCUSDT");
        let mut depth: u16 = 50;
        let mut category = BybitMarketCategory::Spot;
        let mut testnet = false;
        let mut json_logs = false;
        let mut prometheus_listen = None;
        let mut capture_file = None;
        let mut reconnect_initial_delay = Duration::from_millis(1_000);
        let mut reconnect_max_delay = Duration::from_secs(15);
        let mut force_reconnect_after_updates = None;
        let mut force_resync_after_updates = None;

        let mut args = env::args().skip(1);
        while let Some(arg) = args.next() {
            match arg.as_str() {
                "--symbol" => {
                    symbol = args.next().ok_or("missing value for --symbol")?;
                }
                "--depth" => {
                    depth = args.next().ok_or("missing value for --depth")?.parse()?;
                }
                "--category" => {
                    category = parse_category(&args.next().ok_or("missing value for --category")?)?;
                }
                "--testnet" => {
                    testnet = true;
                }
                "--json-logs" => {
                    json_logs = true;
                }
                "--prometheus-listen" => {
                    let address = args.next().ok_or("missing value for --prometheus-listen")?;
                    prometheus_listen = Some(address.parse()?);
                }
                "--capture-file" => {
                    capture_file = Some(PathBuf::from(
                        args.next().ok_or("missing value for --capture-file")?,
                    ));
                }
                "--reconnect-delay-ms" => {
                    let delay_ms: u64 = args
                        .next()
                        .ok_or("missing value for --reconnect-delay-ms")?
                        .parse()?;
                    reconnect_initial_delay = Duration::from_millis(delay_ms);
                }
                "--reconnect-max-delay-ms" => {
                    let delay_ms: u64 = args
                        .next()
                        .ok_or("missing value for --reconnect-max-delay-ms")?
                        .parse()?;
                    reconnect_max_delay = Duration::from_millis(delay_ms);
                }
                "--force-reconnect-after-updates" => {
                    force_reconnect_after_updates = Some(
                        args.next()
                            .ok_or("missing value for --force-reconnect-after-updates")?
                            .parse()?,
                    );
                }
                "--force-resync-after-updates" => {
                    force_resync_after_updates = Some(
                        args.next()
                            .ok_or("missing value for --force-resync-after-updates")?
                            .parse()?,
                    );
                }
                "--help" | "-h" => {
                    print_help();
                    std::process::exit(0);
                }
                other => {
                    return Err(format!("unknown argument: {other}").into());
                }
            }
        }

        Ok(Self {
            symbol,
            depth,
            category,
            testnet,
            json_logs,
            prometheus_listen,
            capture_file,
            reconnect_initial_delay,
            reconnect_max_delay,
            force_reconnect_after_updates,
            force_resync_after_updates,
        })
    }
}

fn parse_category(value: &str) -> Result<BybitMarketCategory, Box<dyn std::error::Error>> {
    match value {
        "spot" => Ok(BybitMarketCategory::Spot),
        "linear" => Ok(BybitMarketCategory::Linear),
        "inverse" => Ok(BybitMarketCategory::Inverse),
        "option" => Ok(BybitMarketCategory::Option),
        other => Err(format!("unsupported category: {other}").into()),
    }
}

fn print_help() {
    println!("Usage:");
    println!("  cargo run -p ccxt-flux-adapters --example bybit_public_orderbook -- [options]");
    println!();
    println!("Options:");
    println!("  --symbol <SYMBOL>               Exchange symbol, default BTCUSDT");
    println!("  --depth <DEPTH>                 Order book depth, default 50");
    println!("  --category <spot|linear|inverse|option>");
    println!("                                 Market category, default spot");
    println!("  --testnet                       Use Bybit testnet");
    println!("  --json-logs                     Emit JSON logs via tracing-subscriber");
    println!("  --prometheus-listen <ADDR>      Start Prometheus exporter, e.g. 127.0.0.1:9000");
    println!(
        "  --capture-file <PATH>           Append raw websocket and snapshot payloads as JSONL"
    );
    println!("  --reconnect-delay-ms <MILLIS>   Initial reconnect delay, default 1000");
    println!("  --reconnect-max-delay-ms <MS>   Max reconnect delay, default 15000");
    println!(
        "  --force-reconnect-after-updates <N>  Force one local reconnect after N applied updates"
    );
    println!(
        "  --force-resync-after-updates <N>     Force one local resync after N applied updates"
    );
}

fn init_tracing(cli: &Cli) -> Result<(), Box<dyn std::error::Error>> {
    let env_filter = EnvFilter::try_from_default_env()
        .or_else(|_| EnvFilter::try_new("info,ccxt_flux_core=debug,ccxt_flux_adapters=info"))?;
    let builder = fmt().with_env_filter(env_filter).with_target(false);

    if cli.json_logs {
        builder.json().init();
    } else {
        builder.compact().init();
    }

    Ok(())
}

fn init_metrics(cli: &Cli) -> Result<(), Box<dyn std::error::Error>> {
    if let Some(listen_addr) = cli.prometheus_listen {
        PrometheusBuilder::new()
            .with_http_listener(listen_addr)
            .install()
            .map_err(|err| format!("failed to install prometheus exporter: {err}"))?;
        info!(listen = %listen_addr, "prometheus exporter installed");
    }

    Ok(())
}
