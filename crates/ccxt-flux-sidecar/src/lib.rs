pub mod api;
pub mod bybit;
pub mod cli;
pub mod output;
pub mod registry;
pub mod server;

use crate::{
    cli::{Cli, ExchangeKind, ResolvedConfig, StreamConfig},
    output::{OutputSink, build_output_sinks},
    registry::{SidecarRegistry, StreamState},
};
use ccxt_flux_core::{AdapterError, JsonlPayloadCapture, ReconnectPolicy};
use clap::Parser;
use std::{future::Future, sync::Arc, time::Duration};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tracing::{error, info};
use tracing_subscriber::{EnvFilter, fmt};

pub async fn run() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse();
    let config = cli.resolve()?;
    init_tracing(config.json_logs)?;
    init_metrics(config.prometheus_listen)?;

    let setup = build_runtime_setup(&config)?;
    let registry = Arc::clone(&setup.registry);
    let _handles = spawn_stream_tasks(
        setup.stream_configs,
        setup.states,
        setup.shared_capture,
        setup.reconnect_policy,
        dispatch_stream,
    );

    let app = server::build_router(registry);
    let listener = TcpListener::bind(config.listen).await?;
    info!(listen = %listener.local_addr()?, "ccxt-flux sidecar listening");
    axum::serve(listener, app).await?;
    Ok(())
}

struct RuntimeSetup {
    stream_configs: Vec<StreamConfig>,
    states: Vec<Arc<StreamState>>,
    registry: Arc<SidecarRegistry>,
    shared_capture: Option<Arc<JsonlPayloadCapture>>,
    reconnect_policy: ReconnectPolicy,
}

fn build_runtime_setup(config: &ResolvedConfig) -> Result<RuntimeSetup, AdapterError> {
    let stream_configs = config.stream_configs.clone();
    let outputs = build_output_sinks(&config.outputs)
        .map_err(|error| AdapterError::InvalidConfiguration(error.to_string()))?;
    let states = build_stream_states(&stream_configs, outputs);
    let registry = Arc::new(SidecarRegistry::new(states.clone()));

    Ok(RuntimeSetup {
        stream_configs,
        states,
        registry,
        shared_capture: build_shared_capture(config)?,
        reconnect_policy: reconnect_policy_from_config(config),
    })
}

fn build_stream_states(
    stream_configs: &[StreamConfig],
    outputs: Vec<Arc<OutputSink>>,
) -> Vec<Arc<StreamState>> {
    stream_configs
        .iter()
        .map(|config| {
            Arc::new(StreamState::with_outputs(
                config.descriptor(),
                outputs.clone(),
            ))
        })
        .collect()
}

fn build_shared_capture(
    config: &ResolvedConfig,
) -> Result<Option<Arc<JsonlPayloadCapture>>, AdapterError> {
    config
        .capture_file
        .as_ref()
        .map(JsonlPayloadCapture::create)
        .transpose()
        .map_err(|error| AdapterError::InvalidConfiguration(error.to_string()))
        .map(|capture| capture.map(Arc::new))
}

fn reconnect_policy_from_config(config: &ResolvedConfig) -> ReconnectPolicy {
    ReconnectPolicy {
        initial_delay: Duration::from_millis(config.reconnect_delay_ms),
        max_delay: Duration::from_millis(config.reconnect_max_delay_ms),
        multiplier: 2,
    }
}

fn spawn_stream_tasks<F, Fut>(
    stream_configs: Vec<StreamConfig>,
    states: Vec<Arc<StreamState>>,
    shared_capture: Option<Arc<JsonlPayloadCapture>>,
    reconnect_policy: ReconnectPolicy,
    runner: F,
) -> Vec<JoinHandle<()>>
where
    F: Fn(StreamConfig, Arc<StreamState>, Option<Arc<JsonlPayloadCapture>>, ReconnectPolicy) -> Fut
        + Clone
        + Send
        + Sync
        + 'static,
    Fut: Future<Output = Result<(), AdapterError>> + Send + 'static,
{
    stream_configs
        .into_iter()
        .zip(states)
        .map(|(config, state)| {
            let capture = shared_capture.clone();
            let reconnect_policy = reconnect_policy.clone();
            let runner = runner.clone();
            tokio::spawn(async move {
                if let Err(error) = runner(config, state, capture, reconnect_policy).await {
                    error!(error = %error, "stream task exited");
                }
            })
        })
        .collect()
}

async fn dispatch_stream(
    config: StreamConfig,
    state: Arc<StreamState>,
    capture: Option<Arc<JsonlPayloadCapture>>,
    reconnect_policy: ReconnectPolicy,
) -> Result<(), AdapterError> {
    match config.exchange {
        ExchangeKind::Bybit => bybit::run_stream(config, state, capture, reconnect_policy).await,
    }
}

fn init_tracing(json_logs: bool) -> Result<(), Box<dyn std::error::Error>> {
    let env_filter = EnvFilter::try_from_default_env().or_else(|_| {
        EnvFilter::try_new(
            "info,ccxt_flux_core=debug,ccxt_flux_adapters=info,ccxt_flux_sidecar=info",
        )
    })?;
    let builder = fmt().with_env_filter(env_filter).with_target(false);

    if json_logs {
        builder.json().init();
    } else {
        builder.compact().init();
    }

    Ok(())
}

fn init_metrics(
    prometheus_listen: Option<std::net::SocketAddr>,
) -> Result<(), Box<dyn std::error::Error>> {
    if let Some(listen_addr) = prometheus_listen {
        metrics_exporter_prometheus::PrometheusBuilder::new()
            .with_http_listener(listen_addr)
            .install()
            .map_err(|err| format!("failed to install prometheus exporter: {err}"))?;
        info!(listen = %listen_addr, "prometheus exporter installed");
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{
        build_runtime_setup, build_stream_states, reconnect_policy_from_config, spawn_stream_tasks,
    };
    use crate::{
        cli::{Cli, ResolvedConfig},
        output::OutputConfig,
        registry::SidecarRegistry,
    };
    use clap::Parser;
    use std::{
        path::PathBuf,
        sync::Arc,
        time::{Duration, SystemTime, UNIX_EPOCH},
    };
    use tokio::sync::mpsc;

    #[test]
    fn runtime_setup_builds_registry_capture_and_policy() {
        let capture_path = unique_capture_path();
        let cli = Cli::parse_from([
            "ccxt-flux-sidecar",
            "--stream",
            "bybit:spot:BTCUSDT:orderbook:50",
            "--stream",
            "bybit:linear:ETHUSDT:orderbook:200",
            "--capture-file",
            capture_path.to_str().expect("capture path"),
            "--reconnect-delay-ms",
            "250",
            "--reconnect-max-delay-ms",
            "2500",
        ]);

        let setup =
            build_runtime_setup(&cli.resolve().expect("resolved config")).expect("runtime setup");
        assert_eq!(setup.stream_configs.len(), 2);
        assert_eq!(setup.states.len(), 2);
        assert!(setup.shared_capture.is_some());
        assert_eq!(
            setup.reconnect_policy.initial_delay,
            Duration::from_millis(250)
        );
        assert_eq!(
            setup.reconnect_policy.max_delay,
            Duration::from_millis(2500)
        );
        assert_eq!(
            setup
                .registry
                .primary_stream()
                .expect("primary stream")
                .descriptor()
                .id,
            "bybit-spot-btcusdt-orderbook-50"
        );

        let _ = std::fs::remove_file(capture_path);
    }

    #[test]
    fn reconnect_policy_helper_matches_cli() {
        let cli = Cli::parse_from([
            "ccxt-flux-sidecar",
            "--reconnect-delay-ms",
            "750",
            "--reconnect-max-delay-ms",
            "9000",
        ]);

        let policy = reconnect_policy_from_config(&cli.resolve().expect("resolved config"));
        assert_eq!(policy.initial_delay, Duration::from_millis(750));
        assert_eq!(policy.max_delay, Duration::from_millis(9000));
        assert_eq!(policy.multiplier, 2);
    }

    #[tokio::test]
    async fn spawns_runner_for_each_stream_config() {
        let cli = Cli::parse_from([
            "ccxt-flux-sidecar",
            "--stream",
            "bybit:spot:BTCUSDT:orderbook:50",
            "--stream",
            "bybit:linear:ETHUSDT:orderbook:200",
        ]);
        let resolved = cli.resolve().expect("resolved config");
        let configs = resolved.stream_configs.clone();
        let states = build_stream_states(&configs, Vec::new());
        let registry = Arc::new(SidecarRegistry::new(states.clone()));
        assert_eq!(registry.list_descriptors().len(), 2);

        let (tx, mut rx) = mpsc::channel(4);
        let handles = spawn_stream_tasks(
            configs,
            states,
            None,
            reconnect_policy_from_config(&resolved),
            move |config, state, capture, reconnect_policy| {
                let tx = tx.clone();
                async move {
                    tx.send((
                        config.id,
                        state.descriptor().id.clone(),
                        capture.is_some(),
                        reconnect_policy.initial_delay,
                    ))
                    .await
                    .expect("send test record");
                    Ok(())
                }
            },
        );

        for handle in handles {
            handle.await.expect("join spawned task");
        }

        let mut seen = Vec::new();
        while let Ok(record) = rx.try_recv() {
            seen.push(record);
        }
        seen.sort_by(|left, right| left.0.cmp(&right.0));

        assert_eq!(seen.len(), 2);
        assert_eq!(seen[0].0, "bybit-linear-ethusdt-orderbook-200");
        assert_eq!(seen[0].0, seen[0].1);
        assert!(!seen[0].2);
        assert_eq!(seen[1].0, "bybit-spot-btcusdt-orderbook-50");
        assert_eq!(seen[1].0, seen[1].1);
    }

    fn unique_capture_path() -> PathBuf {
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("time")
            .as_nanos();
        std::env::temp_dir().join(format!(
            "ccxt-flux-sidecar-test-{}-{timestamp}.jsonl",
            std::process::id()
        ))
    }

    #[tokio::test]
    async fn runtime_setup_builds_output_sinks_from_resolved_config() {
        let path = std::env::temp_dir().join("ccxt-flux-sidecar-runtime-test.sock");
        let config = ResolvedConfig {
            listen: "127.0.0.1:9001".parse().unwrap(),
            stream_configs: vec![
                Cli::parse_from([
                    "ccxt-flux-sidecar",
                    "--stream",
                    "bybit:spot:BTCUSDT:orderbook:50",
                ])
                .stream_configs()
                .expect("stream configs")
                .remove(0),
            ],
            outputs: vec![OutputConfig::Unix { path: path.clone() }],
            json_logs: false,
            prometheus_listen: None,
            capture_file: None,
            reconnect_delay_ms: 100,
            reconnect_max_delay_ms: 200,
        };

        let setup = build_runtime_setup(&config).expect("runtime setup");
        assert_eq!(setup.states.len(), 1);
        assert_eq!(setup.stream_configs.len(), 1);

        let _ = std::fs::remove_file(path);
    }
}
