use crate::{
    adapter::StreamChannel,
    hydration::HydrationDecision,
    runtime::{EngineHealth, EnginePhase, RecoveryMode},
};
use metrics::{counter, gauge, histogram};
use tokio::time::Duration;

pub const METRIC_WS_CONNECT_ATTEMPTS: &str = "ccxt_flux_ws_connect_attempts_total";
pub const METRIC_WS_CONNECT_SUCCESSES: &str = "ccxt_flux_ws_connect_successes_total";
pub const METRIC_WS_CONNECT_FAILURES: &str = "ccxt_flux_ws_connect_failures_total";
pub const METRIC_WS_MESSAGES_TOTAL: &str = "ccxt_flux_ws_messages_total";
pub const METRIC_WS_MESSAGE_BYTES: &str = "ccxt_flux_ws_message_bytes";
pub const METRIC_SNAPSHOT_FETCH_DURATION: &str = "ccxt_flux_snapshot_fetch_duration_seconds";
pub const METRIC_SNAPSHOT_FETCH_FAILURES: &str = "ccxt_flux_snapshot_fetch_failures_total";
pub const METRIC_RECOVERY_BACKOFF: &str = "ccxt_flux_recovery_backoff_seconds";
pub const METRIC_HYDRATION_OUTCOMES: &str = "ccxt_flux_hydration_outcomes_total";
pub const METRIC_ENGINE_PHASE: &str = "ccxt_flux_engine_phase";
pub const METRIC_ENGINE_CONSECUTIVE_FAILURES: &str = "ccxt_flux_engine_consecutive_failures";
pub const METRIC_ENGINE_RESYNCS: &str = "ccxt_flux_engine_resyncs_total";
pub const METRIC_ENGINE_RECOVERIES: &str = "ccxt_flux_engine_recoveries_total";

pub fn record_ws_connect_attempt(exchange: &str, channel: &str) {
    counter!(
        METRIC_WS_CONNECT_ATTEMPTS,
        "exchange" => exchange.to_string(),
        "channel" => channel.to_string()
    )
    .increment(1);
}

pub fn record_ws_connect_success(exchange: &str, channel: &str) {
    counter!(
        METRIC_WS_CONNECT_SUCCESSES,
        "exchange" => exchange.to_string(),
        "channel" => channel.to_string()
    )
    .increment(1);
}

pub fn record_ws_connect_failure(exchange: &str, channel: &str, mode: RecoveryMode) {
    counter!(
        METRIC_WS_CONNECT_FAILURES,
        "exchange" => exchange.to_string(),
        "channel" => channel.to_string(),
        "mode" => recovery_mode_name(mode).to_string()
    )
    .increment(1);
}

pub fn record_snapshot_fetch(
    exchange: &str,
    symbol: &str,
    channel: &str,
    duration: Duration,
    success: bool,
) {
    histogram!(
        METRIC_SNAPSHOT_FETCH_DURATION,
        "exchange" => exchange.to_string(),
        "symbol" => symbol.to_string(),
        "channel" => channel.to_string(),
        "success" => success.to_string()
    )
    .record(duration.as_secs_f64());

    if !success {
        counter!(
            METRIC_SNAPSHOT_FETCH_FAILURES,
            "exchange" => exchange.to_string(),
            "symbol" => symbol.to_string(),
            "channel" => channel.to_string()
        )
        .increment(1);
    }
}

pub fn record_recovery_backoff(
    exchange: &str,
    symbol: &str,
    channel: &str,
    mode: RecoveryMode,
    attempts: u32,
    delay: Duration,
) {
    histogram!(
        METRIC_RECOVERY_BACKOFF,
        "exchange" => exchange.to_string(),
        "symbol" => symbol.to_string(),
        "channel" => channel.to_string(),
        "mode" => recovery_mode_name(mode).to_string(),
        "attempt" => attempts.to_string()
    )
    .record(delay.as_secs_f64());
}

pub fn record_hydration_outcome(
    exchange: &str,
    symbol: &str,
    channel: &str,
    decision: HydrationDecision,
) {
    counter!(
        METRIC_HYDRATION_OUTCOMES,
        "exchange" => exchange.to_string(),
        "symbol" => symbol.to_string(),
        "channel" => channel.to_string(),
        "decision" => hydration_decision_name(decision).to_string()
    )
    .increment(1);
}

pub fn update_engine_health(exchange: &str, symbol: &str, channel: &str, health: &EngineHealth) {
    gauge!(
        METRIC_ENGINE_PHASE,
        "exchange" => exchange.to_string(),
        "symbol" => symbol.to_string(),
        "channel" => channel.to_string()
    )
    .set(engine_phase_value(health.phase));

    gauge!(
        METRIC_ENGINE_CONSECUTIVE_FAILURES,
        "exchange" => exchange.to_string(),
        "symbol" => symbol.to_string(),
        "channel" => channel.to_string()
    )
    .set(health.consecutive_failures as f64);

    counter!(
        METRIC_ENGINE_RESYNCS,
        "exchange" => exchange.to_string(),
        "symbol" => symbol.to_string(),
        "channel" => channel.to_string()
    )
    .absolute(health.resync_count);

    counter!(
        METRIC_ENGINE_RECOVERIES,
        "exchange" => exchange.to_string(),
        "symbol" => symbol.to_string(),
        "channel" => channel.to_string()
    )
    .absolute(health.successful_reconnects);
}

pub fn record_ws_message(exchange: &str, channel: &str, size_bytes: usize) {
    counter!(
        METRIC_WS_MESSAGES_TOTAL,
        "exchange" => exchange.to_string(),
        "channel" => channel.to_string()
    )
    .increment(1);

    histogram!(
        METRIC_WS_MESSAGE_BYTES,
        "exchange" => exchange.to_string(),
        "channel" => channel.to_string()
    )
    .record(size_bytes as f64);
}

pub fn stream_channel_name(channel: &StreamChannel) -> &'static str {
    match channel {
        StreamChannel::Trade => "trade",
        StreamChannel::Ticker => "ticker",
        StreamChannel::Kline { .. } => "kline",
        StreamChannel::AllLiquidation => "allLiquidation",
        StreamChannel::OrderBook { .. } => "orderbook",
    }
}

pub fn hydration_decision_name(decision: HydrationDecision) -> &'static str {
    match decision {
        HydrationDecision::Applied => "applied",
        HydrationDecision::Buffered => "buffered",
        HydrationDecision::Ignored => "ignored",
        HydrationDecision::ResyncRequired => "resync_required",
    }
}

pub fn recovery_mode_name(mode: RecoveryMode) -> &'static str {
    match mode {
        RecoveryMode::Startup => "startup",
        RecoveryMode::Reconnect => "reconnect",
        RecoveryMode::Resync => "resync",
    }
}

fn engine_phase_value(phase: EnginePhase) -> f64 {
    match phase {
        EnginePhase::Idle => 0.0,
        EnginePhase::Connecting => 1.0,
        EnginePhase::Live => 2.0,
        EnginePhase::Reconnecting => 3.0,
        EnginePhase::Resyncing => 4.0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use metrics::{
        Counter, CounterFn, Gauge, GaugeFn, Histogram, HistogramFn, Key, KeyName, Metadata,
        Recorder, SharedString, Unit, with_local_recorder,
    };
    use std::{
        collections::HashMap,
        sync::{Arc, Mutex},
    };

    #[derive(Debug, Clone, PartialEq, Eq, Hash)]
    struct MetricKey {
        name: String,
        labels: Vec<(String, String)>,
    }

    #[derive(Debug, Default)]
    struct MetricStore {
        counters: Mutex<HashMap<MetricKey, u64>>,
        gauges: Mutex<HashMap<MetricKey, f64>>,
        histograms: Mutex<HashMap<MetricKey, Vec<f64>>>,
    }

    #[derive(Debug, Default)]
    struct TestRecorder {
        store: Arc<MetricStore>,
    }

    #[derive(Debug)]
    struct TestCounter {
        key: MetricKey,
        store: Arc<MetricStore>,
    }

    #[derive(Debug)]
    struct TestGauge {
        key: MetricKey,
        store: Arc<MetricStore>,
    }

    #[derive(Debug)]
    struct TestHistogram {
        key: MetricKey,
        store: Arc<MetricStore>,
    }

    impl TestRecorder {
        fn counter_value(&self, name: &str, labels: &[(&str, &str)]) -> u64 {
            let counters = self.store.counters.lock().expect("counter lock");
            *counters.get(&metric_key(name, labels)).unwrap_or(&0)
        }

        fn gauge_value(&self, name: &str, labels: &[(&str, &str)]) -> Option<f64> {
            let gauges = self.store.gauges.lock().expect("gauge lock");
            gauges.get(&metric_key(name, labels)).copied()
        }

        fn histogram_values(&self, name: &str, labels: &[(&str, &str)]) -> Vec<f64> {
            let histograms = self.store.histograms.lock().expect("histogram lock");
            histograms
                .get(&metric_key(name, labels))
                .cloned()
                .unwrap_or_default()
        }
    }

    impl Recorder for TestRecorder {
        fn describe_counter(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}

        fn describe_gauge(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}

        fn describe_histogram(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}

        fn register_counter(&self, key: &Key, _: &Metadata<'_>) -> Counter {
            Counter::from_arc(Arc::new(TestCounter {
                key: metric_key_from_key(key),
                store: Arc::clone(&self.store),
            }))
        }

        fn register_gauge(&self, key: &Key, _: &Metadata<'_>) -> Gauge {
            Gauge::from_arc(Arc::new(TestGauge {
                key: metric_key_from_key(key),
                store: Arc::clone(&self.store),
            }))
        }

        fn register_histogram(&self, key: &Key, _: &Metadata<'_>) -> Histogram {
            Histogram::from_arc(Arc::new(TestHistogram {
                key: metric_key_from_key(key),
                store: Arc::clone(&self.store),
            }))
        }
    }

    impl CounterFn for TestCounter {
        fn increment(&self, value: u64) {
            let mut counters = self.store.counters.lock().expect("counter lock");
            *counters.entry(self.key.clone()).or_default() += value;
        }

        fn absolute(&self, value: u64) {
            let mut counters = self.store.counters.lock().expect("counter lock");
            let entry = counters.entry(self.key.clone()).or_default();
            *entry = (*entry).max(value);
        }
    }

    impl GaugeFn for TestGauge {
        fn increment(&self, value: f64) {
            let mut gauges = self.store.gauges.lock().expect("gauge lock");
            *gauges.entry(self.key.clone()).or_default() += value;
        }

        fn decrement(&self, value: f64) {
            let mut gauges = self.store.gauges.lock().expect("gauge lock");
            *gauges.entry(self.key.clone()).or_default() -= value;
        }

        fn set(&self, value: f64) {
            let mut gauges = self.store.gauges.lock().expect("gauge lock");
            gauges.insert(self.key.clone(), value);
        }
    }

    impl HistogramFn for TestHistogram {
        fn record(&self, value: f64) {
            let mut histograms = self.store.histograms.lock().expect("histogram lock");
            histograms.entry(self.key.clone()).or_default().push(value);
        }
    }

    #[test]
    fn records_connection_snapshot_and_message_metrics() {
        let recorder = TestRecorder::default();
        with_local_recorder(&recorder, || {
            record_ws_connect_attempt("bybit", "orderbook");
            record_ws_connect_success("bybit", "orderbook");
            record_ws_connect_failure("bybit", "orderbook", RecoveryMode::Reconnect);
            record_snapshot_fetch(
                "bybit",
                "BTCUSDT",
                "orderbook",
                Duration::from_millis(250),
                false,
            );
            record_snapshot_fetch(
                "bybit",
                "BTCUSDT",
                "orderbook",
                Duration::from_millis(125),
                true,
            );
            record_recovery_backoff(
                "bybit",
                "BTCUSDT",
                "orderbook",
                RecoveryMode::Reconnect,
                2,
                Duration::from_millis(500),
            );
            record_ws_message("bybit", "orderbook", 128);
        });

        assert_eq!(
            recorder.counter_value(
                METRIC_WS_CONNECT_ATTEMPTS,
                &[("exchange", "bybit"), ("channel", "orderbook")]
            ),
            1
        );
        assert_eq!(
            recorder.counter_value(
                METRIC_WS_CONNECT_SUCCESSES,
                &[("exchange", "bybit"), ("channel", "orderbook")]
            ),
            1
        );
        assert_eq!(
            recorder.counter_value(
                METRIC_WS_CONNECT_FAILURES,
                &[
                    ("exchange", "bybit"),
                    ("channel", "orderbook"),
                    ("mode", "reconnect"),
                ]
            ),
            1
        );
        assert_eq!(
            recorder.counter_value(
                METRIC_SNAPSHOT_FETCH_FAILURES,
                &[
                    ("exchange", "bybit"),
                    ("symbol", "BTCUSDT"),
                    ("channel", "orderbook"),
                ]
            ),
            1
        );
        assert_eq!(
            recorder.counter_value(
                METRIC_WS_MESSAGES_TOTAL,
                &[("exchange", "bybit"), ("channel", "orderbook")]
            ),
            1
        );

        let failed_snapshots = recorder.histogram_values(
            METRIC_SNAPSHOT_FETCH_DURATION,
            &[
                ("exchange", "bybit"),
                ("symbol", "BTCUSDT"),
                ("channel", "orderbook"),
                ("success", "false"),
            ],
        );
        assert_eq!(failed_snapshots.len(), 1);
        assert!((failed_snapshots[0] - 0.25).abs() < 0.001);

        let successful_snapshots = recorder.histogram_values(
            METRIC_SNAPSHOT_FETCH_DURATION,
            &[
                ("exchange", "bybit"),
                ("symbol", "BTCUSDT"),
                ("channel", "orderbook"),
                ("success", "true"),
            ],
        );
        assert_eq!(successful_snapshots.len(), 1);
        assert!((successful_snapshots[0] - 0.125).abs() < 0.001);

        let backoff = recorder.histogram_values(
            METRIC_RECOVERY_BACKOFF,
            &[
                ("exchange", "bybit"),
                ("symbol", "BTCUSDT"),
                ("channel", "orderbook"),
                ("mode", "reconnect"),
                ("attempt", "2"),
            ],
        );
        assert_eq!(backoff.len(), 1);
        assert!((backoff[0] - 0.5).abs() < 0.001);

        let message_bytes = recorder.histogram_values(
            METRIC_WS_MESSAGE_BYTES,
            &[("exchange", "bybit"), ("channel", "orderbook")],
        );
        assert_eq!(message_bytes, vec![128.0]);
    }

    #[test]
    fn records_hydration_and_engine_health_metrics() {
        let recorder = TestRecorder::default();
        let health = EngineHealth {
            phase: EnginePhase::Resyncing,
            consecutive_failures: 3,
            successful_reconnects: 2,
            resync_count: 1,
            last_error: Some("gap detected".to_string()),
        };

        with_local_recorder(&recorder, || {
            record_hydration_outcome(
                "bybit",
                "BTCUSDT",
                "orderbook",
                HydrationDecision::ResyncRequired,
            );
            record_hydration_outcome("bybit", "BTCUSDT", "orderbook", HydrationDecision::Applied);
            update_engine_health("bybit", "BTCUSDT", "orderbook", &health);
        });

        assert_eq!(
            recorder.counter_value(
                METRIC_HYDRATION_OUTCOMES,
                &[
                    ("exchange", "bybit"),
                    ("symbol", "BTCUSDT"),
                    ("channel", "orderbook"),
                    ("decision", "resync_required"),
                ]
            ),
            1
        );
        assert_eq!(
            recorder.counter_value(
                METRIC_HYDRATION_OUTCOMES,
                &[
                    ("exchange", "bybit"),
                    ("symbol", "BTCUSDT"),
                    ("channel", "orderbook"),
                    ("decision", "applied"),
                ]
            ),
            1
        );
        assert_eq!(
            recorder.gauge_value(
                METRIC_ENGINE_PHASE,
                &[
                    ("exchange", "bybit"),
                    ("symbol", "BTCUSDT"),
                    ("channel", "orderbook"),
                ]
            ),
            Some(4.0)
        );
        assert_eq!(
            recorder.gauge_value(
                METRIC_ENGINE_CONSECUTIVE_FAILURES,
                &[
                    ("exchange", "bybit"),
                    ("symbol", "BTCUSDT"),
                    ("channel", "orderbook"),
                ]
            ),
            Some(3.0)
        );
        assert_eq!(
            recorder.counter_value(
                METRIC_ENGINE_RESYNCS,
                &[
                    ("exchange", "bybit"),
                    ("symbol", "BTCUSDT"),
                    ("channel", "orderbook"),
                ]
            ),
            1
        );
        assert_eq!(
            recorder.counter_value(
                METRIC_ENGINE_RECOVERIES,
                &[
                    ("exchange", "bybit"),
                    ("symbol", "BTCUSDT"),
                    ("channel", "orderbook"),
                ]
            ),
            2
        );
    }

    fn metric_key(name: &str, labels: &[(&str, &str)]) -> MetricKey {
        MetricKey {
            name: name.to_string(),
            labels: labels
                .iter()
                .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
                .collect(),
        }
    }

    fn metric_key_from_key(key: &Key) -> MetricKey {
        MetricKey {
            name: key.name().to_string(),
            labels: key
                .labels()
                .map(|label| (label.key().to_string(), label.value().to_string()))
                .collect(),
        }
    }
}
