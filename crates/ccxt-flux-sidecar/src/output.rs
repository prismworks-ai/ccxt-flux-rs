use crate::api::StreamEnvelope;
use redis::aio::MultiplexedConnection;
#[cfg(unix)]
use std::{fs, path::Path};
use std::{path::PathBuf, sync::Arc};
use tokio::sync::Mutex;
#[cfg(unix)]
use tokio::{
    io::AsyncWriteExt,
    net::{UnixListener, UnixStream},
    sync::broadcast,
};
#[cfg(unix)]
use tracing::warn;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OutputConfig {
    Redis { url: String, stream: String },
    Unix { path: PathBuf },
}

impl OutputConfig {
    pub fn parse(spec: &str) -> Result<Self, String> {
        if let Some(path) = spec.strip_prefix("unix://") {
            let path = PathBuf::from(path);
            if path.as_os_str().is_empty() {
                return Err("unix output requires a socket path".to_string());
            }
            return Ok(Self::Unix { path });
        }

        if let Some(base) = spec.strip_prefix("redis://") {
            let (tail, query) = match base.split_once('?') {
                Some(parts) => parts,
                None => {
                    return Err(
                        "redis output requires `?stream=<name>` in the connection string"
                            .to_string(),
                    );
                }
            };
            let stream = query
                .split('&')
                .find_map(|pair| pair.split_once('='))
                .and_then(|(key, value)| (key == "stream").then_some(value))
                .filter(|value| !value.is_empty())
                .ok_or_else(|| {
                    "redis output requires `?stream=<name>` in the connection string".to_string()
                })?;

            return Ok(Self::Redis {
                url: format!("redis://{tail}"),
                stream: stream.to_string(),
            });
        }

        Err(format!(
            "unsupported output `{spec}`; use `redis://...?...stream=name` or `unix:///path/to/socket`"
        ))
    }
}

pub fn parse_output_specs(specs: &[String]) -> Result<Vec<OutputConfig>, String> {
    specs.iter().map(|spec| OutputConfig::parse(spec)).collect()
}

pub(crate) fn build_output_sinks(configs: &[OutputConfig]) -> Result<Vec<Arc<OutputSink>>, String> {
    configs
        .iter()
        .map(|config| OutputSink::from_config(config).map(Arc::new))
        .collect()
}

pub(crate) enum OutputSink {
    Redis(RedisStreamOutput),
    #[cfg(unix)]
    Unix(UnixSocketOutput),
}

impl OutputSink {
    pub fn from_config(config: &OutputConfig) -> Result<Self, String> {
        match config {
            OutputConfig::Redis { url, stream } => Ok(Self::Redis(RedisStreamOutput::new(
                url.clone(),
                stream.clone(),
            ))),
            #[cfg(unix)]
            OutputConfig::Unix { path } => Ok(Self::Unix(UnixSocketOutput::new(path.clone())?)),
            #[cfg(not(unix))]
            OutputConfig::Unix { .. } => Err(
                "unix socket output is not supported on this platform; use Redis or HTTP/SSE"
                    .to_string(),
            ),
        }
    }

    pub async fn publish(&self, envelope: &StreamEnvelope) -> Result<(), String> {
        match self {
            Self::Redis(output) => output.publish(envelope).await,
            #[cfg(unix)]
            Self::Unix(output) => output.publish(envelope).await,
        }
    }
}

pub(crate) struct RedisStreamOutput {
    url: String,
    stream: String,
    connection: Mutex<Option<MultiplexedConnection>>,
}

impl RedisStreamOutput {
    fn new(url: String, stream: String) -> Self {
        Self {
            url,
            stream,
            connection: Mutex::new(None),
        }
    }

    async fn publish(&self, envelope: &StreamEnvelope) -> Result<(), String> {
        let payload = serde_json::to_string(envelope)
            .map_err(|error| format!("serialize output: {error}"))?;
        let mut connection = self.connection.lock().await;
        if connection.is_none() {
            let client = redis::Client::open(self.url.clone())
                .map_err(|error| format!("redis client: {error}"))?;
            let socket = client
                .get_multiplexed_async_connection()
                .await
                .map_err(|error| format!("redis connect: {error}"))?;
            *connection = Some(socket);
        }

        let publish_result = redis::cmd("XADD")
            .arg(&self.stream)
            .arg("*")
            .arg("stream_id")
            .arg(&envelope.stream().id)
            .arg("event")
            .arg(envelope.event_name())
            .arg("payload")
            .arg(&payload)
            .query_async::<String>(connection.as_mut().expect("redis connection"))
            .await;

        if let Err(error) = publish_result {
            *connection = None;
            return Err(format!("redis publish: {error}"));
        }

        Ok(())
    }
}

#[cfg(unix)]
pub(crate) struct UnixSocketOutput {
    events: broadcast::Sender<String>,
}

#[cfg(unix)]
impl UnixSocketOutput {
    fn new(path: PathBuf) -> Result<Self, String> {
        prepare_socket_path(&path)?;
        let listener = UnixListener::bind(&path)
            .map_err(|error| format!("bind unix socket {}: {error}", path.display()))?;
        let (events, _) = broadcast::channel(512);
        spawn_unix_socket_dispatcher(listener, events.clone());
        Ok(Self { events })
    }

    async fn publish(&self, envelope: &StreamEnvelope) -> Result<(), String> {
        let payload = serde_json::to_string(envelope)
            .map_err(|error| format!("serialize output: {error}"))?;
        let _ = self.events.send(payload);
        Ok(())
    }
}

#[cfg(unix)]
fn prepare_socket_path(path: &Path) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(|error| {
            format!("create unix socket directory {}: {error}", parent.display())
        })?;
    }
    if path.exists() {
        fs::remove_file(path)
            .map_err(|error| format!("remove unix socket {}: {error}", path.display()))?;
    }
    Ok(())
}

#[cfg(unix)]
fn spawn_unix_socket_dispatcher(listener: UnixListener, events: broadcast::Sender<String>) {
    tokio::spawn(async move {
        loop {
            match listener.accept().await {
                Ok((stream, _)) => {
                    let receiver = events.subscribe();
                    tokio::spawn(async move {
                        forward_unix_socket_client(stream, receiver).await;
                    });
                }
                Err(error) => {
                    warn!(error = %error, "unix socket accept loop exited");
                    break;
                }
            }
        }
    });
}

#[cfg(unix)]
async fn forward_unix_socket_client(
    mut stream: UnixStream,
    mut receiver: broadcast::Receiver<String>,
) {
    loop {
        match receiver.recv().await {
            Ok(payload) => {
                if stream.write_all(payload.as_bytes()).await.is_err()
                    || stream.write_all(b"\n").await.is_err()
                {
                    break;
                }
            }
            Err(broadcast::error::RecvError::Lagged(skipped)) => {
                warn!(skipped, "unix socket client fell behind the output buffer");
            }
            Err(broadcast::error::RecvError::Closed) => break,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{OutputConfig, OutputSink, parse_output_specs};
    #[cfg(unix)]
    use crate::api::{OrderBookEnvelope, SCHEMA_VERSION, StreamDescriptor, StreamEnvelope};
    #[cfg(unix)]
    use ccxt_flux_core::{
        BookSyncState, EngineHealth, HydrationDecision, MarketType, OrderBook, OrderBookLevel,
        SequenceWindow, SyncStatus,
    };
    #[cfg(unix)]
    use rust_decimal::Decimal;
    use std::path::PathBuf;
    #[cfg(unix)]
    use std::time::{SystemTime, UNIX_EPOCH};
    #[cfg(unix)]
    use tokio::{
        io::{AsyncBufReadExt, BufReader},
        net::UnixStream,
        time::{Duration, sleep},
    };

    #[test]
    fn parses_redis_and_unix_outputs() {
        let specs = vec![
            "redis://127.0.0.1:6379/0?stream=books".to_string(),
            "unix:///tmp/ccxt-flux.sock".to_string(),
        ];

        let outputs = parse_output_specs(&specs).expect("output specs");
        assert_eq!(
            outputs,
            vec![
                OutputConfig::Redis {
                    url: "redis://127.0.0.1:6379/0".to_string(),
                    stream: "books".to_string(),
                },
                OutputConfig::Unix {
                    path: PathBuf::from("/tmp/ccxt-flux.sock"),
                },
            ]
        );
    }

    #[cfg(not(unix))]
    #[test]
    fn unix_output_reports_unsupported_platform() {
        let result = OutputSink::from_config(&OutputConfig::Unix {
            path: PathBuf::from("ccxt-flux.sock"),
        });
        assert!(
            matches!(result, Err(message) if message.contains("not supported on this platform"))
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn unix_output_streams_jsonl_payloads_to_connected_clients() {
        let path = unique_socket_path();
        let sink = OutputSink::from_config(&OutputConfig::Unix { path: path.clone() })
            .expect("unix output sink");
        let stream = UnixStream::connect(&path)
            .await
            .expect("connect unix client");
        let mut reader = BufReader::new(stream);
        sleep(Duration::from_millis(10)).await;

        sink.publish(&sample_envelope())
            .await
            .expect("publish payload");

        let mut line = String::new();
        reader
            .read_line(&mut line)
            .await
            .expect("read unix payload");
        assert!(line.contains("\"schema_version\":\"v1alpha1\""));
        assert!(line.contains("\"symbol\":\"BTCUSDT\""));

        let _ = std::fs::remove_file(path);
    }

    #[cfg(unix)]
    fn unique_socket_path() -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        std::env::temp_dir().join(format!("ccxt-flux-sidecar-{nanos}.sock"))
    }

    #[cfg(unix)]
    fn sample_envelope() -> StreamEnvelope {
        StreamEnvelope::OrderBook(OrderBookEnvelope {
            schema_version: SCHEMA_VERSION,
            event: "update".to_string(),
            recovery_mode: "steady_state".to_string(),
            emitted_at_ms: 1,
            stream: StreamDescriptor {
                id: "bybit-spot-btcusdt-orderbook-50".to_string(),
                exchange: "bybit".to_string(),
                channel: "orderbook".to_string(),
                symbol: "BTCUSDT".to_string(),
                channel_parameter: Some("50".to_string()),
                category: "spot".to_string(),
                market_type: Some(MarketType::Spot),
                testnet: false,
            },
            decision: HydrationDecision::Applied,
            sync: BookSyncState {
                status: SyncStatus::Live,
                window: SequenceWindow {
                    last_applied: Some(10),
                    buffered_from: None,
                    buffered_to: None,
                },
            },
            engine: EngineHealth::default(),
            book: OrderBook {
                exchange: "bybit".to_string(),
                symbol: "BTCUSDT".to_string(),
                timestamp_ms: 1,
                nonce: Some(10),
                sequence: Some(10),
                bids: vec![OrderBookLevel {
                    price: Decimal::from_str_exact("100.0").unwrap(),
                    amount: Decimal::from_str_exact("1.0").unwrap(),
                }],
                asks: vec![OrderBookLevel {
                    price: Decimal::from_str_exact("101.0").unwrap(),
                    amount: Decimal::from_str_exact("1.0").unwrap(),
                }],
            },
        })
    }
}
