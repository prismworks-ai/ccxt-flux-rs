use crate::{
    api::StreamDescriptor,
    output::{OutputConfig, parse_output_specs},
};
use ccxt_flux_core::MarketType;
use clap::{Parser, ValueEnum};
use serde::Deserialize;
use std::{net::SocketAddr, path::PathBuf};

#[derive(Debug, Parser, Clone)]
#[command(name = "ccxt-flux-sidecar")]
#[command(about = "Local market-data sidecar for Python and TypeScript apps.")]
pub struct Cli {
    #[arg(long)]
    pub config: Option<PathBuf>,
    #[arg(long, default_value = "127.0.0.1:9001")]
    pub listen: SocketAddr,
    #[arg(long)]
    pub stream: Vec<String>,
    #[arg(long)]
    pub output: Vec<String>,
    #[arg(long, default_value = "BTCUSDT")]
    pub symbol: String,
    #[arg(long, default_value_t = 50)]
    pub depth: u16,
    #[arg(long, value_enum, default_value_t = BybitCategoryArg::Spot)]
    pub category: BybitCategoryArg,
    #[arg(long)]
    pub testnet: bool,
    #[arg(long)]
    pub json_logs: bool,
    #[arg(long)]
    pub prometheus_listen: Option<SocketAddr>,
    #[arg(long)]
    pub capture_file: Option<PathBuf>,
    #[arg(long, default_value_t = 1_000)]
    pub reconnect_delay_ms: u64,
    #[arg(long, default_value_t = 15_000)]
    pub reconnect_max_delay_ms: u64,
}

#[derive(Debug, Clone, Copy, ValueEnum, PartialEq, Eq)]
pub enum BybitCategoryArg {
    Spot,
    Linear,
    Inverse,
    Option,
}

impl BybitCategoryArg {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Spot => "spot",
            Self::Linear => "linear",
            Self::Inverse => "inverse",
            Self::Option => "option",
        }
    }

    pub fn market_type(self) -> MarketType {
        match self {
            Self::Spot => MarketType::Spot,
            Self::Linear => MarketType::PerpetualLinear,
            Self::Inverse => MarketType::PerpetualInverse,
            Self::Option => MarketType::Option,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExchangeKind {
    Bybit,
}

impl ExchangeKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Bybit => "bybit",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamKind {
    OrderBook,
}

impl StreamKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::OrderBook => "orderbook",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamConfig {
    pub id: String,
    pub exchange: ExchangeKind,
    pub channel: StreamKind,
    pub symbol: String,
    pub depth: u16,
    pub category: BybitCategoryArg,
    pub market_type: Option<MarketType>,
    pub testnet: bool,
}

#[derive(Debug, Clone)]
pub struct ResolvedConfig {
    pub listen: SocketAddr,
    pub stream_configs: Vec<StreamConfig>,
    pub outputs: Vec<OutputConfig>,
    pub json_logs: bool,
    pub prometheus_listen: Option<SocketAddr>,
    pub capture_file: Option<PathBuf>,
    pub reconnect_delay_ms: u64,
    pub reconnect_max_delay_ms: u64,
}

#[derive(Debug, Deserialize)]
struct FileConfig {
    listen: Option<SocketAddr>,
    streams: Vec<String>,
    outputs: Option<Vec<String>>,
    json_logs: Option<bool>,
    prometheus_listen: Option<SocketAddr>,
    capture_file: Option<PathBuf>,
    reconnect_delay_ms: Option<u64>,
    reconnect_max_delay_ms: Option<u64>,
}

impl StreamConfig {
    pub fn descriptor(&self) -> StreamDescriptor {
        StreamDescriptor {
            id: self.id.clone(),
            exchange: self.exchange.as_str().to_string(),
            channel: self.channel.as_str().to_string(),
            symbol: self.symbol.clone(),
            depth: self.depth,
            category: self.category.as_str().to_string(),
            market_type: self.market_type,
            testnet: self.testnet,
        }
    }
}

impl Cli {
    pub fn resolve(&self) -> Result<ResolvedConfig, String> {
        if let Some(path) = &self.config {
            return load_file_config(path);
        }

        Ok(ResolvedConfig {
            listen: self.listen,
            stream_configs: self.stream_configs()?,
            outputs: parse_output_specs(&self.output)?,
            json_logs: self.json_logs,
            prometheus_listen: self.prometheus_listen,
            capture_file: self.capture_file.clone(),
            reconnect_delay_ms: self.reconnect_delay_ms,
            reconnect_max_delay_ms: self.reconnect_max_delay_ms,
        })
    }

    pub fn stream_configs(&self) -> Result<Vec<StreamConfig>, String> {
        let configs = if self.stream.is_empty() {
            vec![legacy_default_stream(self)]
        } else {
            self.stream
                .iter()
                .map(|spec| parse_stream_spec(spec, self.testnet))
                .collect::<Result<Vec<_>, _>>()?
        };

        if configs.is_empty() {
            return Err("at least one stream must be configured".to_string());
        }

        let mut seen = std::collections::BTreeSet::new();
        for config in &configs {
            if !seen.insert(config.id.clone()) {
                return Err(format!("duplicate stream id generated: {}", config.id));
            }
        }

        Ok(configs)
    }
}

fn load_file_config(path: &PathBuf) -> Result<ResolvedConfig, String> {
    let body = std::fs::read_to_string(path)
        .map_err(|error| format!("read config {}: {error}", path.display()))?;
    let config: FileConfig = serde_yaml::from_str(&body)
        .map_err(|error| format!("parse config {}: {error}", path.display()))?;
    if config.streams.is_empty() {
        return Err(format!(
            "config {} must define at least one stream",
            path.display()
        ));
    }

    Ok(ResolvedConfig {
        listen: config.listen.unwrap_or_else(default_listen_addr),
        stream_configs: config
            .streams
            .iter()
            .map(|spec| parse_stream_spec(spec, false))
            .collect::<Result<Vec<_>, _>>()?,
        outputs: parse_output_specs(config.outputs.as_deref().unwrap_or(&[]))?,
        json_logs: config.json_logs.unwrap_or(false),
        prometheus_listen: config.prometheus_listen,
        capture_file: config.capture_file,
        reconnect_delay_ms: config.reconnect_delay_ms.unwrap_or(1_000),
        reconnect_max_delay_ms: config.reconnect_max_delay_ms.unwrap_or(15_000),
    })
}

fn default_listen_addr() -> SocketAddr {
    "127.0.0.1:9001"
        .parse()
        .expect("default sidecar listen address")
}

fn legacy_default_stream(cli: &Cli) -> StreamConfig {
    build_stream_config(
        ExchangeKind::Bybit,
        cli.category,
        cli.symbol.clone(),
        StreamKind::OrderBook,
        cli.depth,
        cli.testnet,
    )
}

fn parse_stream_spec(spec: &str, testnet: bool) -> Result<StreamConfig, String> {
    let parts: Vec<&str> = spec.split(':').collect();
    if parts.len() != 5 {
        return Err(format!(
            "invalid --stream spec `{spec}`; expected exchange:category:symbol:channel:depth"
        ));
    }

    let exchange = match parts[0] {
        "bybit" => ExchangeKind::Bybit,
        other => return Err(format!("unsupported exchange in --stream: {other}")),
    };
    let category = match parts[1] {
        "spot" => BybitCategoryArg::Spot,
        "linear" => BybitCategoryArg::Linear,
        "inverse" => BybitCategoryArg::Inverse,
        "option" => BybitCategoryArg::Option,
        other => return Err(format!("unsupported category in --stream: {other}")),
    };
    let symbol = parts[2].trim().to_string();
    if symbol.is_empty() {
        return Err(format!("stream spec `{spec}` has an empty symbol"));
    }
    let channel = match parts[3] {
        "orderbook" => StreamKind::OrderBook,
        other => return Err(format!("unsupported channel in --stream: {other}")),
    };
    let depth = parts[4]
        .parse::<u16>()
        .map_err(|err| format!("invalid stream depth `{}`: {err}", parts[4]))?;

    Ok(build_stream_config(
        exchange, category, symbol, channel, depth, testnet,
    ))
}

fn build_stream_config(
    exchange: ExchangeKind,
    category: BybitCategoryArg,
    symbol: String,
    channel: StreamKind,
    depth: u16,
    testnet: bool,
) -> StreamConfig {
    let id = format!(
        "{}-{}-{}-{}-{}",
        exchange.as_str(),
        category.as_str(),
        normalize_id_component(&symbol),
        channel.as_str(),
        depth
    );
    StreamConfig {
        id,
        exchange,
        channel,
        symbol,
        depth,
        category,
        market_type: Some(category.market_type()),
        testnet,
    }
}

fn normalize_id_component(value: &str) -> String {
    value
        .chars()
        .map(|ch| match ch {
            'a'..='z' | '0'..='9' => ch,
            'A'..='Z' => ch.to_ascii_lowercase(),
            _ => '-',
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::{BybitCategoryArg, Cli};
    use clap::Parser;
    use std::{
        path::PathBuf,
        time::{SystemTime, UNIX_EPOCH},
    };

    #[test]
    fn parses_repeated_stream_specs() {
        let cli = Cli::parse_from([
            "ccxt-flux-sidecar",
            "--stream",
            "bybit:spot:BTCUSDT:orderbook:50",
            "--stream",
            "bybit:linear:ETHUSDT:orderbook:200",
            "--testnet",
        ]);

        let configs = cli.stream_configs().expect("stream configs");
        assert_eq!(configs.len(), 2);
        assert_eq!(configs[0].id, "bybit-spot-btcusdt-orderbook-50");
        assert_eq!(configs[1].id, "bybit-linear-ethusdt-orderbook-200");
        assert!(configs[1].testnet);
    }

    #[test]
    fn falls_back_to_legacy_single_stream_flags() {
        let cli = Cli::parse_from([
            "ccxt-flux-sidecar",
            "--symbol",
            "BTCUSDT",
            "--depth",
            "25",
            "--category",
            "spot",
        ]);

        let configs = cli.stream_configs().expect("stream configs");
        assert_eq!(configs.len(), 1);
        assert_eq!(configs[0].depth, 25);
        assert_eq!(configs[0].category, BybitCategoryArg::Spot);
        assert_eq!(configs[0].id, "bybit-spot-btcusdt-orderbook-25");
    }

    #[test]
    fn resolves_yaml_config_file() {
        let path = unique_config_path();
        std::fs::write(
            &path,
            r#"
listen: 127.0.0.1:9100
json_logs: true
reconnect_delay_ms: 250
reconnect_max_delay_ms: 2500
streams:
  - bybit:spot:BTCUSDT:orderbook:50
outputs:
  - unix:///tmp/ccxt-flux-sidecar-test.sock
"#,
        )
        .expect("write config");

        let cli = Cli::parse_from(["ccxt-flux-sidecar", "--config", path.to_str().unwrap()]);
        let resolved = cli.resolve().expect("resolved config");

        assert_eq!(resolved.listen.to_string(), "127.0.0.1:9100");
        assert_eq!(resolved.stream_configs.len(), 1);
        assert_eq!(resolved.outputs.len(), 1);
        assert!(resolved.json_logs);
        assert_eq!(resolved.reconnect_delay_ms, 250);
        assert_eq!(resolved.reconnect_max_delay_ms, 2500);

        let _ = std::fs::remove_file(path);
    }

    fn unique_config_path() -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        std::env::temp_dir().join(format!("ccxt-flux-sidecar-{nanos}.yaml"))
    }
}
