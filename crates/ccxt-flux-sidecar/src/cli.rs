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
    Trade,
    Ticker,
    Kline,
    AllLiquidation,
}

impl StreamKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::OrderBook => "orderbook",
            Self::Trade => "trade",
            Self::Ticker => "ticker",
            Self::Kline => "kline",
            Self::AllLiquidation => "allLiquidation",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamConfig {
    pub id: String,
    pub exchange: ExchangeKind,
    pub channel: StreamKind,
    pub symbol: String,
    pub channel_parameter: Option<String>,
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
            channel_parameter: self.channel_parameter.clone(),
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
    let config: FileConfig = serde_saphyr::from_str(&body)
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
        Some(cli.depth.to_string()),
        cli.testnet,
    )
}

fn parse_stream_spec(spec: &str, testnet: bool) -> Result<StreamConfig, String> {
    let parts: Vec<&str> = spec.split(':').collect();
    if !(parts.len() == 4 || parts.len() == 5) {
        return Err(format!(
            "invalid --stream spec `{spec}`; expected exchange:category:symbol:channel[:parameter]"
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
        "trade" => StreamKind::Trade,
        "ticker" => StreamKind::Ticker,
        "kline" => StreamKind::Kline,
        "allLiquidation" => StreamKind::AllLiquidation,
        other => return Err(format!("unsupported channel in --stream: {other}")),
    };
    let parameter = match channel {
        StreamKind::OrderBook => {
            let raw = parts
                .get(4)
                .ok_or_else(|| "orderbook streams require a depth parameter".to_string())?;
            let depth = raw
                .parse::<u16>()
                .map_err(|err| format!("invalid orderbook depth `{raw}`: {err}"))?;
            if depth == 0 {
                return Err("orderbook streams require depth > 0".to_string());
            }
            Some(depth.to_string())
        }
        StreamKind::Kline => {
            let raw = parts
                .get(4)
                .ok_or_else(|| "kline streams require an interval parameter".to_string())?;
            validate_kline_interval(raw)?;
            Some(raw.to_string())
        }
        StreamKind::Trade | StreamKind::Ticker | StreamKind::AllLiquidation => {
            if parts.get(4).is_some() {
                return Err(format!(
                    "{} streams do not take a parameter",
                    channel.as_str()
                ));
            }
            None
        }
    };

    Ok(build_stream_config(
        exchange, category, symbol, channel, parameter, testnet,
    ))
}

fn build_stream_config(
    exchange: ExchangeKind,
    category: BybitCategoryArg,
    symbol: String,
    channel: StreamKind,
    channel_parameter: Option<String>,
    testnet: bool,
) -> StreamConfig {
    let mut id = format!(
        "{}-{}-{}-{}",
        exchange.as_str(),
        category.as_str(),
        normalize_id_component(&symbol),
        normalize_id_component(channel.as_str())
    );
    if let Some(parameter) = &channel_parameter {
        id.push('-');
        id.push_str(&normalize_id_component(parameter));
    }
    StreamConfig {
        id,
        exchange,
        channel,
        symbol,
        channel_parameter,
        category,
        market_type: Some(category.market_type()),
        testnet,
    }
}

fn validate_kline_interval(interval: &str) -> Result<(), String> {
    const INTERVALS: &[&str] = &[
        "1", "3", "5", "15", "30", "60", "120", "240", "360", "720", "D", "W", "M",
    ];
    if INTERVALS.contains(&interval) {
        Ok(())
    } else {
        Err(format!("unsupported kline interval `{interval}`"))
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
    use super::{BybitCategoryArg, Cli, StreamKind};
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
            "bybit:linear:ETHUSDT:trade",
            "--stream",
            "bybit:linear:ETHUSDT:ticker",
            "--stream",
            "bybit:linear:ETHUSDT:kline:5",
            "--stream",
            "bybit:linear:ETHUSDT:allLiquidation",
            "--testnet",
        ]);

        let configs = cli.stream_configs().expect("stream configs");
        assert_eq!(configs.len(), 5);
        assert_eq!(configs[0].id, "bybit-spot-btcusdt-orderbook-50");
        assert_eq!(configs[1].id, "bybit-linear-ethusdt-trade");
        assert_eq!(configs[1].channel, StreamKind::Trade);
        assert_eq!(configs[2].id, "bybit-linear-ethusdt-ticker");
        assert_eq!(configs[2].channel, StreamKind::Ticker);
        assert_eq!(configs[3].id, "bybit-linear-ethusdt-kline-5");
        assert_eq!(configs[3].channel, StreamKind::Kline);
        assert_eq!(configs[3].channel_parameter.as_deref(), Some("5"));
        assert_eq!(configs[4].id, "bybit-linear-ethusdt-allliquidation");
        assert_eq!(configs[4].channel, StreamKind::AllLiquidation);
        assert!(configs[4].testnet);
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
        assert_eq!(configs[0].channel_parameter.as_deref(), Some("25"));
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
  - bybit:spot:BTCUSDT:trade
  - bybit:spot:BTCUSDT:ticker
  - bybit:spot:BTCUSDT:kline:5
  - bybit:linear:BTCUSDT:allLiquidation
outputs:
  - unix:///tmp/ccxt-flux-sidecar-test.sock
"#,
        )
        .expect("write config");

        let cli = Cli::parse_from(["ccxt-flux-sidecar", "--config", path.to_str().unwrap()]);
        let resolved = cli.resolve().expect("resolved config");

        assert_eq!(resolved.listen.to_string(), "127.0.0.1:9100");
        assert_eq!(resolved.stream_configs.len(), 5);
        assert_eq!(resolved.outputs.len(), 1);
        assert!(resolved.json_logs);
        assert_eq!(resolved.reconnect_delay_ms, 250);
        assert_eq!(resolved.reconnect_max_delay_ms, 2500);

        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn rejects_invalid_trade_parameters() {
        let cli = Cli::parse_from([
            "ccxt-flux-sidecar",
            "--stream",
            "bybit:spot:BTCUSDT:trade:50",
        ]);

        let error = cli
            .stream_configs()
            .expect_err("trade parameter validation");
        assert!(error.contains("trade streams do not take a parameter"));
    }

    #[test]
    fn rejects_invalid_ticker_parameters() {
        let cli = Cli::parse_from([
            "ccxt-flux-sidecar",
            "--stream",
            "bybit:spot:BTCUSDT:ticker:50",
        ]);

        let error = cli
            .stream_configs()
            .expect_err("ticker parameter validation");
        assert!(error.contains("ticker streams do not take a parameter"));
    }

    #[test]
    fn rejects_invalid_kline_intervals() {
        let cli = Cli::parse_from([
            "ccxt-flux-sidecar",
            "--stream",
            "bybit:spot:BTCUSDT:kline:2",
        ]);

        let error = cli.stream_configs().expect_err("kline interval validation");
        assert!(error.contains("unsupported kline interval"));
    }

    fn unique_config_path() -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        std::env::temp_dir().join(format!("ccxt-flux-sidecar-{nanos}.yaml"))
    }
}
