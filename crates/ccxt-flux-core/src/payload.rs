use crate::adapter::AdapterError;
use serde::{Deserialize, Serialize};
use std::{
    fs::{File, OpenOptions, create_dir_all},
    io::{BufWriter, Write},
    path::Path,
    sync::Mutex,
    time::{SystemTime, UNIX_EPOCH},
};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum PayloadSource {
    WebSocket,
    Snapshot,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CapturedPayload {
    pub captured_at_ms: i64,
    pub exchange: String,
    pub symbol: Option<String>,
    pub channel: Option<String>,
    pub source: PayloadSource,
    pub path: Option<String>,
    pub payload: String,
}

#[derive(Debug)]
pub struct JsonlPayloadCapture {
    writer: Mutex<BufWriter<File>>,
}

impl JsonlPayloadCapture {
    pub fn create(path: impl AsRef<Path>) -> Result<Self, AdapterError> {
        let path = path.as_ref();
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                create_dir_all(parent).map_err(map_io_error)?;
            }
        }

        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .map_err(map_io_error)?;

        Ok(Self {
            writer: Mutex::new(BufWriter::new(file)),
        })
    }

    pub fn record_ws(
        &self,
        exchange: &str,
        symbol: Option<&str>,
        channel: Option<&str>,
        payload: &str,
    ) -> Result<(), AdapterError> {
        self.record(CapturedPayload {
            captured_at_ms: now_ms()?,
            exchange: exchange.to_string(),
            symbol: symbol.map(ToOwned::to_owned),
            channel: channel.map(ToOwned::to_owned),
            source: PayloadSource::WebSocket,
            path: None,
            payload: payload.to_string(),
        })
    }

    pub fn record_snapshot(
        &self,
        exchange: &str,
        symbol: Option<&str>,
        channel: Option<&str>,
        path: &str,
        payload: &str,
    ) -> Result<(), AdapterError> {
        self.record(CapturedPayload {
            captured_at_ms: now_ms()?,
            exchange: exchange.to_string(),
            symbol: symbol.map(ToOwned::to_owned),
            channel: channel.map(ToOwned::to_owned),
            source: PayloadSource::Snapshot,
            path: Some(path.to_string()),
            payload: payload.to_string(),
        })
    }

    pub fn record(&self, payload: CapturedPayload) -> Result<(), AdapterError> {
        let mut writer = self
            .writer
            .lock()
            .map_err(|_| AdapterError::Transport("payload capture lock poisoned".to_string()))?;
        let line = serde_json::to_string(&payload)
            .map_err(|err| AdapterError::Transport(err.to_string()))?;
        writer.write_all(line.as_bytes()).map_err(map_io_error)?;
        writer.write_all(b"\n").map_err(map_io_error)?;
        writer.flush().map_err(map_io_error)?;
        Ok(())
    }
}

fn now_ms() -> Result<i64, AdapterError> {
    let duration = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|err| AdapterError::Transport(err.to_string()))?;
    Ok(duration.as_millis() as i64)
}

fn map_io_error(error: std::io::Error) -> AdapterError {
    AdapterError::Transport(error.to_string())
}

#[cfg(test)]
mod tests {
    use super::{CapturedPayload, JsonlPayloadCapture, PayloadSource};
    use std::{
        fs,
        path::PathBuf,
        time::{SystemTime, UNIX_EPOCH},
    };

    #[test]
    fn records_websocket_and_snapshot_payloads_as_jsonl() {
        let path = unique_test_path("payload-capture");
        let capture = JsonlPayloadCapture::create(&path).expect("create capture");

        capture
            .record_ws(
                "bybit",
                Some("BTCUSDT"),
                Some("orderbook"),
                r#"{"type":"delta"}"#,
            )
            .expect("record ws payload");
        capture
            .record_snapshot(
                "bybit",
                Some("BTCUSDT"),
                Some("orderbook"),
                "/v5/market/orderbook?category=spot&symbol=BTCUSDT&limit=50",
                r#"{"result":{"u":1,"seq":2}}"#,
            )
            .expect("record snapshot payload");

        let contents = fs::read_to_string(&path).expect("read payload file");
        let payloads: Vec<CapturedPayload> = contents
            .lines()
            .map(|line| serde_json::from_str(line).expect("valid jsonl line"))
            .collect();

        assert_eq!(payloads.len(), 2);
        assert_eq!(payloads[0].source, PayloadSource::WebSocket);
        assert_eq!(payloads[0].exchange, "bybit");
        assert_eq!(payloads[0].symbol.as_deref(), Some("BTCUSDT"));
        assert_eq!(payloads[0].channel.as_deref(), Some("orderbook"));
        assert_eq!(payloads[1].source, PayloadSource::Snapshot);
        assert_eq!(
            payloads[1].path.as_deref(),
            Some("/v5/market/orderbook?category=spot&symbol=BTCUSDT&limit=50")
        );

        fs::remove_file(&path).expect("remove payload file");
    }

    fn unique_test_path(prefix: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock should be after epoch")
            .as_nanos();
        std::env::temp_dir().join(format!("{prefix}-{nanos}.jsonl"))
    }
}
