use crate::{
    api::{OrderBookEnvelope, StreamDescriptor, StreamHealthResponse, StreamHealthSummary},
    output::OutputSink,
};
use ccxt_flux_core::{EngineHealth, SyncStatus};
use std::{collections::HashMap, sync::Arc};
use tokio::sync::{RwLock, broadcast};
use tracing::warn;

pub struct StreamState {
    descriptor: StreamDescriptor,
    latest: RwLock<Option<OrderBookEnvelope>>,
    health: RwLock<EngineHealth>,
    events: broadcast::Sender<OrderBookEnvelope>,
    outputs: Vec<Arc<OutputSink>>,
}

impl StreamState {
    pub fn new(descriptor: StreamDescriptor) -> Self {
        Self::with_outputs(descriptor, Vec::new())
    }

    pub(crate) fn with_outputs(
        descriptor: StreamDescriptor,
        outputs: Vec<Arc<OutputSink>>,
    ) -> Self {
        let (events, _) = broadcast::channel(512);
        Self {
            descriptor,
            latest: RwLock::new(None),
            health: RwLock::new(EngineHealth::default()),
            events,
            outputs,
        }
    }

    pub fn descriptor(&self) -> &StreamDescriptor {
        &self.descriptor
    }

    pub fn subscribe(&self) -> broadcast::Receiver<OrderBookEnvelope> {
        self.events.subscribe()
    }

    pub async fn latest(&self) -> Option<OrderBookEnvelope> {
        self.latest.read().await.clone()
    }

    pub async fn set_health(&self, health: EngineHealth) {
        *self.health.write().await = health;
    }

    pub async fn publish(&self, envelope: OrderBookEnvelope) {
        *self.latest.write().await = Some(envelope.clone());
        let _ = self.events.send(envelope.clone());
        for output in &self.outputs {
            if let Err(error) = output.publish(&envelope).await {
                warn!(
                    stream_id = %self.descriptor.id,
                    error = %error,
                    "failed to publish sidecar output"
                );
            }
        }
    }

    pub async fn health_response(&self) -> StreamHealthResponse {
        let latest = self.latest().await;
        let engine = self.health.read().await.clone();
        StreamHealthResponse {
            schema_version: crate::api::SCHEMA_VERSION,
            ready: latest
                .as_ref()
                .is_some_and(|event| event.sync.status == SyncStatus::Live),
            stream: self.descriptor.clone(),
            engine,
            latest_sync: latest.as_ref().map(|event| event.sync.clone()),
            latest_sequence: latest.as_ref().and_then(|event| event.book.sequence),
            latest_nonce: latest.as_ref().and_then(|event| event.book.nonce),
        }
    }

    pub async fn health_summary(&self) -> StreamHealthSummary {
        let response = self.health_response().await;
        StreamHealthSummary {
            ready: response.ready,
            stream: response.stream,
            engine: response.engine,
            latest_sync: response.latest_sync,
            latest_sequence: response.latest_sequence,
            latest_nonce: response.latest_nonce,
        }
    }
}

pub struct SidecarRegistry {
    streams: HashMap<String, Arc<StreamState>>,
    order: Vec<String>,
}

impl SidecarRegistry {
    pub fn new(states: Vec<Arc<StreamState>>) -> Self {
        let mut streams = HashMap::new();
        let mut order = Vec::with_capacity(states.len());

        for state in states {
            let id = state.descriptor().id.clone();
            order.push(id.clone());
            streams.insert(id, state);
        }

        Self { streams, order }
    }

    pub fn list_descriptors(&self) -> Vec<StreamDescriptor> {
        self.order
            .iter()
            .filter_map(|id| self.streams.get(id))
            .map(|state| state.descriptor().clone())
            .collect()
    }

    pub fn primary_stream(&self) -> Option<Arc<StreamState>> {
        self.order
            .first()
            .and_then(|id| self.streams.get(id))
            .cloned()
    }

    pub fn get(&self, id: &str) -> Option<Arc<StreamState>> {
        self.streams.get(id).cloned()
    }

    pub async fn health_summaries(&self) -> Vec<StreamHealthSummary> {
        let mut summaries = Vec::with_capacity(self.order.len());
        for id in &self.order {
            if let Some(state) = self.streams.get(id) {
                summaries.push(state.health_summary().await);
            }
        }
        summaries
    }
}

#[cfg(test)]
mod tests {
    use super::{SidecarRegistry, StreamState};
    use crate::api::StreamDescriptor;
    use std::sync::Arc;

    #[tokio::test]
    async fn registry_tracks_primary_and_health_summaries() {
        let btc = Arc::new(StreamState::new(StreamDescriptor {
            id: "bybit-spot-btcusdt-orderbook-50".to_string(),
            exchange: "bybit".to_string(),
            channel: "orderbook".to_string(),
            symbol: "BTCUSDT".to_string(),
            depth: 50,
            category: "spot".to_string(),
            market_type: Some(ccxt_flux_core::MarketType::Spot),
            testnet: false,
        }));
        let eth = Arc::new(StreamState::new(StreamDescriptor {
            id: "bybit-linear-ethusdt-orderbook-200".to_string(),
            exchange: "bybit".to_string(),
            channel: "orderbook".to_string(),
            symbol: "ETHUSDT".to_string(),
            depth: 200,
            category: "linear".to_string(),
            market_type: Some(ccxt_flux_core::MarketType::PerpetualLinear),
            testnet: true,
        }));
        let registry = SidecarRegistry::new(vec![Arc::clone(&btc), Arc::clone(&eth)]);

        assert_eq!(
            registry.primary_stream().expect("primary").descriptor().id,
            "bybit-spot-btcusdt-orderbook-50"
        );
        assert_eq!(registry.list_descriptors().len(), 2);

        let summaries = registry.health_summaries().await;
        assert_eq!(summaries.len(), 2);
        assert!(!summaries[0].ready);
        assert_eq!(summaries[1].stream.id, "bybit-linear-ethusdt-orderbook-200");
    }
}
