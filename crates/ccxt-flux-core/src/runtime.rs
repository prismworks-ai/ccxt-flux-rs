use crate::{
    adapter::{AdapterError, ExchangeAdapter, OrderBookProjector, StreamSubscription},
    hydration::{HydrationOutcome, OrderBookHydrator},
    model::{MarketEvent, OrderBook},
    observability::{
        record_hydration_outcome, record_recovery_backoff, record_snapshot_fetch,
        record_ws_connect_attempt, record_ws_connect_failure, record_ws_connect_success,
        record_ws_message, recovery_mode_name, stream_channel_name, update_engine_health,
    },
    state::BookSyncState,
    transport::{HeartbeatPolicy, SubscriptionRequest, WebSocketConfig},
};
use async_stream::try_stream;
use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt, stream::BoxStream};
use reqwest::Client as HttpClient;
use serde::{Deserialize, Serialize};
use std::{
    cmp,
    sync::{Arc, Once},
};
use tokio::net::TcpStream;
use tokio::time::{Duration, Instant, sleep};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async, tungstenite::Message};
use tracing::{debug, info, warn};

#[async_trait]
pub trait PublicStreamConnection: Send {
    async fn connect(&mut self, config: &WebSocketConfig) -> Result<(), AdapterError>;

    async fn send_json(&mut self, request: &SubscriptionRequest) -> Result<(), AdapterError>;

    async fn next_text(&mut self) -> Result<Option<String>, AdapterError>;

    async fn close(&mut self) -> Result<(), AdapterError>;
}

#[async_trait]
pub trait SnapshotClient: Send + Sync {
    async fn fetch_order_book_snapshot(&self, path: &str) -> Result<OrderBook, AdapterError>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum EnginePhase {
    Idle,
    Connecting,
    Live,
    Reconnecting,
    Resyncing,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EngineHealth {
    pub phase: EnginePhase,
    pub consecutive_failures: u32,
    pub successful_reconnects: u64,
    pub resync_count: u64,
    pub last_error: Option<String>,
}

impl Default for EngineHealth {
    fn default() -> Self {
        Self {
            phase: EnginePhase::Idle,
            consecutive_failures: 0,
            successful_reconnects: 0,
            resync_count: 0,
            last_error: None,
        }
    }
}

impl EngineHealth {
    pub fn mark_connecting(&mut self) {
        self.phase = EnginePhase::Connecting;
    }

    pub fn mark_live(&mut self) {
        self.phase = EnginePhase::Live;
        self.consecutive_failures = 0;
        self.last_error = None;
    }

    pub fn mark_reconnecting(&mut self, error: impl Into<String>) {
        self.phase = EnginePhase::Reconnecting;
        self.consecutive_failures = self.consecutive_failures.saturating_add(1);
        self.last_error = Some(error.into());
    }

    pub fn mark_resyncing(&mut self, error: impl Into<String>) {
        self.phase = EnginePhase::Resyncing;
        self.consecutive_failures = self.consecutive_failures.saturating_add(1);
        self.resync_count = self.resync_count.saturating_add(1);
        self.last_error = Some(error.into());
    }

    pub fn mark_recovered(&mut self) {
        self.phase = EnginePhase::Live;
        self.successful_reconnects = self.successful_reconnects.saturating_add(1);
        self.consecutive_failures = 0;
        self.last_error = None;
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReconnectPolicy {
    pub initial_delay: Duration,
    pub max_delay: Duration,
    pub multiplier: u32,
}

impl Default for ReconnectPolicy {
    fn default() -> Self {
        Self {
            initial_delay: Duration::from_millis(500),
            max_delay: Duration::from_secs(15),
            multiplier: 2,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReconnectState {
    policy: ReconnectPolicy,
    current_delay: Duration,
    attempts: u32,
}

impl ReconnectState {
    pub fn new(policy: ReconnectPolicy) -> Self {
        let current_delay = policy.initial_delay;
        Self {
            policy,
            current_delay,
            attempts: 0,
        }
    }

    pub fn current_delay(&self) -> Duration {
        self.current_delay
    }

    pub fn attempts(&self) -> u32 {
        self.attempts
    }

    pub fn fail_and_get_delay(&mut self) -> Duration {
        let delay = self.current_delay;
        self.attempts = self.attempts.saturating_add(1);
        let next_millis = cmp::min(
            self.current_delay
                .as_millis()
                .saturating_mul(self.policy.multiplier as u128),
            self.policy.max_delay.as_millis(),
        );
        self.current_delay = Duration::from_millis(next_millis as u64);
        delay
    }

    pub fn reset(&mut self) {
        self.current_delay = self.policy.initial_delay;
        self.attempts = 0;
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RecoveryMode {
    Startup,
    Reconnect,
    Resync,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ManagedOrderBookEvent {
    Bootstrap,
    Update,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ManagedOrderBookUpdate {
    pub event: ManagedOrderBookEvent,
    pub recovery_mode: Option<RecoveryMode>,
    pub decision: crate::HydrationDecision,
    pub sync: BookSyncState,
    pub engine: EngineHealth,
    pub book: OrderBook,
}

pub type ManagedOrderBookStream = BoxStream<'static, Result<ManagedOrderBookUpdate, AdapterError>>;

pub struct OrderBookBootstrap<P> {
    pub hydrator: OrderBookHydrator<P>,
    pub outcome: HydrationOutcome,
}

pub struct TokioWebSocketConnection {
    stream: Option<WebSocketStream<MaybeTlsStream<TcpStream>>>,
    heartbeat: Option<HeartbeatState>,
}

impl Default for TokioWebSocketConnection {
    fn default() -> Self {
        Self {
            stream: None,
            heartbeat: None,
        }
    }
}

impl TokioWebSocketConnection {
    pub fn new() -> Self {
        Self::default()
    }

    async fn send_heartbeat_if_due(&mut self) -> Result<(), AdapterError> {
        let Some(state) = self.heartbeat.as_mut() else {
            return Ok(());
        };

        if Instant::now() < state.next_due {
            return Ok(());
        }

        let message = match &state.policy {
            HeartbeatPolicy::None => return Ok(()),
            HeartbeatPolicy::PingFrame { interval_secs } => {
                state.next_due = Instant::now() + Duration::from_secs(*interval_secs);
                Message::Ping(Vec::new().into())
            }
            HeartbeatPolicy::TextFrame {
                message,
                interval_secs,
            } => {
                state.next_due = Instant::now() + Duration::from_secs(*interval_secs);
                Message::Text(message.clone().into())
            }
        };

        let stream = self.stream.as_mut().ok_or_else(|| {
            AdapterError::Transport("websocket stream is not connected".to_string())
        })?;
        stream.send(message).await.map_err(map_websocket_error)?;

        Ok(())
    }
}

#[async_trait]
impl PublicStreamConnection for TokioWebSocketConnection {
    async fn connect(&mut self, config: &WebSocketConfig) -> Result<(), AdapterError> {
        ensure_rustls_crypto_provider();
        let (stream, _) = connect_async(config.endpoint.url.as_str())
            .await
            .map_err(map_websocket_error)?;

        self.heartbeat = HeartbeatState::from_policy(config.heartbeat.clone());
        self.stream = Some(stream);
        Ok(())
    }

    async fn send_json(&mut self, request: &SubscriptionRequest) -> Result<(), AdapterError> {
        let payload = serde_json::to_string(request)
            .map_err(|err| AdapterError::InvalidConfiguration(err.to_string()))?;
        let stream = self.stream.as_mut().ok_or_else(|| {
            AdapterError::Transport("websocket stream is not connected".to_string())
        })?;

        stream
            .send(Message::Text(payload.into()))
            .await
            .map_err(map_websocket_error)
    }

    async fn next_text(&mut self) -> Result<Option<String>, AdapterError> {
        self.send_heartbeat_if_due().await?;

        let stream = self.stream.as_mut().ok_or_else(|| {
            AdapterError::Transport("websocket stream is not connected".to_string())
        })?;

        while let Some(message) = stream.next().await {
            match message.map_err(map_websocket_error)? {
                Message::Text(text) => return Ok(Some(text.to_string())),
                Message::Binary(bytes) => {
                    let text = String::from_utf8(bytes.to_vec())
                        .map_err(|err| AdapterError::Transport(err.to_string()))?;
                    return Ok(Some(text));
                }
                Message::Ping(_) | Message::Pong(_) | Message::Frame(_) => continue,
                Message::Close(_) => return Ok(None),
            }
        }

        Ok(None)
    }

    async fn close(&mut self) -> Result<(), AdapterError> {
        if let Some(stream) = self.stream.as_mut() {
            stream.close(None).await.map_err(map_websocket_error)?;
        }
        self.stream = None;
        Ok(())
    }
}

pub struct HttpOrderBookSnapshotClient<P> {
    client: HttpClient,
    base_url: String,
    parser: P,
    capture_hook: Option<Arc<dyn Fn(&str, &str) + Send + Sync>>,
}

impl<P> HttpOrderBookSnapshotClient<P> {
    pub fn new(base_url: impl Into<String>, parser: P) -> Self {
        Self {
            client: HttpClient::new(),
            base_url: base_url.into(),
            parser,
            capture_hook: None,
        }
    }

    pub fn with_client(client: HttpClient, base_url: impl Into<String>, parser: P) -> Self {
        Self {
            client,
            base_url: base_url.into(),
            parser,
            capture_hook: None,
        }
    }

    pub fn with_capture_hook<F>(mut self, capture_hook: F) -> Self
    where
        F: Fn(&str, &str) + Send + Sync + 'static,
    {
        self.capture_hook = Some(Arc::new(capture_hook));
        self
    }

    fn build_url(&self, path: &str) -> String {
        format!("{}{}", self.base_url.trim_end_matches('/'), path)
    }
}

#[async_trait]
impl<P> SnapshotClient for HttpOrderBookSnapshotClient<P>
where
    P: Fn(&str, &str) -> Result<OrderBook, AdapterError> + Send + Sync,
{
    async fn fetch_order_book_snapshot(&self, path: &str) -> Result<OrderBook, AdapterError> {
        ensure_rustls_crypto_provider();
        let url = self.build_url(path);
        let response = self.client.get(&url).send().await.map_err(map_http_error)?;
        let status = response.status();
        let body = response.text().await.map_err(map_http_error)?;
        if let Some(capture_hook) = &self.capture_hook {
            capture_hook(path, &body);
        }

        if !status.is_success() {
            return Err(AdapterError::Transport(format!(
                "snapshot request failed with status {status}: {body}"
            )));
        }

        (self.parser)(path, &body)
    }
}

fn ensure_rustls_crypto_provider() {
    static INSTALL: Once = Once::new();

    INSTALL.call_once(|| {
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
}

pub struct AsyncMarketDataEngine<A, C, S> {
    adapter: A,
    connection: C,
    snapshot_client: S,
}

impl<A, C, S> AsyncMarketDataEngine<A, C, S> {
    pub fn new(adapter: A, connection: C, snapshot_client: S) -> Self {
        Self {
            adapter,
            connection,
            snapshot_client,
        }
    }

    pub fn adapter(&self) -> &A {
        &self.adapter
    }

    pub fn connection(&self) -> &C {
        &self.connection
    }
}

impl<A, C, S> AsyncMarketDataEngine<A, C, S>
where
    A: ExchangeAdapter,
    C: PublicStreamConnection,
{
    pub async fn connect_and_subscribe(
        &mut self,
        subscriptions: &[StreamSubscription],
    ) -> Result<SubscriptionRequest, AdapterError> {
        let exchange = self.adapter.exchange_id();
        let channel = subscription_channel_label(subscriptions);
        let config = self.adapter.websocket_config();
        let request = self.adapter.subscription_request(subscriptions)?;

        record_ws_connect_attempt(exchange, channel);
        debug!(
            exchange,
            channel,
            subscription_count = subscriptions.len(),
            endpoint = %config.endpoint.url,
            "connecting websocket"
        );
        self.connection.connect(&config).await?;
        self.connection.send_json(&request).await?;
        record_ws_connect_success(exchange, channel);
        info!(
            exchange,
            channel,
            subscription_count = subscriptions.len(),
            "websocket connected and subscriptions sent"
        );

        Ok(request)
    }

    pub async fn reconnect_and_subscribe(
        &mut self,
        subscriptions: &[StreamSubscription],
    ) -> Result<SubscriptionRequest, AdapterError> {
        let _ = self.connection.close().await;
        self.connect_and_subscribe(subscriptions).await
    }

    pub fn parse_message(&self, message: &str) -> Result<Vec<MarketEvent>, AdapterError> {
        self.adapter.parse_message(message)
    }

    pub async fn next_raw_message(&mut self) -> Result<Option<String>, AdapterError> {
        let Some(message) = self.connection.next_text().await? else {
            return Ok(None);
        };

        record_ws_message(self.adapter.exchange_id(), "unknown", message.len());
        Ok(Some(message))
    }

    pub async fn next_events(&mut self) -> Result<Option<Vec<MarketEvent>>, AdapterError> {
        let Some(message) = self.next_raw_message().await? else {
            return Ok(None);
        };

        let events = self.parse_message(&message)?;
        debug!(
            exchange = self.adapter.exchange_id(),
            raw_message_bytes = message.len(),
            parsed_events = events.len(),
            "parsed websocket message"
        );
        Ok(Some(events))
    }

    pub fn apply_order_book_events<P>(
        &self,
        events: &[MarketEvent],
        hydrator: &mut OrderBookHydrator<P>,
    ) -> Result<Vec<HydrationOutcome>, AdapterError>
    where
        P: OrderBookProjector,
    {
        let mut outcomes = Vec::new();

        for event in events {
            match event {
                MarketEvent::OrderBookSnapshot(book) => {
                    let outcome = hydrator.ingest_snapshot(book.clone())?;
                    record_hydration_outcome(
                        self.adapter.exchange_id(),
                        &book.symbol,
                        "orderbook",
                        outcome.decision.clone(),
                    );
                    outcomes.push(outcome)
                }
                MarketEvent::OrderBookDelta(book) => {
                    let outcome = hydrator.ingest_delta(book.clone())?;
                    record_hydration_outcome(
                        self.adapter.exchange_id(),
                        &book.symbol,
                        "orderbook",
                        outcome.decision.clone(),
                    );
                    outcomes.push(outcome)
                }
                MarketEvent::Ticker(_)
                | MarketEvent::Trade(_)
                | MarketEvent::Kline(_)
                | MarketEvent::Liquidation(_) => {}
            }
        }

        Ok(outcomes)
    }

    pub async fn next_hydration_updates<P>(
        &mut self,
        hydrator: &mut OrderBookHydrator<P>,
    ) -> Result<Option<Vec<HydrationOutcome>>, AdapterError>
    where
        P: OrderBookProjector,
    {
        let Some(events) = self.next_events().await? else {
            return Ok(None);
        };

        let outcomes = self.apply_order_book_events(&events, hydrator)?;
        Ok(Some(outcomes))
    }

    pub async fn close(&mut self) -> Result<(), AdapterError> {
        self.connection.close().await
    }
}

impl<A, C, S> AsyncMarketDataEngine<A, C, S>
where
    A: ExchangeAdapter,
    C: PublicStreamConnection,
    S: SnapshotClient,
{
    pub async fn fetch_snapshot_for(
        &mut self,
        subscription: &StreamSubscription,
    ) -> Result<Option<OrderBook>, AdapterError> {
        let exchange = self.adapter.exchange_id();
        let channel = stream_channel_name(&subscription.channel);
        let symbol = subscription.market.exchange_symbol.as_str();
        if !self.adapter.supports_snapshot(subscription) {
            return Ok(None);
        }

        let Some(path) = self.adapter.snapshot_path(subscription)? else {
            return Ok(None);
        };

        let started_at = Instant::now();
        let snapshot = self
            .snapshot_client
            .fetch_order_book_snapshot(&path)
            .await
            .inspect_err(|error| {
                record_snapshot_fetch(exchange, symbol, channel, started_at.elapsed(), false);
                warn!(
                    exchange,
                    symbol,
                    channel,
                    path,
                    error = %error,
                    "snapshot fetch failed"
                );
            })?;
        record_snapshot_fetch(exchange, symbol, channel, started_at.elapsed(), true);
        info!(
            exchange,
            symbol, channel, path, "snapshot fetched successfully"
        );
        Ok(Some(snapshot))
    }

    pub async fn bootstrap_hydrator<P>(
        &mut self,
        subscription: &StreamSubscription,
        hydrator: &mut OrderBookHydrator<P>,
    ) -> Result<Option<HydrationOutcome>, AdapterError>
    where
        P: OrderBookProjector,
    {
        let Some(snapshot) = self.fetch_snapshot_for(subscription).await? else {
            return Ok(None);
        };

        let outcome = hydrator.ingest_snapshot(snapshot)?;
        Ok(Some(outcome))
    }

    pub async fn establish_order_book<P, F>(
        &mut self,
        subscription: &StreamSubscription,
        hydrator_builder: F,
        health: &mut EngineHealth,
        reconnect_state: &mut ReconnectState,
        recovery_mode: RecoveryMode,
        reason: &str,
    ) -> Result<OrderBookBootstrap<P>, AdapterError>
    where
        P: OrderBookProjector,
        F: Fn() -> OrderBookHydrator<P>,
    {
        mark_recovery_start(health, recovery_mode, reason);
        update_engine_health(
            self.adapter.exchange_id(),
            &subscription.market.exchange_symbol,
            stream_channel_name(&subscription.channel),
            health,
        );
        info!(
            exchange = self.adapter.exchange_id(),
            symbol = subscription.market.exchange_symbol.as_str(),
            channel = stream_channel_name(&subscription.channel),
            mode = recovery_mode_name(recovery_mode),
            reason,
            "starting order book establishment"
        );

        loop {
            let mut hydrator = hydrator_builder();
            match self
                .reconnect_and_subscribe(std::slice::from_ref(subscription))
                .await
            {
                Ok(_) => match self.bootstrap_hydrator(subscription, &mut hydrator).await {
                    Ok(Some(outcome)) => {
                        if reconnect_state.attempts() > 0
                            || matches!(
                                recovery_mode,
                                RecoveryMode::Reconnect | RecoveryMode::Resync
                            )
                        {
                            health.mark_recovered();
                        } else {
                            health.mark_live();
                        }
                        reconnect_state.reset();
                        update_engine_health(
                            self.adapter.exchange_id(),
                            &subscription.market.exchange_symbol,
                            stream_channel_name(&subscription.channel),
                            health,
                        );
                        info!(
                            exchange = self.adapter.exchange_id(),
                            symbol = subscription.market.exchange_symbol.as_str(),
                            channel = stream_channel_name(&subscription.channel),
                            mode = recovery_mode_name(recovery_mode),
                            "order book establishment completed"
                        );

                        return Ok(OrderBookBootstrap { hydrator, outcome });
                    }
                    Ok(None) => {
                        return Err(AdapterError::InvalidConfiguration(
                            "order book recovery requires snapshot support".to_string(),
                        ));
                    }
                    Err(error) => {
                        record_ws_connect_failure(
                            self.adapter.exchange_id(),
                            stream_channel_name(&subscription.channel),
                            recovery_mode,
                        );
                        record_recovery_failure(health, recovery_mode, error.to_string());
                        update_engine_health(
                            self.adapter.exchange_id(),
                            &subscription.market.exchange_symbol,
                            stream_channel_name(&subscription.channel),
                            health,
                        );
                        warn!(
                            exchange = self.adapter.exchange_id(),
                            symbol = subscription.market.exchange_symbol.as_str(),
                            channel = stream_channel_name(&subscription.channel),
                            mode = recovery_mode_name(recovery_mode),
                            error = %error,
                            "order book bootstrap failed"
                        );
                    }
                },
                Err(error) => {
                    record_ws_connect_failure(
                        self.adapter.exchange_id(),
                        stream_channel_name(&subscription.channel),
                        recovery_mode,
                    );
                    record_recovery_failure(health, recovery_mode, error.to_string());
                    update_engine_health(
                        self.adapter.exchange_id(),
                        &subscription.market.exchange_symbol,
                        stream_channel_name(&subscription.channel),
                        health,
                    );
                    warn!(
                        exchange = self.adapter.exchange_id(),
                        symbol = subscription.market.exchange_symbol.as_str(),
                        channel = stream_channel_name(&subscription.channel),
                        mode = recovery_mode_name(recovery_mode),
                        error = %error,
                        "websocket reconnect failed"
                    );
                }
            }

            let delay = reconnect_state.fail_and_get_delay();
            record_recovery_backoff(
                self.adapter.exchange_id(),
                &subscription.market.exchange_symbol,
                stream_channel_name(&subscription.channel),
                recovery_mode,
                reconnect_state.attempts(),
                delay,
            );
            warn!(
                exchange = self.adapter.exchange_id(),
                symbol = subscription.market.exchange_symbol.as_str(),
                channel = stream_channel_name(&subscription.channel),
                mode = recovery_mode_name(recovery_mode),
                attempts = reconnect_state.attempts(),
                backoff_ms = delay.as_millis() as u64,
                "retrying order book establishment after backoff"
            );
            sleep(delay).await;
        }
    }

    pub fn managed_order_book_stream<P, F>(
        mut self,
        subscription: StreamSubscription,
        hydrator_builder: F,
        reconnect_policy: ReconnectPolicy,
    ) -> ManagedOrderBookStream
    where
        A: Send + Sync + 'static,
        C: Send + 'static,
        S: 'static,
        P: OrderBookProjector + 'static,
        F: Fn() -> OrderBookHydrator<P> + Send + Sync + 'static,
    {
        Box::pin(try_stream! {
            let mut health = EngineHealth::default();
            let mut reconnect_state = ReconnectState::new(reconnect_policy);
            let bootstrap = self
                .establish_order_book(
                    &subscription,
                    &hydrator_builder,
                    &mut health,
                    &mut reconnect_state,
                    RecoveryMode::Startup,
                    "managed stream startup",
                )
                .await?;
            let mut hydrator = bootstrap.hydrator;
            yield managed_order_book_update(
                &hydrator,
                &bootstrap.outcome,
                &health,
                ManagedOrderBookEvent::Bootstrap,
                Some(RecoveryMode::Startup),
            )?;

            loop {
                match self.next_raw_message().await {
                    Ok(Some(message)) => {
                        let outcomes = match self
                            .parse_message(&message)
                            .and_then(|events| self.apply_order_book_events(&events, &mut hydrator))
                        {
                            Ok(outcomes) => outcomes,
                            Err(error) => {
                                let bootstrap = self
                                    .establish_order_book(
                                        &subscription,
                                        &hydrator_builder,
                                        &mut health,
                                        &mut reconnect_state,
                                        RecoveryMode::Reconnect,
                                        &format!("managed parse/apply error: {error}"),
                                    )
                                    .await?;
                                hydrator = bootstrap.hydrator;
                                yield managed_order_book_update(
                                    &hydrator,
                                    &bootstrap.outcome,
                                    &health,
                                    ManagedOrderBookEvent::Bootstrap,
                                    Some(RecoveryMode::Reconnect),
                                )?;
                                continue;
                            }
                        };

                        for outcome in outcomes {
                            if outcome.decision == crate::HydrationDecision::ResyncRequired {
                                let bootstrap = self
                                    .establish_order_book(
                                        &subscription,
                                        &hydrator_builder,
                                        &mut health,
                                        &mut reconnect_state,
                                        RecoveryMode::Resync,
                                        "managed stream requested resync",
                                    )
                                    .await?;
                                hydrator = bootstrap.hydrator;
                                yield managed_order_book_update(
                                    &hydrator,
                                    &bootstrap.outcome,
                                    &health,
                                    ManagedOrderBookEvent::Bootstrap,
                                    Some(RecoveryMode::Resync),
                                )?;
                                break;
                            }

                            yield managed_order_book_update(
                                &hydrator,
                                &outcome,
                                &health,
                                ManagedOrderBookEvent::Update,
                                None,
                            )?;
                        }
                    }
                    Ok(None) => {
                        let bootstrap = self
                            .establish_order_book(
                                &subscription,
                                &hydrator_builder,
                                &mut health,
                                &mut reconnect_state,
                                RecoveryMode::Reconnect,
                                "managed stream closed",
                            )
                            .await?;
                        hydrator = bootstrap.hydrator;
                        yield managed_order_book_update(
                            &hydrator,
                            &bootstrap.outcome,
                            &health,
                            ManagedOrderBookEvent::Bootstrap,
                            Some(RecoveryMode::Reconnect),
                        )?;
                    }
                    Err(error) => {
                        let bootstrap = self
                            .establish_order_book(
                                &subscription,
                                &hydrator_builder,
                                &mut health,
                                &mut reconnect_state,
                                RecoveryMode::Reconnect,
                                &format!("managed stream error: {error}"),
                            )
                            .await?;
                        hydrator = bootstrap.hydrator;
                        yield managed_order_book_update(
                            &hydrator,
                            &bootstrap.outcome,
                            &health,
                            ManagedOrderBookEvent::Bootstrap,
                            Some(RecoveryMode::Reconnect),
                        )?;
                    }
                }
            }
        })
    }
}

fn managed_order_book_update<P>(
    hydrator: &OrderBookHydrator<P>,
    outcome: &HydrationOutcome,
    health: &EngineHealth,
    event: ManagedOrderBookEvent,
    recovery_mode: Option<RecoveryMode>,
) -> Result<ManagedOrderBookUpdate, AdapterError>
where
    P: OrderBookProjector,
{
    let book = hydrator.projected_book().ok_or_else(|| {
        AdapterError::Transport("managed order book update missing projected state".to_string())
    })?;

    Ok(ManagedOrderBookUpdate {
        event,
        recovery_mode,
        decision: outcome.decision.clone(),
        sync: outcome.state.clone(),
        engine: health.clone(),
        book,
    })
}

struct HeartbeatState {
    policy: HeartbeatPolicy,
    next_due: Instant,
}

impl HeartbeatState {
    fn from_policy(policy: HeartbeatPolicy) -> Option<Self> {
        let interval_secs = match policy {
            HeartbeatPolicy::None => return None,
            HeartbeatPolicy::PingFrame { interval_secs } => interval_secs,
            HeartbeatPolicy::TextFrame {
                ref interval_secs, ..
            } => *interval_secs,
        };

        Some(Self {
            policy,
            next_due: Instant::now() + Duration::from_secs(interval_secs),
        })
    }
}

fn map_websocket_error(error: tokio_tungstenite::tungstenite::Error) -> AdapterError {
    AdapterError::Transport(error.to_string())
}

fn map_http_error(error: reqwest::Error) -> AdapterError {
    AdapterError::Transport(error.to_string())
}

fn mark_recovery_start(
    health: &mut EngineHealth,
    recovery_mode: RecoveryMode,
    error: impl Into<String>,
) {
    match recovery_mode {
        RecoveryMode::Startup => health.mark_connecting(),
        RecoveryMode::Reconnect => health.mark_reconnecting(error),
        RecoveryMode::Resync => health.mark_resyncing(error),
    }
}

fn record_recovery_failure(
    health: &mut EngineHealth,
    recovery_mode: RecoveryMode,
    error: impl Into<String>,
) {
    match recovery_mode {
        RecoveryMode::Startup | RecoveryMode::Reconnect => health.mark_reconnecting(error),
        RecoveryMode::Resync => health.mark_resyncing(error),
    }
}

fn subscription_channel_label(subscriptions: &[StreamSubscription]) -> &'static str {
    if subscriptions.is_empty() {
        return "none";
    }

    let first = stream_channel_name(&subscriptions[0].channel);
    if subscriptions
        .iter()
        .all(|subscription| stream_channel_name(&subscription.channel) == first)
    {
        first
    } else {
        "mixed"
    }
}

#[cfg(test)]
mod tests {
    use super::{
        AsyncMarketDataEngine, EngineHealth, EnginePhase, ManagedOrderBookEvent,
        PublicStreamConnection, ReconnectPolicy, ReconnectState, RecoveryMode, SnapshotClient,
    };
    use crate::{
        adapter::{
            AdapterDescriptor, AdapterError, HydrationPolicyProvider, PublicMarketDataAdapter,
            SnapshotSource, StreamChannel, StreamSubscription,
        },
        capability::{
            ChannelCapability, ExchangeCapabilities, GapRecoveryPolicy, HydrationMode,
            SequencingMode,
        },
        hydration::{
            BTreeOrderBookProjector, HydrationConfig, HydrationDecision, OrderBookHydrator,
        },
        market::MarketType,
        model::{MarketEvent, OrderBook, OrderBookLevel, Ticker},
        transport::{HeartbeatPolicy, SubscriptionRequest, WebSocketConfig, WebSocketEndpoint},
    };
    use async_trait::async_trait;
    use futures_util::StreamExt;
    use rust_decimal::Decimal;
    use std::{collections::VecDeque, sync::Mutex};

    struct TestAdapter;

    impl AdapterDescriptor for TestAdapter {
        fn exchange_id(&self) -> &'static str {
            "test"
        }

        fn capabilities(&self) -> ExchangeCapabilities {
            ExchangeCapabilities {
                public_websocket: true,
                rest_snapshot: true,
                sequencing: SequencingMode::PerMessageNonce,
                hydration: HydrationMode::RestSnapshotThenWebSocketDelta,
                gap_recovery: GapRecoveryPolicy::RefetchSnapshot,
                channels: vec![ChannelCapability {
                    channel: "orderbook".to_string(),
                    supports_snapshot_messages: true,
                    supports_delta_messages: true,
                }],
            }
        }
    }

    impl PublicMarketDataAdapter for TestAdapter {
        fn websocket_config(&self) -> WebSocketConfig {
            WebSocketConfig {
                endpoint: WebSocketEndpoint {
                    url: "wss://example.test/ws".to_string(),
                },
                heartbeat: HeartbeatPolicy::None,
            }
        }

        fn subscription_request(
            &self,
            subscriptions: &[StreamSubscription],
        ) -> Result<SubscriptionRequest, AdapterError> {
            Ok(SubscriptionRequest {
                op: "subscribe".to_string(),
                args: subscriptions
                    .iter()
                    .map(|item| match item.channel {
                        StreamChannel::OrderBook { depth } => {
                            format!("orderbook.{depth}.{}", item.market.exchange_symbol)
                        }
                        StreamChannel::Trade => format!("trade.{}", item.market.exchange_symbol),
                        StreamChannel::Ticker => format!("ticker.{}", item.market.exchange_symbol),
                        StreamChannel::Kline { ref interval } => {
                            format!("kline.{interval}.{}", item.market.exchange_symbol)
                        }
                        StreamChannel::AllLiquidation => {
                            format!("allLiquidation.{}", item.market.exchange_symbol)
                        }
                    })
                    .collect(),
            })
        }

        fn parse_message(&self, message: &str) -> Result<Vec<MarketEvent>, AdapterError> {
            if message == "ticker" {
                return Ok(vec![MarketEvent::Ticker(Ticker {
                    exchange: "test".to_string(),
                    symbol: "BTCUSDT".to_string(),
                    timestamp_ms: 1,
                    bid: None,
                    ask: None,
                    last: Some(Decimal::from_str_exact("100.0").unwrap()),
                    base_volume: None,
                    quote_volume: None,
                })]);
            }

            if message == "kline" {
                return Ok(vec![MarketEvent::Kline(crate::Kline {
                    exchange: "test".to_string(),
                    symbol: "BTCUSDT".to_string(),
                    interval: "5".to_string(),
                    start_ms: 1,
                    end_ms: 2,
                    timestamp_ms: 3,
                    open: Decimal::from_str_exact("100.0").unwrap(),
                    close: Decimal::from_str_exact("101.0").unwrap(),
                    high: Decimal::from_str_exact("102.0").unwrap(),
                    low: Decimal::from_str_exact("99.0").unwrap(),
                    volume: Decimal::from_str_exact("1.5").unwrap(),
                    turnover: Decimal::from_str_exact("150.0").unwrap(),
                    confirm: false,
                })]);
            }

            if message == "liquidation" {
                return Ok(vec![MarketEvent::Liquidation(crate::Liquidation {
                    exchange: "test".to_string(),
                    symbol: "BTCUSDT".to_string(),
                    timestamp_ms: 1,
                    side: "Buy".to_string(),
                    size: Decimal::from_str_exact("2.0").unwrap(),
                    bankruptcy_price: Decimal::from_str_exact("95.0").unwrap(),
                })]);
            }

            if let Some(sequence) = message.strip_prefix("delta:") {
                let sequence = sequence
                    .parse::<u64>()
                    .map_err(|err| AdapterError::InvalidMessage(err.to_string()))?;
                return Ok(vec![MarketEvent::OrderBookDelta(
                    sample_order_book_with_sequence(sequence),
                )]);
            }

            Err(AdapterError::UnsupportedMessage)
        }
    }

    impl SnapshotSource for TestAdapter {
        fn supports_snapshot(&self, subscription: &StreamSubscription) -> bool {
            matches!(subscription.channel, StreamChannel::OrderBook { .. })
        }

        fn snapshot_path(
            &self,
            subscription: &StreamSubscription,
        ) -> Result<Option<String>, AdapterError> {
            Ok(Some(format!(
                "/snapshot/{}",
                subscription.market.exchange_symbol
            )))
        }
    }

    impl HydrationPolicyProvider for TestAdapter {
        fn hydration_mode(&self, _subscription: &StreamSubscription) -> HydrationMode {
            HydrationMode::RestSnapshotThenWebSocketDelta
        }
    }

    #[derive(Default)]
    struct TestConnection {
        connected_urls: Vec<String>,
        sent_requests: Vec<SubscriptionRequest>,
        messages: VecDeque<String>,
        closed: bool,
    }

    #[async_trait]
    impl PublicStreamConnection for TestConnection {
        async fn connect(&mut self, config: &WebSocketConfig) -> Result<(), AdapterError> {
            self.connected_urls.push(config.endpoint.url.clone());
            Ok(())
        }

        async fn send_json(&mut self, request: &SubscriptionRequest) -> Result<(), AdapterError> {
            self.sent_requests.push(request.clone());
            Ok(())
        }

        async fn next_text(&mut self) -> Result<Option<String>, AdapterError> {
            Ok(self.messages.pop_front())
        }

        async fn close(&mut self) -> Result<(), AdapterError> {
            self.closed = true;
            Ok(())
        }
    }

    struct TestSnapshotClient;

    #[async_trait]
    impl SnapshotClient for TestSnapshotClient {
        async fn fetch_order_book_snapshot(&self, _path: &str) -> Result<OrderBook, AdapterError> {
            Ok(sample_order_book())
        }
    }

    struct FlakySnapshotClient {
        remaining_failures: Mutex<u8>,
        error_message: &'static str,
    }

    #[async_trait]
    impl SnapshotClient for FlakySnapshotClient {
        async fn fetch_order_book_snapshot(&self, _path: &str) -> Result<OrderBook, AdapterError> {
            let mut remaining_failures = self.remaining_failures.lock().expect("snapshot lock");
            if *remaining_failures > 0 {
                *remaining_failures -= 1;
                return Err(AdapterError::Transport(self.error_message.to_string()));
            }

            Ok(sample_order_book())
        }
    }

    struct FlakyConnection {
        remaining_failures: u8,
    }

    #[async_trait]
    impl PublicStreamConnection for FlakyConnection {
        async fn connect(&mut self, _config: &WebSocketConfig) -> Result<(), AdapterError> {
            if self.remaining_failures > 0 {
                self.remaining_failures -= 1;
                return Err(AdapterError::Transport(
                    "temporary websocket failure".to_string(),
                ));
            }

            Ok(())
        }

        async fn send_json(&mut self, _request: &SubscriptionRequest) -> Result<(), AdapterError> {
            Ok(())
        }

        async fn next_text(&mut self) -> Result<Option<String>, AdapterError> {
            Ok(None)
        }

        async fn close(&mut self) -> Result<(), AdapterError> {
            Ok(())
        }
    }

    fn sample_order_book() -> OrderBook {
        sample_order_book_with_sequence(10)
    }

    fn sample_order_book_with_sequence(sequence: u64) -> OrderBook {
        OrderBook {
            exchange: "test".to_string(),
            symbol: "BTCUSDT".to_string(),
            timestamp_ms: 1,
            nonce: Some(sequence),
            sequence: Some(sequence),
            bids: vec![OrderBookLevel {
                price: Decimal::from_str_exact("100.0").unwrap(),
                amount: Decimal::from_str_exact("1.0").unwrap() + Decimal::from(sequence - 10),
            }],
            asks: vec![OrderBookLevel {
                price: Decimal::from_str_exact("101.0").unwrap(),
                amount: Decimal::from_str_exact("1.0").unwrap(),
            }],
        }
    }

    #[tokio::test]
    async fn async_engine_connects_subscribes_and_bootstraps() {
        let adapter = TestAdapter;
        let connection = TestConnection::default();
        let snapshot_client = TestSnapshotClient;
        let mut engine = AsyncMarketDataEngine::new(adapter, connection, snapshot_client);

        let subscription =
            StreamSubscription::order_book("BTCUSDT", 50).with_market_type(MarketType::Spot);
        let request = engine
            .connect_and_subscribe(std::slice::from_ref(&subscription))
            .await
            .expect("connect");

        assert_eq!(request.op, "subscribe");
        assert_eq!(request.args, vec!["orderbook.50.BTCUSDT"]);

        let mut hydrator = OrderBookHydrator::new(
            HydrationConfig::default(),
            BTreeOrderBookProjector::default(),
        );
        let outcome = engine
            .bootstrap_hydrator(&subscription, &mut hydrator)
            .await
            .expect("bootstrap")
            .expect("snapshot outcome");

        assert_eq!(outcome.decision, HydrationDecision::Applied);
    }

    #[tokio::test]
    async fn async_engine_parses_next_events() {
        let adapter = TestAdapter;
        let connection = TestConnection {
            messages: VecDeque::from([String::from("ticker")]),
            ..Default::default()
        };
        let snapshot_client = TestSnapshotClient;
        let mut engine = AsyncMarketDataEngine::new(adapter, connection, snapshot_client);

        let events = engine
            .next_events()
            .await
            .expect("next events")
            .expect("message");

        assert_eq!(events.len(), 1);
        match &events[0] {
            MarketEvent::Ticker(ticker) => assert_eq!(ticker.symbol, "BTCUSDT"),
            other => panic!("unexpected event: {other:?}"),
        }
    }

    #[test]
    fn reconnect_state_caps_and_resets_delay() {
        let mut state = ReconnectState::new(ReconnectPolicy {
            initial_delay: std::time::Duration::from_millis(10),
            max_delay: std::time::Duration::from_millis(25),
            multiplier: 3,
        });

        assert_eq!(state.current_delay(), std::time::Duration::from_millis(10));
        assert_eq!(
            state.fail_and_get_delay(),
            std::time::Duration::from_millis(10)
        );
        assert_eq!(state.current_delay(), std::time::Duration::from_millis(25));
        assert_eq!(
            state.fail_and_get_delay(),
            std::time::Duration::from_millis(25)
        );
        assert_eq!(state.current_delay(), std::time::Duration::from_millis(25));
        assert_eq!(state.attempts(), 2);

        state.reset();

        assert_eq!(state.current_delay(), std::time::Duration::from_millis(10));
        assert_eq!(state.attempts(), 0);
    }

    #[tokio::test]
    async fn establish_order_book_recovers_after_initial_connect_failure() {
        let adapter = TestAdapter;
        let connection = FlakyConnection {
            remaining_failures: 1,
        };
        let snapshot_client = TestSnapshotClient;
        let mut engine = AsyncMarketDataEngine::new(adapter, connection, snapshot_client);
        let subscription =
            StreamSubscription::order_book("BTCUSDT", 50).with_market_type(MarketType::Spot);
        let mut health = EngineHealth::default();
        let mut reconnect_state = ReconnectState::new(ReconnectPolicy {
            initial_delay: std::time::Duration::from_millis(1),
            max_delay: std::time::Duration::from_millis(2),
            multiplier: 2,
        });

        let bootstrap = engine
            .establish_order_book(
                &subscription,
                || {
                    OrderBookHydrator::new(
                        HydrationConfig::default(),
                        BTreeOrderBookProjector::default(),
                    )
                },
                &mut health,
                &mut reconnect_state,
                RecoveryMode::Startup,
                "initial bootstrap",
            )
            .await
            .expect("establish order book");

        assert_eq!(bootstrap.outcome.decision, HydrationDecision::Applied);
        assert_eq!(bootstrap.hydrator.state().status, crate::SyncStatus::Live);
        assert_eq!(health.phase, EnginePhase::Live);
        assert_eq!(health.successful_reconnects, 1);
        assert_eq!(health.consecutive_failures, 0);
        assert!(health.last_error.is_none());
        assert_eq!(reconnect_state.attempts(), 0);
    }

    #[tokio::test]
    async fn establish_order_book_recovers_after_reconnect_storm() {
        let adapter = TestAdapter;
        let connection = FlakyConnection {
            remaining_failures: 3,
        };
        let snapshot_client = TestSnapshotClient;
        let mut engine = AsyncMarketDataEngine::new(adapter, connection, snapshot_client);
        let subscription =
            StreamSubscription::order_book("BTCUSDT", 50).with_market_type(MarketType::Spot);
        let mut health = EngineHealth::default();
        let mut reconnect_state = ReconnectState::new(ReconnectPolicy {
            initial_delay: std::time::Duration::ZERO,
            max_delay: std::time::Duration::ZERO,
            multiplier: 2,
        });

        let bootstrap = engine
            .establish_order_book(
                &subscription,
                || {
                    OrderBookHydrator::new(
                        HydrationConfig::default(),
                        BTreeOrderBookProjector::default(),
                    )
                },
                &mut health,
                &mut reconnect_state,
                RecoveryMode::Reconnect,
                "reconnect storm",
            )
            .await
            .expect("establish order book");

        assert_eq!(bootstrap.outcome.decision, HydrationDecision::Applied);
        assert_eq!(bootstrap.hydrator.state().status, crate::SyncStatus::Live);
        assert_eq!(health.phase, EnginePhase::Live);
        assert_eq!(health.successful_reconnects, 1);
        assert_eq!(health.consecutive_failures, 0);
        assert!(health.last_error.is_none());
        assert_eq!(reconnect_state.attempts(), 0);
    }

    #[tokio::test]
    async fn establish_order_book_retries_after_rate_limited_snapshot_failure() {
        let adapter = TestAdapter;
        let connection = TestConnection::default();
        let snapshot_client = FlakySnapshotClient {
            remaining_failures: Mutex::new(2),
            error_message: "429 rate limit",
        };
        let mut engine = AsyncMarketDataEngine::new(adapter, connection, snapshot_client);
        let subscription =
            StreamSubscription::order_book("BTCUSDT", 50).with_market_type(MarketType::Spot);
        let mut health = EngineHealth::default();
        let mut reconnect_state = ReconnectState::new(ReconnectPolicy {
            initial_delay: std::time::Duration::ZERO,
            max_delay: std::time::Duration::ZERO,
            multiplier: 2,
        });

        let bootstrap = engine
            .establish_order_book(
                &subscription,
                || {
                    OrderBookHydrator::new(
                        HydrationConfig::default(),
                        BTreeOrderBookProjector::default(),
                    )
                },
                &mut health,
                &mut reconnect_state,
                RecoveryMode::Startup,
                "rate limit recovery",
            )
            .await
            .expect("establish order book");

        assert_eq!(bootstrap.outcome.decision, HydrationDecision::Applied);
        assert_eq!(bootstrap.hydrator.state().status, crate::SyncStatus::Live);
        assert_eq!(health.phase, EnginePhase::Live);
        assert_eq!(health.successful_reconnects, 1);
        assert_eq!(health.consecutive_failures, 0);
        assert!(health.last_error.is_none());
        assert_eq!(reconnect_state.attempts(), 0);
    }

    #[tokio::test]
    async fn managed_order_book_stream_bootstraps_and_applies_deltas() {
        let adapter = TestAdapter;
        let connection = TestConnection {
            messages: VecDeque::from([String::from("delta:11")]),
            ..Default::default()
        };
        let snapshot_client = TestSnapshotClient;
        let engine = AsyncMarketDataEngine::new(adapter, connection, snapshot_client);
        let subscription =
            StreamSubscription::order_book("BTCUSDT", 50).with_market_type(MarketType::Spot);
        let mut stream = engine.managed_order_book_stream(
            subscription,
            || {
                OrderBookHydrator::new(
                    HydrationConfig::default(),
                    BTreeOrderBookProjector::default(),
                )
            },
            ReconnectPolicy {
                initial_delay: std::time::Duration::ZERO,
                max_delay: std::time::Duration::ZERO,
                multiplier: 2,
            },
        );

        let bootstrap = stream
            .next()
            .await
            .expect("bootstrap item")
            .expect("bootstrap result");
        assert_eq!(bootstrap.event, ManagedOrderBookEvent::Bootstrap);
        assert_eq!(bootstrap.recovery_mode, Some(RecoveryMode::Startup));
        assert_eq!(bootstrap.book.sequence, Some(10));

        let update = stream
            .next()
            .await
            .expect("update item")
            .expect("update result");
        assert_eq!(update.event, ManagedOrderBookEvent::Update);
        assert_eq!(update.recovery_mode, None);
        assert_eq!(update.book.sequence, Some(11));
        assert_eq!(update.book.bids[0].amount.to_string(), "2.0");
    }

    #[tokio::test]
    async fn managed_order_book_stream_reestablishes_after_parse_failures() {
        let adapter = TestAdapter;
        let connection = TestConnection {
            messages: VecDeque::from([String::from("bad-message")]),
            ..Default::default()
        };
        let snapshot_client = TestSnapshotClient;
        let engine = AsyncMarketDataEngine::new(adapter, connection, snapshot_client);
        let subscription =
            StreamSubscription::order_book("BTCUSDT", 50).with_market_type(MarketType::Spot);
        let mut stream = engine.managed_order_book_stream(
            subscription,
            || {
                OrderBookHydrator::new(
                    HydrationConfig::default(),
                    BTreeOrderBookProjector::default(),
                )
            },
            ReconnectPolicy {
                initial_delay: std::time::Duration::ZERO,
                max_delay: std::time::Duration::ZERO,
                multiplier: 2,
            },
        );

        let first = stream
            .next()
            .await
            .expect("first item")
            .expect("first bootstrap");
        assert_eq!(first.event, ManagedOrderBookEvent::Bootstrap);
        assert_eq!(first.recovery_mode, Some(RecoveryMode::Startup));

        let second = stream
            .next()
            .await
            .expect("second item")
            .expect("reconnect bootstrap");
        assert_eq!(second.event, ManagedOrderBookEvent::Bootstrap);
        assert_eq!(second.recovery_mode, Some(RecoveryMode::Reconnect));
        assert_eq!(second.engine.successful_reconnects, 1);
    }
}
