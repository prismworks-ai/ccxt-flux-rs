use crate::{
    api::{
        ErrorResponse, HeartbeatEvent, SCHEMA_VERSION, ServiceDescriptorResponse,
        ServiceHealthResponse, ServiceRoutes, StreamListResponse, WarningEvent,
    },
    registry::{SidecarRegistry, StreamState},
};
use async_stream::stream;
use axum::{
    Json, Router,
    extract::{Path, State},
    http::StatusCode,
    response::{
        IntoResponse,
        sse::{Event, KeepAlive, Sse},
    },
    routing::get,
};
use std::{convert::Infallible, sync::Arc, time::Duration};
use tokio::sync::broadcast;

#[cfg(test)]
const SSE_HEARTBEAT_INTERVAL: Duration = Duration::from_millis(50);
#[cfg(not(test))]
const SSE_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(15);

const SSE_COMMENT_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(30);

pub fn build_router(registry: Arc<SidecarRegistry>) -> Router {
    Router::new()
        .route("/", get(root))
        .route("/health", get(service_health))
        .route("/v1alpha1/streams", get(list_streams))
        .route("/v1alpha1/streams/{stream_id}/health", get(stream_health))
        .route("/v1alpha1/streams/{stream_id}/current", get(current_stream))
        .route("/v1alpha1/streams/{stream_id}/sse", get(stream_sse))
        .with_state(registry)
}

async fn root(State(registry): State<Arc<SidecarRegistry>>) -> Json<ServiceDescriptorResponse> {
    Json(ServiceDescriptorResponse {
        schema_version: SCHEMA_VERSION,
        service: "ccxt-flux-sidecar",
        version: env!("CARGO_PKG_VERSION"),
        streams: registry.list_descriptors(),
        routes: ServiceRoutes {
            health: "/health",
            streams: "/v1alpha1/streams",
            stream_health: "/v1alpha1/streams/{stream_id}/health",
            stream_current: "/v1alpha1/streams/{stream_id}/current",
            stream_sse: "/v1alpha1/streams/{stream_id}/sse",
        },
    })
}

async fn service_health(
    State(registry): State<Arc<SidecarRegistry>>,
) -> Json<ServiceHealthResponse> {
    let streams = registry.health_summaries().await;
    let ready_streams = streams.iter().filter(|stream| stream.ready).count();

    Json(ServiceHealthResponse {
        schema_version: SCHEMA_VERSION,
        service: "ccxt-flux-sidecar",
        total_streams: streams.len(),
        ready_streams,
        streams,
    })
}

async fn list_streams(State(registry): State<Arc<SidecarRegistry>>) -> Json<StreamListResponse> {
    Json(StreamListResponse {
        schema_version: SCHEMA_VERSION,
        streams: registry.list_descriptors(),
    })
}

async fn stream_health(
    Path(stream_id): Path<String>,
    State(registry): State<Arc<SidecarRegistry>>,
) -> impl IntoResponse {
    let Some(stream) = registry.get(&stream_id) else {
        return not_found_response(
            "stream_not_found",
            format!("unknown stream id `{stream_id}`"),
        );
    };

    (StatusCode::OK, Json(stream.health_response().await)).into_response()
}

async fn current_stream(
    Path(stream_id): Path<String>,
    State(registry): State<Arc<SidecarRegistry>>,
) -> impl IntoResponse {
    let Some(stream) = registry.get(&stream_id) else {
        return not_found_response(
            "stream_not_found",
            format!("unknown stream id `{stream_id}`"),
        );
    };

    current_for_stream(stream).await
}

async fn current_for_stream(stream: Arc<StreamState>) -> axum::response::Response {
    match stream.latest().await {
        Some(event) => (StatusCode::OK, Json(event)).into_response(),
        None => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(ErrorResponse {
                schema_version: SCHEMA_VERSION,
                error: "stream_not_ready",
                message: "stream data is not live yet".to_string(),
            }),
        )
            .into_response(),
    }
}

async fn stream_sse(
    Path(stream_id): Path<String>,
    State(registry): State<Arc<SidecarRegistry>>,
) -> impl IntoResponse {
    let Some(stream) = registry.get(&stream_id) else {
        return not_found_response(
            "stream_not_found",
            format!("unknown stream id `{stream_id}`"),
        );
    };

    sse_for_stream(stream).await.into_response()
}

async fn sse_for_stream(
    stream_state: Arc<StreamState>,
) -> Sse<impl futures_util::Stream<Item = Result<Event, Infallible>>> {
    let mut rx = stream_state.subscribe();
    let stream = stream! {
        if let Some(latest) = stream_state.latest().await {
            yield Ok(Event::default().event("bootstrap").json_data(latest).expect("serialize bootstrap event"));
        }

        let mut heartbeat = tokio::time::interval(SSE_HEARTBEAT_INTERVAL);
        heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        heartbeat.tick().await;

        loop {
            tokio::select! {
                received = rx.recv() => {
                    match received {
                        Ok(event) => {
                            yield Ok(Event::default().event(event.event_name()).json_data(event).expect("serialize stream event"));
                        }
                        Err(broadcast::error::RecvError::Lagged(skipped)) => {
                            yield Ok(
                                Event::default()
                                    .event("warning")
                                    .json_data(WarningEvent {
                                        schema_version: SCHEMA_VERSION,
                                        event: "warning",
                                        skipped: skipped.into(),
                                        message: "client fell behind the sidecar broadcast buffer",
                                    })
                                    .expect("serialize lag warning")
                            );
                        }
                        Err(broadcast::error::RecvError::Closed) => break,
                    }
                }
                _ = heartbeat.tick() => {
                    yield Ok(
                        Event::default()
                            .event("heartbeat")
                            .json_data(HeartbeatEvent {
                                schema_version: SCHEMA_VERSION,
                                event: "heartbeat",
                                emitted_at_ms: unix_timestamp_ms(),
                                stream: stream_state.descriptor().clone(),
                            })
                            .expect("serialize heartbeat event")
                    );
                }
            }
        }
    };

    Sse::new(stream).keep_alive(KeepAlive::new().interval(SSE_COMMENT_KEEPALIVE_INTERVAL))
}

fn unix_timestamp_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn not_found_response(error: &'static str, message: String) -> axum::response::Response {
    (
        StatusCode::NOT_FOUND,
        Json(ErrorResponse {
            schema_version: SCHEMA_VERSION,
            error,
            message,
        }),
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use super::build_router;
    use crate::{
        api::{OrderBookEnvelope, StreamDescriptor, StreamEnvelope, TradeEnvelope},
        registry::{SidecarRegistry, StreamState},
    };
    use axum::{
        body::{Body, to_bytes},
        http::Request,
    };
    use ccxt_flux_core::{
        BookSyncState, EngineHealth, HydrationDecision, MarketType, OrderBook, OrderBookLevel,
        SequenceWindow, SyncStatus, Trade,
    };
    use reqwest::Client;
    use rust_decimal::Decimal;
    use std::sync::Arc;
    use tokio::net::TcpListener;
    use tower::ServiceExt;

    #[tokio::test]
    async fn root_and_stream_listing_routes_render_registry() {
        let state = Arc::new(StreamState::new(StreamDescriptor {
            id: "bybit-spot-btcusdt-orderbook-50".to_string(),
            exchange: "bybit".to_string(),
            channel: "orderbook".to_string(),
            symbol: "BTCUSDT".to_string(),
            channel_parameter: Some("50".to_string()),
            category: "spot".to_string(),
            market_type: Some(ccxt_flux_core::MarketType::Spot),
            testnet: false,
        }));
        let registry = Arc::new(SidecarRegistry::new(vec![state]));
        let app = build_router(registry);

        let root = app
            .clone()
            .oneshot(Request::builder().uri("/").body(Body::empty()).unwrap())
            .await
            .expect("root response");
        assert_eq!(root.status(), axum::http::StatusCode::OK);
        let body = to_bytes(root.into_body(), usize::MAX)
            .await
            .expect("root body");
        let json: serde_json::Value = serde_json::from_slice(&body).expect("root json");
        assert_eq!(json["schema_version"], "v1alpha1");

        let list = app
            .oneshot(
                Request::builder()
                    .uri("/v1alpha1/streams")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .expect("list response");
        assert_eq!(list.status(), axum::http::StatusCode::OK);
        let body = to_bytes(list.into_body(), usize::MAX)
            .await
            .expect("list body");
        let json: serde_json::Value = serde_json::from_slice(&body).expect("list json");
        assert_eq!(json["streams"][0]["id"], "bybit-spot-btcusdt-orderbook-50");
    }

    #[tokio::test]
    async fn current_route_returns_not_ready_without_live_book() {
        let state = Arc::new(StreamState::new(StreamDescriptor {
            id: "bybit-spot-btcusdt-orderbook-50".to_string(),
            exchange: "bybit".to_string(),
            channel: "orderbook".to_string(),
            symbol: "BTCUSDT".to_string(),
            channel_parameter: Some("50".to_string()),
            category: "spot".to_string(),
            market_type: Some(ccxt_flux_core::MarketType::Spot),
            testnet: false,
        }));
        let registry = Arc::new(SidecarRegistry::new(vec![state]));
        let app = build_router(registry);

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/v1alpha1/streams/bybit-spot-btcusdt-orderbook-50/current")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .expect("current response");
        assert_eq!(
            response.status(),
            axum::http::StatusCode::SERVICE_UNAVAILABLE
        );
    }

    #[tokio::test]
    async fn tcp_health_and_stream_routes_serve_live_stream_state() {
        let state = Arc::new(StreamState::new(StreamDescriptor {
            id: "bybit-spot-btcusdt-orderbook-50".to_string(),
            exchange: "bybit".to_string(),
            channel: "orderbook".to_string(),
            symbol: "BTCUSDT".to_string(),
            channel_parameter: Some("50".to_string()),
            category: "spot".to_string(),
            market_type: Some(MarketType::Spot),
            testnet: false,
        }));
        state
            .set_health(EngineHealth {
                phase: ccxt_flux_core::EnginePhase::Live,
                consecutive_failures: 0,
                successful_reconnects: 1,
                resync_count: 0,
                last_error: None,
            })
            .await;
        state
            .publish(StreamEnvelope::OrderBook(OrderBookEnvelope {
                schema_version: crate::api::SCHEMA_VERSION,
                event: "bootstrap".to_string(),
                recovery_mode: "startup".to_string(),
                emitted_at_ms: 1,
                stream: state.descriptor().clone(),
                decision: HydrationDecision::Applied,
                sync: BookSyncState {
                    status: SyncStatus::Live,
                    window: SequenceWindow {
                        last_applied: Some(20),
                        buffered_from: None,
                        buffered_to: None,
                    },
                },
                engine: EngineHealth {
                    phase: ccxt_flux_core::EnginePhase::Live,
                    consecutive_failures: 0,
                    successful_reconnects: 1,
                    resync_count: 0,
                    last_error: None,
                },
                book: OrderBook {
                    exchange: "bybit".to_string(),
                    symbol: "BTCUSDT".to_string(),
                    timestamp_ms: 1,
                    nonce: Some(10),
                    sequence: Some(20),
                    bids: vec![OrderBookLevel {
                        price: Decimal::from_str_exact("100.0").unwrap(),
                        amount: Decimal::from_str_exact("1.0").unwrap(),
                    }],
                    asks: vec![OrderBookLevel {
                        price: Decimal::from_str_exact("101.0").unwrap(),
                        amount: Decimal::from_str_exact("1.5").unwrap(),
                    }],
                },
            }))
            .await;

        let registry = Arc::new(SidecarRegistry::new(vec![Arc::clone(&state)]));
        let app = build_router(registry);
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind tcp");
        let addr = listener.local_addr().expect("listener addr");
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.expect("serve app");
        });

        let client = Client::new();
        let health = client
            .get(format!("http://{addr}/health"))
            .send()
            .await
            .expect("service health");
        assert!(health.status().is_success());
        let health_json: serde_json::Value = health.json().await.expect("service health json");
        assert_eq!(health_json["ready_streams"], 1);
        assert_eq!(
            health_json["streams"][0]["stream"]["id"],
            "bybit-spot-btcusdt-orderbook-50"
        );

        let current = client
            .get(format!(
                "http://{addr}/v1alpha1/streams/bybit-spot-btcusdt-orderbook-50/current"
            ))
            .send()
            .await
            .expect("current");
        assert!(current.status().is_success());
        let current_json: serde_json::Value = current.json().await.expect("current json");
        assert_eq!(
            current_json["stream"]["id"],
            "bybit-spot-btcusdt-orderbook-50"
        );
        assert_eq!(current_json["sequence"], 20);

        let mut sse = client
            .get(format!(
                "http://{addr}/v1alpha1/streams/bybit-spot-btcusdt-orderbook-50/sse"
            ))
            .send()
            .await
            .expect("sse response");
        assert!(sse.status().is_success());
        let chunk = sse
            .chunk()
            .await
            .expect("sse first chunk")
            .expect("sse bootstrap payload");
        let body = String::from_utf8(chunk.to_vec()).expect("utf8 sse chunk");
        assert!(body.contains("event: bootstrap"));
        assert!(body.contains("\"schema_version\":\"v1alpha1\""));
        assert!(body.contains("\"sequence\":20"));

        let chunk = sse
            .chunk()
            .await
            .expect("sse second chunk")
            .expect("sse heartbeat payload");
        let body = String::from_utf8(chunk.to_vec()).expect("utf8 heartbeat chunk");
        assert!(body.contains("event: heartbeat"));

        server.abort();
        let _ = server.await;
    }

    #[tokio::test]
    async fn generic_routes_serve_trade_streams() {
        let state = Arc::new(StreamState::new(StreamDescriptor {
            id: "bybit-linear-btcusdt-trade".to_string(),
            exchange: "bybit".to_string(),
            channel: "trade".to_string(),
            symbol: "BTCUSDT".to_string(),
            channel_parameter: None,
            category: "linear".to_string(),
            market_type: Some(MarketType::PerpetualLinear),
            testnet: false,
        }));
        state
            .set_health(EngineHealth {
                phase: ccxt_flux_core::EnginePhase::Live,
                consecutive_failures: 0,
                successful_reconnects: 0,
                resync_count: 0,
                last_error: None,
            })
            .await;
        state
            .publish(StreamEnvelope::Trade(TradeEnvelope {
                schema_version: crate::api::SCHEMA_VERSION,
                event: "trade".to_string(),
                recovery_mode: "startup".to_string(),
                emitted_at_ms: 1,
                stream: state.descriptor().clone(),
                engine: EngineHealth {
                    phase: ccxt_flux_core::EnginePhase::Live,
                    consecutive_failures: 0,
                    successful_reconnects: 0,
                    resync_count: 0,
                    last_error: None,
                },
                trade: Trade {
                    exchange: "bybit".to_string(),
                    symbol: "BTCUSDT".to_string(),
                    trade_id: Some("t-1".to_string()),
                    timestamp_ms: 1,
                    side: Some("Buy".to_string()),
                    price: Decimal::from_str_exact("100.0").unwrap(),
                    amount: Decimal::from_str_exact("0.5").unwrap(),
                },
            }))
            .await;

        let registry = Arc::new(SidecarRegistry::new(vec![Arc::clone(&state)]));
        let app = build_router(registry);

        let current = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/v1alpha1/streams/bybit-linear-btcusdt-trade/current")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .expect("trade current");
        assert_eq!(current.status(), axum::http::StatusCode::OK);
        let body = to_bytes(current.into_body(), usize::MAX)
            .await
            .expect("trade current body");
        let json: serde_json::Value = serde_json::from_slice(&body).expect("trade current json");
        assert_eq!(json["event"], "trade");
        assert_eq!(json["symbol"], "BTCUSDT");

        let health = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/v1alpha1/streams/bybit-linear-btcusdt-trade/health")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .expect("trade health");
        assert_eq!(health.status(), axum::http::StatusCode::OK);
        let body = to_bytes(health.into_body(), usize::MAX)
            .await
            .expect("trade health body");
        let json: serde_json::Value = serde_json::from_slice(&body).expect("trade health json");
        assert_eq!(json["ready"], true);
        assert_eq!(json["latest_sequence"], serde_json::Value::Null);
    }
}
