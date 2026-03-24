# Integration Ergonomics Plan

This plan converts the developer feedback about high integration friction into concrete product work.

## Goal

Reduce downstream integration cost for both embedded Rust users and non-Rust consumers without weakening the deterministic hydration and recovery guarantees that make `ccxt-flux-rs` useful.

## Scope

1. Managed embedded order book stream API that owns reconnect, snapshot bootstrap, and resync internally.
2. Batteries-included Bybit constructors and concrete aliases for the common embedded path.
3. A `ccxt_flux_core::prelude` plus trait re-exports to remove cryptic "method not found" errors.
4. Numeric helpers on `OrderBook` and `OrderBookLevel` for analytics-oriented consumers.
5. A stronger sidecar binary surface with YAML configuration, non-HTTP output sinks, and multi-channel stream support.
6. Documentation and regression tests that keep the ergonomic layer aligned with the correctness layer.

## Assumptions

- The embedded ergonomic layer should be additive. Existing low-level runtime and adapter contracts remain available.
- Deterministic `Decimal` state remains the canonical internal representation. `f64` helpers are convenience views only.
- Pre-alpha compatibility rules allow tightening public traits when it materially improves the product surface.
- The sidecar continues to expose the existing HTTP/SSE service even when additional outputs are configured.

## Workstreams

### 1. Core managed stream API

Deliverables:

- add projector snapshot reconstruction to the shared `OrderBookProjector` contract
- add `OrderBookHydrator::projected_book()`
- add `ManagedOrderBookEvent`, `ManagedOrderBookUpdate`, and `ManagedOrderBookStream`
- add `AsyncMarketDataEngine::managed_order_book_stream(...)`

Verification:

- managed stream yields an initial bootstrap update
- live deltas are projected without user-managed reconnect state
- parse/apply failures trigger internal re-establishment and emit a fresh bootstrap update

Status: completed

### 2. Bybit batteries-included embedded path

Deliverables:

- add `BybitEngine` concrete alias
- add `BybitAdapter::market_type()`
- add `BybitAdapter::order_book_subscription(...)`
- add `BybitAdapter::snapshot_client()`
- add `BybitAdapter::into_engine()`
- add `BybitAdapter::subscribe_order_book(...)`
- factor shared default Bybit hydrator settings into `default_order_book_hydrator()`

Verification:

- common Bybit embedded path is one adapter constructor plus one managed subscription call
- sidecar and embedded Bybit defaults share the same hydration policy

Status: completed

### 3. Prelude and numeric ergonomics

Deliverables:

- add `ccxt_flux_core::prelude`
- re-export `OrderBookProjector` and managed stream types from `ccxt-flux-core`
- add `best_bid`, `best_ask`, `mid_price`, `mid_price_f64`, `imbalance`, `imbalance_f64`
- add `price_f64` and `amount_f64` on `OrderBookLevel`

Verification:

- prelude import covers the common trait-heavy embedded workflow
- numeric helpers return expected values and handle empty books safely

Status: completed

### 4. Sidecar configuration and output sinks

Deliverables:

- add `--config <yaml>` runtime configuration path
- add repeated `--output` CLI options
- support `redis://...?...stream=<name>` output targets
- support `unix:///path/to/socket` output targets
- wire outputs into `StreamState::publish(...)`

Verification:

- YAML config resolves to the same runtime setup shape as CLI
- Unix socket output emits JSONL payloads to connected clients
- existing HTTP/SSE routes continue to work with configured outputs

Status: completed

### 5. Sidecar stateless stream support

Deliverables:

- add `trade` and `ticker` support to sidecar stream specs
- add `kline` and `allLiquidation` support to sidecar stream specs
- add a stateless sidecar runner with internal reconnect handling
- generalize sidecar envelopes, registry storage, and output sinks beyond order books
- keep `/v1alpha1/streams/{stream_id}/current` and `/sse` generic across channel types
- widen Python and TypeScript package clients with generic and per-channel stream helpers

Verification:

- CLI and YAML config accept `bybit:<category>:<symbol>:trade`, `...:ticker`, `...:kline:<interval>`, and `...:allLiquidation`
- sidecar publishes trade, ticker, kline, and allLiquidation envelopes to generic current and SSE routes
- package examples use published crates and clients to consume the supported channels

Status: completed

### 6. Documentation and rollout notes

Deliverables:

- document the new embedded Bybit path
- document sidecar YAML and output sink configuration
- record the implementation strategy and verification steps in-repo

Verification:

- README and product-surface docs reflect the implemented API instead of the old boilerplate-only path

Status: completed

## Tradeoffs

- The managed stream API returns rich updates instead of only `OrderBook` values so engine health and synchronization state remain visible to the caller.
- Redis output is best-effort and reconnects lazily after failures. It is intended as an integration sink, not a replacement for the in-process broadcast buffer.
- YAML configuration is a full runtime-config path, not a field-by-field merge with CLI defaults. This keeps resolution logic predictable.

## Validation

Local verification command:

```bash
cargo test --workspace
```

Current result after implementation:

- workspace tests pass
- live Bybit tests remain present and ignored by default
