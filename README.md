# ccxt-flux-rs

[![License: Apache-2.0](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)
[![crates.io](https://img.shields.io/crates/v/ccxt-flux-sidecar.svg)](https://crates.io/crates/ccxt-flux-sidecar)
[![docs.rs](https://img.shields.io/docsrs/ccxt-flux-sidecar)](https://docs.rs/ccxt-flux-sidecar)
[![PyPI](https://img.shields.io/pypi/v/ccxt-flux-sidecar.svg)](https://pypi.org/project/ccxt-flux-sidecar/)
[![npm](https://img.shields.io/npm/v/%40ccxt-flux%2Fsidecar-client/alpha.svg)](https://www.npmjs.com/package/@ccxt-flux/sidecar-client)
![Rust 1.89+](https://img.shields.io/badge/rust-1.89%2B-orange)
![Async First](https://img.shields.io/badge/runtime-async--first-0a7ea4)
![Bybit V5](https://img.shields.io/badge/exchange-Bybit%20V5-18181b)

`ccxt-flux-rs` is a Rust market data engine for CCXT users who need reliable, high-performance exchange streaming.

This repository is published under the `prismworks-ai` organization and maintained by `PrismWorks AI Inc.`.

It solves one specific problem: turning exchange WebSocket feeds plus REST snapshots into a deterministic live order book that Python and TypeScript apps can trust.

The library is being built async-first. Network transport, subscription orchestration, and snapshot fetching are async; parsing and local state projection stay synchronous inside that runtime.

## What It Solves

If you use `ccxt`, `ccxt.pro`, or a native exchange SDK today, the hardest part of public market data is usually not opening the socket. It is keeping local market state correct when:

- you need to merge a REST snapshot with WebSocket deltas
- the exchange sends sequence-bearing updates that can arrive stale or out of order
- the stream disconnects and needs reconnect plus re-bootstrap
- your trading app is in Python or TypeScript, but correctness pressure sits in the market-data layer

`ccxt-flux-rs` moves that logic into a Rust engine and sidecar so your app can keep its existing SDK for orders while delegating public market-data correctness.

## Why Sidecar

The first product surface is a local sidecar service.

That means:

- keep `ccxt` or the Bybit SDK for trading and private endpoints
- replace fragile public order book websocket logic with `ccxt-flux-sidecar`
- consume a hydrated live book over local HTTP or SSE from Python or TypeScript

This is a better first integration surface than embedded bindings because it works across runtimes immediately and keeps the Rust engine isolated, testable, and operationally simple.

## Who Should Use This

- teams using `ccxt` or `ccxt.pro` that want a more reliable public order book path
- teams using Bybit's native SDK but tired of maintaining websocket hydration and recovery code
- Python or TypeScript apps that want exchange-grade market state without rewriting the rest of the stack in Rust

## Quickstart

Install the published sidecar binary:

```bash
cargo install ccxt-flux-sidecar --version 0.1.0-alpha.3
```

Start the Bybit sidecar:

```bash
RUST_LOG=info ccxt-flux-sidecar \
  --listen 127.0.0.1:9001 \
  --stream bybit:spot:BTCUSDT:orderbook:50
```

Then:

1. discover the stream id with `GET /v1alpha1/streams`
2. read the latest hydrated book from `GET /v1alpha1/streams/{stream_id}/current`
3. subscribe to live updates from `GET /v1alpha1/streams/{stream_id}/sse`

Bybit integration examples:

- Python + `ccxt`
- Python + Bybit native SDK
- TypeScript + `ccxt`
- TypeScript + Bybit native SDK

See [docs/exchanges/BYBIT.md](docs/exchanges/BYBIT.md).
Copyable example assets live in [examples/sidecar/bybit-spot.yaml](examples/sidecar/bybit-spot.yaml), [examples/python/bybit_sidecar_client.py](examples/python/bybit_sidecar_client.py), and [examples/typescript/bybit_sidecar_client.ts](examples/typescript/bybit_sidecar_client.ts).

Embedded Rust quickstart:

```bash
cargo add ccxt-flux-adapters@0.1.0-alpha.3
cargo add ccxt-flux-core@0.1.0-alpha.3
cargo add futures-util
cargo add tokio --features macros,rt-multi-thread
```

```rust
use ccxt_flux_adapters::{BybitAdapter, BybitMarketCategory};
use ccxt_flux_core::prelude::*;
use futures_util::StreamExt;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut stream = BybitAdapter::new(BybitMarketCategory::Spot, false)
        .subscribe_order_book("BTCUSDT", 50);

    while let Some(update) = stream.next().await {
        let update = update?;
        let mid = update.book.mid_price_f64();
        println!(
            "event={:?} seq={:?} mid={mid:?}",
            update.event,
            update.book.sequence
        );
    }

    Ok(())
}
```

Current distribution status:

- GitHub repo and prereleases: available; the `v0.1.0-alpha.3` prerelease currently has no binary assets. Manual Release Sidecar workflow runs provide development archives and checksums as Actions artifacts.
- npm package: latest verified publication is `@ccxt-flux/sidecar-client@0.1.0-alpha.2`; alpha.3 publishing is pending registry access
- PyPI package: latest verified publication is `ccxt-flux-sidecar==0.1.0a2`; alpha.3 publishing is pending registry access
- crates.io crates: published at `0.1.0-alpha.3`

Install by surface:

```bash
pip install ccxt-flux-sidecar==0.1.0a2
npm install @ccxt-flux/sidecar-client@alpha
cargo install ccxt-flux-sidecar --version 0.1.0-alpha.3
cargo add ccxt-flux-adapters@0.1.0-alpha.3
cargo add ccxt-flux-core@0.1.0-alpha.3
```

The examples on `main` use newer client APIs than the published alpha.2 clients. To run those examples, build the sidecar and install the clients from the same checkout:

```bash
cargo install --path crates/ccxt-flux-sidecar --locked
pip install ./clients/python
npm --prefix clients/typescript ci
npm --prefix clients/typescript run build
# From the consuming TypeScript project:
npm install /absolute/path/to/ccxt-flux-rs/clients/typescript
```

## Project Direction

Development requires Rust 1.89+, Python 3.11+, and Node.js 22.12+. Rust, Python, and TypeScript dependency resolutions are checked in as `Cargo.lock`, `clients/python/uv.lock`, and `clients/typescript/package-lock.json`. CI checks the minimum Rust version and runs client transport tests. Dependency Audit checks RustSec, npm, and Python advisories on pushes, pull requests, and weekly; Dependabot covers Cargo, npm, uv, and GitHub Actions.

This is not intended to be a full rewrite of CCXT in Rust.

The goal is to build a real-time data engine that:

- normalizes exchange market data into CCXT-compatible shapes
- solves order book hydration correctly
- handles sequence gaps, re-syncs, and recovery
- provides a strong Rust core first, with bindings added later if justified

## Initial Scope

The first versions of this project will prioritize:

- a small number of major exchanges
- correctness over breadth
- deterministic replayable state transitions
- CCXT-compatible output models at the public API boundary

Current first adapter target:

- Bybit V5 public market data streams

The internal engine may use stricter or more efficient Rust-native representations where needed, then convert to compatible external structures.

## Exchange Support

Only exchanges listed here have an implemented adapter or product surface.

| Exchange | Exchange API | Current Scope | Product Surface | Exchange Guide |
| --- | --- | --- | --- | --- |
| Bybit | V5 public market data | Public order book hydration, replay, reconnect, resync, sidecar delivery | Rust runtime and `ccxt-flux-sidecar` | [docs/exchanges/BYBIT.md](docs/exchanges/BYBIT.md) |

## Non-Goals

At least initially, this project does not aim to:

- replace the entire CCXT ecosystem
- support every exchange from day one
- optimize for trading execution before data correctness is solid
- ship Python or Node bindings before the Rust engine is stable

## Planned Capabilities

- WebSocket adapters for selected exchanges
- REST snapshot fetch and reconciliation pipeline
- normalized `Ticker`, `Trade`, and `OrderBook` models
- deterministic order book hydration
- gap detection and automatic recovery
- replay tests using recorded exchange payloads
- latency and state health metrics

## Implemented Foundation

Current implemented pieces:

- standardized adapter contracts for capabilities, transport, snapshots, and hydration policy
- async runtime foundation for connect, subscribe, snapshot bootstrap, and event intake
- managed embedded order book streams with automatic bootstrap, reconnect, and resync handling
- concrete Tokio WebSocket and reqwest-based snapshot client implementations
- batteries-included Bybit engine construction plus a concrete `BybitEngine` alias
- automatic Rustls provider bootstrap inside the built-in runtime clients
- structured tracing around connect, snapshot, hydration, and recovery paths
- runtime metrics instrumentation for connect attempts, snapshot latency, hydration outcomes, and engine health
- Prometheus exporter wiring in the Bybit example
- raw websocket and snapshot payload capture as JSONL for replay/debugging
- a `ccxt_flux_core::prelude` plus order book numeric helpers for analytics-heavy consumers
- first sidecar service foundation with a versioned API, stream registry, and thin published Python/TypeScript clients
- sidecar YAML configuration plus optional Redis Stream and Unix socket outputs
- typed subscription model for market data channels
- Bybit V5 public parser for trades, tickers, and order book messages
- generic order book hydrator with buffering, sequence tracking, and resync signaling
- replay-based hydration tests
- reusable adapter conformance helpers in `ccxt-flux-testing`
- a Bybit integration test that exercises the shared adapter contract
- captured JSONL replay helpers in `ccxt-flux-testing`
- Bybit replay fixture tests for successful and captured-failure paths
- stricter Bybit parser invariants for topic/data symbol matching, snapshot ordering, duplicate prices, and level-1 snapshot-only behavior

## Current Maturity

Current state for Bybit:

- credible early runtime for public market data
- live bootstrap, reconnect, and resync-aware recovery are implemented
- structured tracing and metrics instrumentation are present and asserted in tests
- live integration tests and a bounded soak test exist, but are ignored by default
- scheduled daily soak automation exists through GitHub Actions
- raw payload capture and Prometheus wiring are available in the example runner
- a reusable adapter conformance harness exists and is already applied to Bybit
- captured JSONL payloads can now be replayed through adapter parsing and the hydrator in tests
- multiple trimmed real-capture replay excerpts now cover both early bid churn and a longer bid-plus-ask mutation window
- focused replay fixtures now also cover startup buffer-exhaustion resync and malformed live delta rejection using captured Bybit payloads
- reconnect/reset replay coverage now proves a fresh Bybit snapshot replaces stale pre-disconnect state before later deltas are applied
- an exact live forced-reconnect capture is now checked in and replayed, so recovery testing is no longer limited to composed reconnect scenarios
- an exact live forced-resync capture is now checked in and replayed as well, so both recovery modes are covered by observed traces
- control-frame handling now classifies Bybit rate-limit, service-restart, and session-saturation failures explicitly instead of treating them as generic transport strings
- malformed hybrid control/data frames are now rejected before they can be mistaken for market-data payloads
- a first local sidecar product surface now exists through `ccxt-flux-sidecar` with a versioned `v1alpha1` stream registry API
- current Bybit hardening follows the documented V5 public order book rules; the current public stream docs do not expose a checksum field

This is still not a general production-grade CCXT companion yet. The remaining gaps are deeper Bybit exchange semantics beyond the current order-book and control-frame rules, longer-run failure-injection coverage, dashboards and alerts, and broader multi-exchange consumer stabilization.

## Example

Compile and run the current Bybit public order book example with reconnect backoff and automatic resync bootstrap:

```bash
RUST_LOG=info cargo run -p ccxt-flux-adapters --example bybit_public_orderbook -- \
  --symbol BTCUSDT \
  --category spot \
  --depth 50 \
  --reconnect-delay-ms 500 \
  --reconnect-max-delay-ms 2000
```

Notes:

- the example emits structured logs through `tracing-subscriber`
- pass `--json-logs` for JSON output
- pass `--prometheus-listen 127.0.0.1:9000` to expose Prometheus metrics from the example
- pass `--capture-file ./captures/bybit-orderbook.jsonl` to append raw websocket and snapshot payloads for replay/debugging
- the built-in runtime clients install a Rustls provider automatically; no extra TLS bootstrap is required in the embedding binary

## Sidecar

Installed binary:

```bash
RUST_LOG=info ccxt-flux-sidecar \
  --listen 127.0.0.1:9001 \
  --stream bybit:spot:BTCUSDT:orderbook:50 \
  --stream bybit:spot:BTCUSDT:trade \
  --stream bybit:spot:BTCUSDT:ticker \
  --stream bybit:spot:BTCUSDT:kline:5 \
  --stream bybit:linear:BTCUSDT:allLiquidation \
  --output redis://127.0.0.1:6379/0?stream=ccxt-flux-books \
  --output unix:///tmp/ccxt-flux.sock
```

Or load the runtime from YAML:

```yaml
listen: 127.0.0.1:9001
json_logs: true
reconnect_delay_ms: 500
reconnect_max_delay_ms: 2000
streams:
  - bybit:spot:BTCUSDT:orderbook:50
  - bybit:spot:BTCUSDT:trade
  - bybit:spot:BTCUSDT:ticker
  - bybit:spot:BTCUSDT:kline:5
  - bybit:linear:BTCUSDT:allLiquidation
outputs:
  - redis://127.0.0.1:6379/0?stream=ccxt-flux-books
  - unix:///tmp/ccxt-flux.sock
```

```bash
RUST_LOG=info ccxt-flux-sidecar --config ./sidecar.yaml
```

From a repo checkout:

```bash
RUST_LOG=info cargo run -p ccxt-flux-sidecar -- \
  --listen 127.0.0.1:9001 \
  --stream bybit:spot:BTCUSDT:orderbook:50 \
  --stream bybit:spot:BTCUSDT:trade \
  --stream bybit:spot:BTCUSDT:ticker \
  --stream bybit:spot:BTCUSDT:kline:5 \
  --stream bybit:linear:BTCUSDT:allLiquidation
```

Current endpoints:

- `GET /health`
- `GET /v1alpha1/streams`
- `GET /v1alpha1/streams/{stream_id}/health`
- `GET /v1alpha1/streams/{stream_id}/current`
- `GET /v1alpha1/streams/{stream_id}/sse`

SSE notes:

- sparse streams emit a `heartbeat` event every 15 seconds so common SSE clients stay connected
- market-data fields are flattened at the root of the JSON payload instead of being nested under `book`, `trade`, or similar keys

Supported stream specs:

- `bybit:<category>:<symbol>:orderbook:<depth>`
- `bybit:<category>:<symbol>:trade`
- `bybit:<category>:<symbol>:ticker`
- `bybit:<category>:<symbol>:kline:<interval>`
- `bybit:<category>:<symbol>:allLiquidation`

Category matters:

- Bybit subscriptions are keyed by `category + symbol`, not symbol alone.
- The same symbol string can exist in different product families. `bybit:spot:BTCUSDT:trade` is the spot market, while `bybit:linear:BTCUSDT:ticker` is the linear perpetual market.
- Use the category that matches the instrument you want: `spot`, `linear`, `inverse`, or `option`.

## Testing

Fast local test suite:

```bash
cargo test --workspace
```

Coverage baseline:

```bash
cargo llvm-cov --workspace --summary-only
```

Current workspace baseline from March 22, 2026, excluding ignored live tests:

- `55` local tests passing
- `3` ignored live tests available
- `85.79%` line coverage
- `84.72%` region coverage

Live Bybit integration tests:

```bash
cargo test -p ccxt-flux-adapters --test bybit_live -- --ignored --nocapture
```

Short live soak run:

```bash
CCXT_FLUX_BYBIT_SOAK_SECS=5 cargo test -p ccxt-flux-adapters --test bybit_live \
  bybit_live_soak_maintains_live_book_for_window -- --ignored --nocapture
```

Prometheus-enabled example:

```bash
RUST_LOG=info cargo run -p ccxt-flux-adapters --example bybit_public_orderbook -- \
  --symbol BTCUSDT \
  --category spot \
  --prometheus-listen 127.0.0.1:9000
```

Combined Prometheus plus payload-capture example:

```bash
RUST_LOG=info cargo run -p ccxt-flux-adapters --example bybit_public_orderbook -- \
  --symbol BTCUSDT \
  --category spot \
  --prometheus-listen 127.0.0.1:9000 \
  --capture-file ./captures/bybit-orderbook.jsonl
```

## Proposed Architecture

High-level components:

1. Exchange transport layer
2. Exchange-specific parsers and mappers
3. Normalization layer
4. State engine for hydration and reconciliation
5. Public API emitting normalized market data
6. Testing and replay harness

Architecture notes:

- [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)
- [docs/OPERATIONS.md](docs/OPERATIONS.md)
- [docs/PRODUCT_SURFACE.md](docs/PRODUCT_SURFACE.md)
- [docs/TESTING.md](docs/TESTING.md)
- [docs/exchanges/BYBIT.md](docs/exchanges/BYBIT.md)
- [clients/python](clients/python)
- [clients/typescript](clients/typescript)

Project policies:

- [CONTRIBUTING.md](CONTRIBUTING.md)
- [SECURITY.md](SECURITY.md)
- [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md)
- [CHANGELOG.md](CHANGELOG.md)
- [docs/RELEASING.md](docs/RELEASING.md)

## Roadmap

### Phase 1

- define core domain models
- define standardized exchange contracts for transport, capabilities, snapshots, and hydration
- implement one exchange transport, starting with Bybit
- normalize trades, tickers, and raw order book deltas

### Phase 2

- implement snapshot plus diff hydration
- add sequence handling and stale state detection
- build replay-driven correctness tests

### Phase 3

- add recovery logic and observability
- benchmark latency and allocation behavior
- expand to additional exchanges selectively

### Phase 4

- evaluate Python and Node integration
- document migration path for CCXT and CCXT Pro users

## Status

Early project bootstrap with a real Bybit runtime path. Interfaces and architecture are still expected to change while the engine is hardened.

## Contributing

This repository is in early design and implementation mode. Public contribution guidelines can be added once the initial architecture is stable.
