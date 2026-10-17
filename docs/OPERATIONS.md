# Operations

## Scope

This document describes the current operational posture of `ccxt-flux-rs` for the first exchange integration: Bybit V5 public market data.

It is not a general production runbook for every future adapter yet.

## Current Bybit Status

What exists today:

- async WebSocket connect and subscribe flow
- REST snapshot bootstrap for order books
- reconnect with capped exponential backoff
- re-bootstrap on explicit hydration resync requests
- structured tracing in the example client
- runtime metrics instrumentation in the core
- recorder-backed observability assertions in unit tests
- replay-based hydration tests
- adapter conformance helpers in `ccxt-flux-testing`
- a Bybit integration test that validates the shared public adapter contract
- captured JSONL replay helpers in `ccxt-flux-testing`
- Bybit replay fixture tests for successful and captured-failure scenarios
- deeper Bybit parser invariants for topic/data symbol consistency, snapshot ordering, duplicate price rejection, and level-1 keepalive handling
- explicit control-frame classification for rate-limit, service-restart, and session-saturation failures
- malformed hybrid control/data frame rejection before market-data parsing
- ignored live integration tests for bootstrap, reconnect, resync, and bounded soak paths
- optional Prometheus exporter wiring in the Bybit example
- optional raw payload capture in the Bybit example
- scheduled daily soak automation in GitHub Actions
- automatic Rustls provider bootstrap in the built-in runtime clients

What does not exist yet:

- dashboards or alerts
- full exchange-specific reconciliation coverage beyond the current Bybit restart, level-1 snapshot-only, topic/symbol consistency, snapshot ordering, duplicate-price rejection, metadata, stale/gap, and control-frame rules

## Running The Bybit Example

Human-readable logs:

```bash
RUST_LOG=info cargo run -p ccxt-flux-adapters --example bybit_public_orderbook -- \
  --symbol BTCUSDT \
  --category spot \
  --depth 50 \
  --reconnect-delay-ms 500 \
  --reconnect-max-delay-ms 2000
```

JSON logs:

```bash
RUST_LOG=info cargo run -p ccxt-flux-adapters --example bybit_public_orderbook -- \
  --symbol BTCUSDT \
  --category spot \
  --depth 50 \
  --json-logs
```

Prometheus scrape listener:

```bash
RUST_LOG=info cargo run -p ccxt-flux-adapters --example bybit_public_orderbook -- \
  --symbol BTCUSDT \
  --category spot \
  --prometheus-listen 127.0.0.1:9000
```

Raw payload capture:

```bash
RUST_LOG=info cargo run -p ccxt-flux-adapters --example bybit_public_orderbook -- \
  --symbol BTCUSDT \
  --category spot \
  --capture-file ./captures/bybit-orderbook.jsonl
```

Combined metrics plus capture:

```bash
RUST_LOG=info cargo run -p ccxt-flux-adapters --example bybit_public_orderbook -- \
  --symbol BTCUSDT \
  --category spot \
  --prometheus-listen 127.0.0.1:9000 \
  --capture-file ./captures/bybit-orderbook.jsonl
```

Important flags:

- `--symbol`
- `--category spot|linear|inverse|option`
- `--depth`
- `--testnet`
- `--reconnect-delay-ms`
- `--reconnect-max-delay-ms`
- `--json-logs`
- `--prometheus-listen`
- `--capture-file`

## Logging

The example installs a `tracing-subscriber` formatter and honors `RUST_LOG`.
The built-in runtime clients also install a Rustls crypto provider automatically, so binaries using the shipped runtime do not need a separate TLS bootstrap step.

Useful settings:

- `RUST_LOG=info`
- `RUST_LOG=debug,ccxt_flux_core=debug`
- `RUST_LOG=trace` only when actively debugging; it will be noisy once more instrumentation is added

Current trace coverage includes:

- websocket connect and subscribe
- snapshot fetch success and failure
- order book establishment and recovery
- hydration updates
- reconnect and resync retries

## Metrics

The core runtime emits metrics through the `metrics` crate.

Current metric families:

- `ccxt_flux_ws_connect_attempts_total`
- `ccxt_flux_ws_connect_successes_total`
- `ccxt_flux_ws_connect_failures_total`
- `ccxt_flux_ws_messages_total`
- `ccxt_flux_ws_message_bytes`
- `ccxt_flux_snapshot_fetch_duration_seconds`
- `ccxt_flux_snapshot_fetch_failures_total`
- `ccxt_flux_recovery_backoff_seconds`
- `ccxt_flux_hydration_outcomes_total`
- `ccxt_flux_engine_phase`
- `ccxt_flux_engine_consecutive_failures`
- `ccxt_flux_engine_resyncs_total`
- `ccxt_flux_engine_recoveries_total`

The Bybit example can now install a Prometheus exporter directly with `--prometheus-listen`. Embedding applications can still install any recorder they prefer.

Metrics are now assertion-backed in the unit test suite, so emitted counters, gauges, and histograms are verified even though no exporter is bundled by default.

## Coverage

Generate a local coverage summary with:

```bash
cargo llvm-cov --workspace --summary-only
```

Current baseline from March 22, 2026, excluding ignored live tests:

- `55` local tests passing
- `85.79%` line coverage
- `84.72%` region coverage

## Live Tests

The live Bybit integration tests are ignored by default because they require external network access and a real exchange endpoint.

Run them with:

```bash
cargo test -p ccxt-flux-adapters --test bybit_live -- --ignored --nocapture
```

Optional symbol override:

```bash
CCXT_FLUX_BYBIT_SYMBOL=ETHUSDT cargo test -p ccxt-flux-adapters --test bybit_live -- --ignored --nocapture
```

Short soak override:

```bash
CCXT_FLUX_BYBIT_SOAK_SECS=5 cargo test -p ccxt-flux-adapters --test bybit_live \
  bybit_live_soak_maintains_live_book_for_window -- --ignored --nocapture
```

Current live coverage:

- bootstrap and receive at least one live update
- reconnect after an explicit close
- force a local resync condition and verify re-bootstrap succeeds
- keep a live book healthy over a bounded soak window
- a deterministic local reconnect can now be forced from the example CLI with `--force-reconnect-after-updates <N>` to produce reproducible recovery captures
- a deterministic local resync can now be forced from the example CLI with `--force-resync-after-updates <N>` to produce reproducible resync captures

Current non-live conformance coverage:

- capability declaration, transport config, and subscription request contract
- snapshot support, snapshot path, and hydration mode contract
- normalized trade, ticker, order book snapshot, and restart-snapshot parsing
- invalid control and invalid order book payload rejection
- replay of captured REST plus WebSocket order book payloads through the hydrator
- replay of captured exchange error payloads as deterministic test failures
- level-1 repeated snapshot keepalive behavior through replay fixtures
- replay of trimmed real capture windows that cover both bid-only churn and mixed bid-plus-ask mutation sequences
- replay of startup buffer-exhaustion resync and malformed live delta anomalies derived from captured Bybit payloads
- replay of reconnect/reset flows where a fresh websocket snapshot replaces prior state before post-reconnect deltas apply
- replay of an exact live forced-reconnect capture, including the second REST snapshot, second subscribe ack, websocket snapshot, and post-reconnect deltas
- replay of an exact live forced-resync capture, including the second REST snapshot, second subscribe ack, websocket snapshot, and post-resync deltas
- explicit control-frame classification for rate-limit, service-restart, and session-saturation failures
- malformed hybrid control/data frame rejection before market-data parsing

Scheduled automation:

- [.github/workflows/bybit-soak.yml](/Users/rishirandhawa/projects/ccxt-flux-rs/.github/workflows/bybit-soak.yml) runs the bounded soak test on a daily schedule and supports manual dispatch with a custom soak duration
- the same workflow is the current default long-run automation hook for Bybit and should be extended with longer windows before broader production claims are made
- Set the repository variable `BYBIT_SOAK_RUNNER` to a runner label with permitted Bybit network access for reliable scheduled runs. The default `ubuntu-latest` pool can allocate US IPs, which [Bybit blocks](https://bybit-exchange.github.io/docs/v5/guide). A longer timeout does not resolve an IP restriction. Leave failures visible until an appropriate runner is configured.
- Live tests emit the engine's connection and snapshot retry logs. Bootstrap timeout messages include engine health and the last recorded error to distinguish network restrictions from hydration failures.
- Release builds use `macos-15-intel` for Intel macOS and `macos-15` for Apple Silicon. Windows supports Redis and HTTP/SSE outputs; Unix socket output returns an explicit unsupported-platform error. CI runs workspace tests on Linux and Windows.

## Recommended Production Usage Today

Reasonable current usage:

- internal evaluation
- strategy prototyping
- exchange behavior research
- controlled production pilots with active monitoring

Not yet recommended:

- broad public “drop-in CCXT companion” positioning
- unattended production deployment without external monitoring
- assuming the current Bybit sequencing logic covers every edge case

## Highest-Priority Gaps

- deeper Bybit-specific reconciliation invariants around exchange semantics beyond the current restart snapshots, required `u` and `seq`, level-1 snapshot enforcement, and control-frame hardening
- dashboards and alert definitions
- richer scheduled long-running soak and failure-injection coverage

Current note:

- the current official Bybit V5 public order book documentation does not expose a checksum field, so the present hardening is based on documented snapshot/delta semantics rather than checksum validation
