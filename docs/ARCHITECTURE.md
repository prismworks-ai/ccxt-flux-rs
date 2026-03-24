# Architecture

## Goal

`ccxt-flux-rs` is being structured as a multi-exchange market data engine, not as a collection of exchange-specific parsers.

The core rule is simple:

- exchange-specific transport and sequencing stay at the edges
- normalized output models stay stable at the public boundary
- hydration behavior is explicit and standardized

## Design Principles

- async-first orchestration
- typed contracts over free-form strings
- exchange-specific logic isolated behind shared interfaces
- public compatibility at the boundary
- deterministic state transitions
- replay-first correctness
- scale by standardizing responsibilities, not by forcing one giant adapter trait

## Core Layers

### Market Identity

Defined in `ccxt-flux-core::market`.

This layer captures the minimum identity needed for subscriptions:

- exchange symbol
- optional market type

It is intentionally small. The project does not yet need a full market metadata cache to standardize subscriptions.

### Capabilities

Defined in `ccxt-flux-core::capability`.

Each adapter declares:

- whether public WebSocket is supported
- whether REST snapshots exist
- sequencing mode
- hydration mode
- gap recovery behavior
- supported channel families

This gives the engine a stable way to reason about differences across exchanges.

### Transport

Defined in `ccxt-flux-core::transport`.

Transport is separated from parsing. This layer describes:

- WebSocket endpoint
- heartbeat policy
- subscription request envelope

That makes it possible to standardize connection management later without mixing transport details into message normalization.

### Async Runtime

Defined in `ccxt-flux-core::runtime`.

This is now the intended entry point for operational behavior:

- connect WebSocket sessions asynchronously
- send subscription requests asynchronously
- fetch snapshots asynchronously
- feed raw messages into synchronous parsers
- feed parsed order books into synchronous hydration logic

This split is deliberate. I/O should be async. Parsing and projection should stay deterministic and easy to test without an executor.

Current concrete implementations:

- a Tokio WebSocket connection using `tokio-tungstenite`
- an HTTP snapshot client using `reqwest`
- runtime recovery primitives for health tracking, reconnect backoff, and order book re-bootstrap
- tracing and metrics instrumentation for operational visibility
- automatic Rustls provider bootstrap inside the shipped runtime clients

### Observability

Defined in `ccxt-flux-core::observability`.

Current runtime instrumentation covers:

- websocket connect attempts, successes, and failures
- websocket message counts and payload sizes
- snapshot fetch latency and failures
- hydration decision counts
- recovery backoff timing
- engine phase and failure gauges

The core records metrics but does not force an exporter. Embedding applications can install the metrics recorder and tracing subscriber that match their environment.

Operational notes for the current Bybit runtime live in [OPERATIONS.md](./OPERATIONS.md).

### Adapter Contracts

Defined in `ccxt-flux-core::adapter`.

Instead of one broad trait, the core is split into:

- `AdapterDescriptor`
- `PublicMarketDataAdapter`
- `SnapshotSource`
- `HydrationPolicyProvider`

This matters for scale. Different exchanges and future adapter types will not all support the same features. The contracts should reflect that directly.

### Normalized Public Models

Defined in `ccxt-flux-core::model`.

The public event boundary is still:

- `Ticker`
- `Trade`
- `OrderBook`
- `MarketEvent`

Internal engine representations can evolve later without forcing public API churn.

### Runtime State

Current sync state lives in `ccxt-flux-core::state`.

The architecture now separates:

- static hydration policy, which is declared by an adapter
- runtime synchronization state, which is owned by the engine

That separation is necessary for multi-exchange correctness.

### Hydration Runtime

The first hydration implementation now lives in `ccxt-flux-core::hydration`.

Current responsibilities:

- buffer deltas before a snapshot arrives
- apply snapshots into a deterministic local projector
- replay buffered deltas after the snapshot
- track last applied sequence
- signal `ResyncRequired` when strict gap rules are violated

This is intentionally still generic and conservative. It is a foundation for stronger exchange-specific reconciliation logic, not the final production engine.

## Why This Scales Better

This setup is intended to support many adapters without collapsing into special cases.

The main improvements are:

- typed subscriptions instead of stringly-typed channel names
- explicit transport configuration
- first-class snapshot support
- hydration declared per subscription type
- exchange capabilities available for future conformance testing

Adding exchange number 20 should mean implementing the same contracts, not redesigning the core.

## What Is Still Missing

This is a foundation pass, not the final architecture.

Still needed:

- market metadata discovery and symbol mapping
- richer replay fixture generation from captured JSONL traces
- stronger exchange-specific reconciliation rules and invariants
- operational dashboards and alerting
- conformance tooling that turns captured raw exchange payloads into replay fixtures

## Sidecar Boundary

The repo now also has a product-facing sidecar layer in `ccxt-flux-sidecar`.

That layer is intentionally separate from the engine core:

- the core owns exchange logic, hydration, replayability, and recovery
- the sidecar owns versioned transport to non-Rust applications

The current sidecar foundation includes:

- a versioned `v1alpha1` schema
- a stream registry instead of one hardcoded stream per process
- per-stream SSE and current-book endpoints
- compatibility aliases for the original single-stream Bybit routes
- thin published clients for Python and TypeScript

That split is important for scaling to many exchanges. New adapters should extend the engine contracts first, then be surfaced through the sidecar registry, not by hardcoding new endpoints directly into the binary.

## Current Reliability Position

For the first exchange, Bybit, the project now has:

- a real async runtime path
- reconnect with capped exponential backoff
- explicit re-bootstrap on resync requests
- structured tracing and metrics instrumentation
- ignored live integration tests for bootstrap, reconnect, and resync flows

What it does not yet have is the full exchange-specific correctness envelope that would justify calling it broadly production-grade for CCXT users. The remaining correctness work is narrower now: deeper Bybit exchange semantics beyond the current order-book and control-frame rules, plus longer failure-injection coverage. That work should still come before adding more adapters.

The first shared adapter conformance layer now lives in `ccxt-flux-testing`, with Bybit consuming it from an integration test. That gives new adapters a baseline contract for capabilities, transport config, subscription mapping, snapshot behavior, and parser outcomes before any exchange-specific live testing is added.

Captured raw payloads are now also consumable as replay fixtures. The current Bybit replay tests feed captured JSONL through adapter parsing and the hydrator, which is the start of a more realistic regression harness than unit-test payload snippets alone.

For Bybit specifically, the current hardening layer is based on official V5 public order book and control-frame invariants that are present in the stream today: topic/data symbol consistency, snapshot-side ordering, duplicate-price rejection, `u == 1` restart snapshots, level-1 snapshot-only behavior, and explicit control-frame classification for rate-limit, restart, and session-saturation failures. The current public documentation does not expose a checksum field, so checksum validation is not modeled yet.

## Rule For New Adapters

Before a new exchange is accepted, it should fit the same flow:

1. declare capabilities
2. describe transport config
3. map typed subscriptions to exchange topics
4. parse raw messages into normalized events
5. declare hydration behavior
6. expose snapshot lookup rules if applicable

If an exchange cannot fit that model cleanly, the core contract should be improved before more adapters are added.
