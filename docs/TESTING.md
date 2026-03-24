# Testing

This project treats correctness as the primary feature.

## Core Commands

Format:

```bash
cargo fmt --all
```

Workspace tests:

```bash
cargo test --workspace
```

Coverage summary:

```bash
cargo llvm-cov --workspace --summary-only
```

## Sidecar Checks

Sidecar crate only:

```bash
cargo test -p ccxt-flux-sidecar
```

The sidecar test suite now covers:

- route-level HTTP behavior
- Bybit order book and stateless stream-runner orchestration with fake websocket and snapshot clients
- CLI-derived runtime setup and task spawning

## Bybit Live Checks

Ignored live tests:

```bash
cargo test -p ccxt-flux-adapters --test bybit_live -- --ignored --nocapture
```

Short soak:

```bash
CCXT_FLUX_BYBIT_SOAK_SECS=5 cargo test -p ccxt-flux-adapters --test bybit_live \
  bybit_live_soak_maintains_live_book_for_window -- --ignored --nocapture
```

## Replay And Conformance

The repo relies heavily on:

- adapter conformance tests
- captured JSONL replay fixtures
- hydration invariants
- reconnect and resync regression coverage

For exchange work, replay coverage matters more than adding more happy-path parser tests.

## Client Checks

Python client:

```bash
python3 -m compileall clients/python/src examples/python
```

TypeScript client:

```bash
npx -y -p typescript@5.8.2 tsc -p clients/typescript/tsconfig.json --noEmit
```
