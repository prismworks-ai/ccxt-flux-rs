# Contributing

Thanks for contributing to `ccxt-flux-rs`.

This project is still early and the quality bar is intentionally high because the main goal is correct market state, not adapter count.

Project stewardship currently sits with `PrismWorks AI Inc.` through the `prismworks-ai` GitHub organization.

## Before You Start

Read these first:

- [README.md](/Users/rishirandhawa/projects/ccxt-flux-rs/README.md)
- [docs/ARCHITECTURE.md](/Users/rishirandhawa/projects/ccxt-flux-rs/docs/ARCHITECTURE.md)
- [docs/OPERATIONS.md](/Users/rishirandhawa/projects/ccxt-flux-rs/docs/OPERATIONS.md)
- [docs/exchanges/BYBIT.md](/Users/rishirandhawa/projects/ccxt-flux-rs/docs/exchanges/BYBIT.md)

## Contribution Priorities

High-value contributions right now:

- replay fixtures and deterministic failure coverage
- hydration and reconciliation correctness
- sidecar API and client hardening
- observability and operational tooling
- exchange-specific docs for implemented adapters

Lower-priority contributions right now:

- broad adapter count without replay coverage
- performance optimization without measured bottlenecks
- bindings work before the sidecar/API contracts are stable

## Development Workflow

1. Create a focused branch.
2. Make a narrow change with tests.
3. Update docs if behavior, API, or operational posture changed.
4. Run the required checks locally.

Required local checks:

```bash
cargo fmt --all
cargo test --workspace
cargo llvm-cov --workspace --summary-only
```

If you touch the thin clients, also run:

```bash
python3 -m compileall clients/python/src
npx -y -p typescript@5.8.2 tsc -p clients/typescript/tsconfig.json --noEmit
```

## Testing Expectations

- Every bug fix needs a regression test.
- Every adapter change should preserve or expand replay coverage.
- Every sidecar route or orchestration change should include unit or integration coverage.
- Avoid adding an exchange adapter unless its sequencing and recovery model are documented and testable.

## Pull Request Guidance

Keep pull requests small enough to review for correctness.

A good PR description should include:

- the problem being solved
- the exchange or component affected
- the failure mode or invariant being addressed
- the exact checks run locally
- any docs or operational changes

## Design Principles

- correctness before breadth
- exchange-specific handling when required
- stable public compatibility at the boundary
- replayable, deterministic state transitions
- honest scope claims in docs and examples
