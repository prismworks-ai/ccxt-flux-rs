# Changelog

All notable changes to this project should be documented in this file.

The format is loosely based on Keep a Changelog.

## Unreleased

## 0.1.0-alpha.3 - 2026-03-24

### Added

- managed embedded order book streams with automatic bootstrap, reconnect, and resync handling
- batteries-included Bybit engine constructors and a concrete `BybitEngine` alias
- `ccxt_flux_core::prelude` plus numeric order book helpers for analytics-heavy consumers
- sidecar YAML configuration plus Redis Stream and Unix socket output sinks
- package-oriented Python, TypeScript, and sidecar example assets under `examples/`
- GitHub release automation for prebuilt `ccxt-flux-sidecar` archives across Linux, macOS, and Windows

### Changed

- upgraded `tokio-tungstenite` to `0.29.0`
- upgraded the TypeScript client `eventsource` dependency to `4.1.0`
- refreshed README and exchange/product docs to use published crates.io, npm, and PyPI install flows
- aligned publishable package versions for the coordinated `0.1.0-alpha.3` prerelease

## 0.1.0-alpha.2 - 2026-03-22

### Changed

- align publishable package versions with prerelease semantics
- prepare the Rust crate graph for coordinated crates.io publication
- prepare the Python and TypeScript sidecar clients for alpha registry distribution

## 0.1.0-alpha.1 - 2026-03-22

### Added

- async-first Rust market-data engine foundation
- Bybit V5 public market-data adapter
- order book hydration, replay, reconnect, and resync-aware recovery
- sidecar service with versioned `v1alpha1` API and stream registry
- thin Python and TypeScript sidecar clients
- replay fixtures, adapter conformance coverage, and sidecar runner tests

### Documentation

- exchange support matrix in the main README
- Bybit-specific integration guide
- contribution, testing, security, and operations docs
