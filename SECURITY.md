# Security Policy

## Scope

`ccxt-flux-rs` is currently an early-stage public market-data engine and sidecar.

Current implemented scope is centered on:

- Bybit V5 public market data
- order book hydration and replay correctness
- local sidecar delivery over HTTP and SSE

This repo does not yet implement authenticated exchange execution paths.

## Reporting A Vulnerability

Do not open a public issue for a suspected vulnerability.

Instead, report it privately to the maintainer through the security contact configured for the repository host. If no dedicated security contact exists yet, use a private maintainer contact rather than a public issue.

For repository ownership purposes, the project is maintained under `PrismWorks AI Inc.` through the `prismworks-ai` organization.

Please include:

- affected crate or file
- impact summary
- reproduction steps
- any proof-of-concept details needed to validate the issue
- whether the issue involves secret handling, network exposure, or unsafe dependency behavior

## What Counts As Security-Relevant

Examples:

- secret leakage through logs, captures, examples, or docs
- unsafe handling of future authenticated exchange credentials
- unsafe sidecar exposure defaults
- dependency or transport-layer issues that compromise integrity
- malformed input handling that could crash or wedge the sidecar in a remotely triggerable way

## Current Operational Advice

- do not expose the sidecar directly to the public internet
- keep `.env` and capture files local and ignored
- treat JSONL payload captures as potentially sensitive operational data
- review any future private-stream or auth work with extra care before deployment
