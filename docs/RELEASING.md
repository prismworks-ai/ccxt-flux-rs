# Releasing

This project is still in the prerelease stage.

## Current Release Policy

The supported release order is:

1. GitHub prereleases for the repo as a whole
2. npm and PyPI prerelease publication for the sidecar clients
3. crates.io prerelease publication for the Rust crate set
4. stable registry publication only after the public surfaces are intentionally frozen

That means registry publication is allowed during alpha, but alpha package versions must remain explicit prereleases.

## Versioning

Repository tags use semantic versioning with prerelease labels when appropriate:

- `v0.1.0-alpha.1`
- `v0.1.0-alpha.2`
- `v0.1.0-beta.1`
- `v0.1.0`

Current guidance:

- use `alpha` while the sidecar contract and client APIs are still settling
- use `beta` once the sidecar contract is stable enough for external trial use
- use `1.0.0` only when the public API/support policy is intentionally frozen

## Release Checklist

1. Update [CHANGELOG.md](/Users/rishirandhawa/projects/ccxt-flux-rs/CHANGELOG.md).
2. Run:

```bash
cargo fmt --all
cargo test --workspace
cargo llvm-cov --workspace --summary-only
python3 -m compileall clients/python/src
npx -y -p typescript@5.8.2 tsc -p clients/typescript/tsconfig.json --noEmit
```

3. Confirm docs still reflect actual supported scope.
4. Tag the release.
5. Create a GitHub prerelease or release with short notes:
   - what this solves
   - what is supported
   - what is not supported yet
6. Confirm `.github/workflows/release-sidecar.yml` attached the platform archives and `SHA256SUMS.txt` to the GitHub release.

## Registry Publishing Checklist

Before npm or PyPI publication:

- confirm sidecar schema compatibility expectations
- confirm client package names and install examples
- confirm package manifests, README, and build outputs are correct
- cut a matching GitHub release first

Before crates.io publication:

- define the supported Rust API surface
- decide which crates are public and versioned
- document feature flags and compatibility expectations

## Binary Packaging

Tagged GitHub releases now build precompiled `ccxt-flux-sidecar` archives for:

- Linux `x86_64-unknown-linux-gnu`
- macOS `x86_64-apple-darwin`
- macOS `aarch64-apple-darwin`
- Windows `x86_64-pc-windows-msvc`

The workflow is `.github/workflows/release-sidecar.yml`.

Manual dry runs are also supported through `workflow_dispatch`; that path produces workflow artifacts without publishing a GitHub release.
