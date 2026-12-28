# Scylla Rust driver contracts

All Scylla `.antt` proof models, verification harnesses, specification tables,
and proof engines live in [`dkropachev/cpp-contracts`](https://github.com/dkropachev/cpp-contracts)
under `rust/crates/contracts-scylla/` and execute natively in Rust via
`contracts scylla` with zero Python dependencies.

## Retained in this repository

Only the minimal checkout-side inputs required for standalone Cargo builds and
pinned verifier binding remain in `contracts/`:

- [`../contracts.toml`](../contracts.toml) — project manifest, profiles, and toolchain pin.
- [`boundaries.toml`](boundaries.toml) & [`limits/`](limits/) — canonical boundary registry and explicit driver limit notes referenced by source comments and the coverage gate.
- [`verifier.rev`](verifier.rev) — pinned `dkropachev/cpp-contracts` commit SHA.
- [`baseline.lock`](baseline.lock) & [`experiment.patch`](experiment.patch) — reproducible Cargo lockfile reconstruction for CI.
- [`vendor/cpp-contracts-macros/`](vendor/cpp-contracts-macros/) — stable proc-macro crate enabling standalone `cargo check` / `cargo test` builds without a sibling verifier checkout.

## Running native Rust contract checks

Build the pinned verifier CLI (`contracts-cli`) from `contracts/verifier.rev`
and invoke `contracts scylla` directly from the driver root:

```sh
contracts scylla run source --verifier "$VERIFIER" --run-id local-1
contracts scylla gate source --verifier "$VERIFIER" --run-id local-1
```

For full verification (`full`, `matrix`, `loaded`, `benchmark`, `runtime`), see
[`.github/workflows/contracts.yml`](../.github/workflows/contracts.yml).
