# Scylla Rust driver contracts

All Scylla `.antt` proof models, verification harnesses, specification tables,
and proof engines live in [`dkropachev/cpp-contracts`](https://github.com/dkropachev/cpp-contracts)
under `rust/crates/contracts-scylla/` and execute natively in Rust via
`contracts scylla` with zero Python dependencies.

## Retained in this repository

Only the minimal checkout-side inputs required for standalone Cargo builds and
pinned verifier binding remain in `contracts/`:

- [`../contracts.toml`](../contracts.toml) — project manifest, profiles (`rust-dev`, `rust-release`), incremental budgets, and pinned dual-kernel AnTT toolchain image.
- [`boundaries.toml`](boundaries.toml) & [`limits/`](limits/) — canonical 12-entry boundary registry spanning all 6 boundary categories (`system`, `third_party`, `concurrency`, `ffi`, `hardware`, `runtime`) and explicit driver limit notes referenced by source comments and the coverage gate.
- [`verifier.rev`](verifier.rev) — pinned `dkropachev/cpp-contracts` commit SHA.
- [`baseline.lock`](baseline.lock) & [`experiment.patch`](experiment.patch) — reproducible Cargo lockfile reconstruction for CI.
- [`vendor/cpp-contracts-macros/`](vendor/cpp-contracts-macros/) — stable proc-macro crate enabling standalone `cargo check` / `cargo test` builds without a sibling verifier checkout.

## Running full functional verification

Build the pinned verifier CLI (`contracts-cli`) and `cpp-contracts-rustc-driver`
from `contracts/verifier.rev` and run both verification entrypoints offline
inside the pinned dual-kernel AnTT container (`--network none`, zero axioms,
zero holes):

```sh
contracts --root /driver scylla verify \
  --verifier /workspace \
  --work-dir /driver/build/verify \
  --driver-bin /workspace/rust/driver/target/debug/cpp-contracts-rustc-driver \
  --workers 4

contracts --root /driver scylla matrix \
  --work-dir /driver/build/matrix
```

### What is verified

1. **Canonical boundaries (`#342`)**: 12 canonical boundary entries validated with 0 violations (`contracts boundaries validate`).
2. **All 39/39 Scylla `.antt` models (`#343`)**: constructive instantiation and dual-kernel AnTT discharge (`antt check --no-cache` + `antt-core --kernel both`, `allow_axioms = false`, `allow_holes = false`).
3. **Live 2-profile workspace coverage (`#344`)**: `rustc_driver` extraction across `rust-dev` and `rust-release` (`0` unclassified definitions, `0` unclassified boundaries), 73/73 scalar controls (31 production + 3 composition + 39 negative mutation witnesses), and 14/14 Rust `VerificationDomain` dual-kernel proofs.
4. **Cargo feature-space partitioning (`#345`, `#185`)**: 32 live Cargo `--unit-graph` resolutions across all 16 canonical feature representatives × 2 profiles with checked `EquivalenceJustification`.
5. **Real compiled Rust M2 executable matrix (`#346`)**: 7 verbatim driver pilots × 2 optimization profiles (`dev` `-O0`, `release` `-O3`) = 14 compiled LLVM IR / ELF64 `.o` (complete x86-64 disassembly) / PIE executable cells, clean-vs-incremental equivalence, and `ExecutableMatrix.antt` dual-kernel discharge.
6. **Two-phase incremental replay & strict `#189` gate (`#347`)**: cold/warm `contracts-incremental` replay bundles (`0` mismatches) and complete-coverage CI gate (`exit_code = 0`, `whole_project_complete = true`, `overall_verdict = "conditional"`, `unconditional_proved = false`, `progress.discharged_by_safety = false`).
7. **Runtime & Miri controls (`#348`)**: stable unit tests across `scylla-cql-core`, `scylla-cql`, and `scylla` plus Miri concurrency checks on `stream_slots` and `stale_responses`.

### Honest impossibility boundaries

Verification never promotes conditional results to unconditional `proved` and
never discharges liveness/progress from safety. Permanent mathematical and
toolchain boundaries are explicitly documented in `dkropachev/cpp-contracts`:

- `#211`–`#219`: shared soundness, progress-premise, and boundary-non-promotion ceilings.
- `#339`: impossibility of exhaustive per-build verification across all `2^33` (`8,589,934,592`) Cargo feature combinations.
- `#340`: impossibility of unconditional verification over unbounded third-party crates, FFI, stdlib, and open user generic/trait/proc-macro instantiations.
- `#341`: impossibility of whole-program x86-64 machine-code preservation for dynamically linked async `Session` executables without a verified Rust compiler.

See [`.github/workflows/contracts.yml`](../.github/workflows/contracts.yml) for the exact CI job definitions.
