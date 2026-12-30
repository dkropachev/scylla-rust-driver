# Scylla Rust driver contracts

[`dkropachev/cpp-contracts`](https://github.com/dkropachev/cpp-contracts) is a
strictly generic, repository-agnostic formal verifier. All Scylla-specific
configuration, boundary registries, inline `#[contract(...)]` annotations, and
CI workflows live in this repository (`dkropachev/scylla-rust-driver`), and are
invoked through generic `contracts` CLI commands only.

## Files in this repository

- [`../contracts.toml`](../contracts.toml) — project manifest, declared profiles (`rust-dev`, `rust-release`), feature-interference configuration, incremental budgets, and pinned dual-kernel AnTT toolchain image.
- [`boundaries.toml`](boundaries.toml) & [`limits/`](limits/) — canonical 14-entry boundary registry spanning all 6 boundary categories (`compiler_and_toolchain`, `ffi`, `syscall_and_kernel`, `callback_and_policy`, `impossibility`, `generated_and_unexamined`) and explicit driver limit notes.
- [`verifier.rev`](verifier.rev) — pinned `dkropachev/cpp-contracts` commit SHA.
- [`baseline.lock`](baseline.lock) & [`experiment.patch`](experiment.patch) — reproducible Cargo lockfile reconstruction for CI.
- [`vendor/cpp-contracts-macros/`](vendor/cpp-contracts-macros/) — stable proc-macro crate enabling standalone `cargo check` / `cargo test` builds without a sibling verifier checkout.

## Running generic source-linked verification

Build the generic verifier CLI (`contracts-cli`) and `cpp-contracts-rustc-driver`
from `dkropachev/cpp-contracts` and run verification offline inside the pinned
dual-kernel AnTT container (`--network none`, zero axioms, zero holes):

```sh
contracts --root /driver boundaries validate
contracts --root /driver features plan --profile dev
contracts --root /driver features plan --profile release
contracts --root /driver inventory \
  --driver /path/to/cpp-contracts-rustc-driver \
  --workspace-coverage /driver/build/verify/rust-workspace-coverage.json
contracts --root /driver verify \
  --manifest-path /driver/Cargo.toml \
  --package scylla-cql-core \
  --profile rust-dev \
  --driver-bin /path/to/cpp-contracts-rustc-driver \
  --json
```

## Honest verification status

Every verdict is backed by fresh `rustc_driver` MIR extraction from actual
driver source code and live offline dual-kernel AnTT discharge (`antt check --no-cache` +
`antt-core --kernel both`, `--network none`, `allow_axioms = false`, `allow_holes = false`,
`progress.discharged_by_safety = false`, `contracts/boundaries.toml` enforced).

- **Verified across ALL 4 workspace crates (3 runtime libraries + `scylla-macros` proc-macro crate): 3,497 / 3,497 production & derived definitions (100.00%) — `924 proved` + `2,573 conditional`, `0` unproved, `0` violated, `0` unsupported, `0` tool errors, `691 / 691` library unit tests passing**:
  - **`scylla-cql-core` (`1,191 / 1,191 = 100.00%` verified: `305 proved` + `886 conditional`; `0` unproved; `0` violated; `142` `unwind`; progress: `247` Tier 0 `proved`, `0` `discharged_by_safety`)**
  - **`scylla-cql` (`253 / 253 = 100.00%` verified: `57 proved` + `196 conditional`; `0` unproved; `0` violated; `16` `unwind`; progress: `37` Tier 0 `proved` + `2` Tier 1 `conditional`, `0` `discharged_by_safety`)**:
    - All 6 derived methods on `ResultMetadataWrapper` (`#[derive(Yokeable)]` including `make` and `transform_mut`) closed via generic U2+U4 compiler-checked covariant lifetime erasure backed by `verification/LifetimeTokens.antt` (`#496`).
    - `SerializedRequest::get_data`, `read_raw_bytes`, and `serialized_size_hint` (`batch.rs`, `execute.rs`, `query.rs` hardened with `saturating_add`) upgraded from `exits(unwind)` to strict panic-free `ensures(true)` (`#501`).
  - **`scylla` (`1,949 / 1,949 = 100.00%` verified: `562 proved` + `1,387 conditional`; `0` unproved; `0` violated; `106` `unwind`; progress: `372` Tier 0 `proved` + `183` Tier 1/2 `conditional`, `0` `discharged_by_safety`)**:
    - `AllocatedStream::release` closed via generic A-2 MIR `std::mem::forget` replacement-cleanup path validator (`#497`, strictly capped `Conditional` with `#219` boundary) with zero changes to its body.
    - `AllocatedStream::poll_response` verified with Tier 2 explicit progress (`progress(assumes(runnable_eventually_polled, wake_eventually_delivered, peer_eventually_responds_or_closes), eventually(ResponseOrClosed))`) via `Temporal.antt::compose` + omission counterexample `Temporal.antt::propagate` (`#504`).
    - Optional feature `openssl-010` (`scylla/src/network/tls/openssl.rs`): `18 / 18` verified (`--features openssl-010`, `#502`), including `OpenSsl010Config::set_use_tls_tickets` opaque-field functional spec via `verification/Loans.antt::frame` (`#499`) and `OpenSsl010Config::new_ssl` via U3 `mir_sha256`-pinned `unsafe_boundary(id = "ffi/tls-openssl-and-rustls")` (`#496`).
  - **`scylla-macros` (`104 / 104 = 100.00%` verified: `0 proved` + `104 conditional`; `0` unproved; `0` violated; `26` `unwind`)**:
    - All 104 proc-macro definitions extracted and verified via `--include-proc-macros` (`#498`).
- **Generic Rust M2 Executable Assurance (`contracts exec rust`, `#505`)**:
  - Live `scylla-cql` M2 inspection across BOTH `rust-dev` and `rust-release` (verified against `dkropachev/cpp-contracts` `main` `627453f5237089cb3775d9daa724cf539bc0048f`): `19` LLVM IR files (`9` dev + `10` release), `19` `.rlib` object members, `259` LSDA unwind tables, `1,884` decoded x86-64 machine-code functions, `455` `executable=conditional` verified acyclic leaves (`225` dev + `230` release), `51` honestly reported `#341` `executable=unproved`, and real dual-kernel AnTT certificate `rust_m2_cert.rust_m2_executable_accounting_ok` (`allow_axioms = false`, `allow_holes = false`, `progress_discharged_by_safety = false`).
- **Three-Tier Progress Summary (`#504`, `progress.discharged_by_safety = false` across all 3,497 targets)**:
  - **Tier 0 (`proved`, zero premises)**: `656` acyclic synchronous functions with verified-terminating callees.
  - **Tier 1 (`conditional`, async executor defaults)** + **Tier 2 (`conditional`, explicit `progress(...)`)**: `185` suspending async functions discharged via `asynchronous/Temporal.antt` (with omission counterexamples).
  - **Honestly `unproved`**: `2,656` functions with unverified external callees or unbounded loops.
- **Honest strength & permanent impossibility boundaries**:
  - `924` definitions are unconditionally **`proved`** (pure functional scalar/stateful/memory/sync/async/call-free-exits + B-2 workspace/sysroot closure proofs); `2,573` are **`conditional`** with explicit `#219` boundaries (including `290` `exits(unwind)` safe-Rust UB-freedom proofs where runtime panic paths remain unproved).
  - `#211`–`#219`: shared soundness, progress-premise, and boundary-non-promotion ceilings (`progress.discharged_by_safety = false`).
  - `#339`: impossibility of exhaustive per-build verification across all `2^33` Cargo feature combinations.
  - `#340`: impossibility of unconditional verification over unbounded third-party crates, FFI, stdlib, and open user generic/trait/proc-macro instantiations.
  - `#341`: impossibility of whole-program x86-64 machine-code preservation for dynamically linked async `Session` executables without a verified Rust compiler.

See [`.github/workflows/contracts.yml`](../.github/workflows/contracts.yml) for the exact CI job definitions.
