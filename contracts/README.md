# Scylla Rust driver contracts

[`dkropachev/cpp-contracts`](https://github.com/dkropachev/cpp-contracts) is a
strictly generic, repository-agnostic formal verifier. All Scylla-specific
configuration, boundary registries, inline `#[contract(...)]` annotations, and
CI workflows live in this repository (`dkropachev/scylla-rust-driver`), and are
invoked through generic `contracts` CLI commands only.

See [Migrating to the verification branch](MIGRATION.md) for the API changes and caller examples.

## Files in this repository

- [`../contracts.toml`](../contracts.toml) — project manifest, declared profiles (`rust-dev`, `rust-release`), feature-interference configuration, incremental budgets, and pinned dual-kernel AnTT toolchain image.
- [`boundaries.toml`](boundaries.toml) & [`limits/`](limits/) — canonical 16-entry boundary registry spanning all 6 boundary categories (`compiler_and_toolchain`, `ffi`, `syscall_and_kernel`, `callback_and_policy`, `impossibility`, `generated_and_unexamined`) and explicit driver limit notes.
- [`scorecard-baseline.json`](scorecard-baseline.json) — sealed five-axis Rust verification coverage scorecard baseline enforced on every PR by `contracts scorecard --fail-on-regression` (`#94` D-14).
- [`verifier.rev`](verifier.rev) — pinned `dkropachev/cpp-contracts` commit SHA.
- [`baseline.lock`](baseline.lock) & [`experiment.patch`](experiment.patch) — reproducible Cargo lockfile reconstruction for CI.
- [`vendor/cpp-contracts-macros/`](vendor/cpp-contracts-macros/) — stable proc-macro crate enabling standalone `cargo check` / `cargo test` builds without a sibling verifier checkout.

The [contracts workflow](../.github/workflows/contracts.yml) builds the CLI and
nightly extractor once from `verifier.rev`. The workspace, feature-plan and M2
jobs check the downloaded binaries against the build's SHA-256 manifest and
mount them read-only. Each job extracts its own evidence from the pinned driver
checkout. No proof reports or MIR caches travel with the tools.

The inventory job compiles 24 derive probes and checks the generated methods
against fresh MIR. Missing or duplicate probes, failed kernels, admitted
axioms or holes, and unwind exemptions fail the job. Workspace and feature
jobs check error sources and reject unwind exemptions in the source reports.
The [receipt checks](checked-receipts.jq) require successful dual-kernel
evidence for every theorem named in a driver or derive verdict, including
separate exit and progress checks.
Dependency checks allow upstream unwind boundaries. The separate source scan
requires at least 555 functional contracts and zero unwind exemptions.

The inventory job runs the boundary checks, both feature plans and both
coverage profiles alongside the dev and release source jobs. It uses separate
Cargo target directories and publishes its own reports for the combined summary.

The workspace source and feature-plan jobs use `verify --cargo-check` for source
proofs in both profiles. Each selected target still produces fresh MIR.
These steps skip final code generation and linking for ordinary targets.
The sealed suite name ends in `:cargo-check`. Omit the flag to check
linking as well. Coverage, dependency verification and M2 still use full builds.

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

## Behavioral requirements and release approval

The [expectation inventory](expectations.json) currently covers the default
write-timeout eligibility predicate. The [policy note](limits/write-timeout-policy.md)
records the reference policy, the four possible inputs and the scope of the
decision. The inventory job checks each truth-table row and its opposite
result on freshly rebuilt dev and release MIR. Use the same inventory to
check a candidate locally in the proof container.

```sh
contracts --root /driver --container never expectations mutate --all-profiles \
  --rust-coverage /driver/build/verify/rust-workspace-coverage.json
```

Candidate checks cannot authorize release. The integration owner must supply
a trusted `CONTRACTS_EXPECTATION_BASELINE` outside the checkout after an
authorized human other than the author has approved the reviewed commit
and the PR has merged. The approval check needs the corresponding Git objects
and authenticated GitHub access. The ordinary offline CI job cannot establish
that approval. The strict gate retains this blocker in its output.

## Running the stricter audit

Run the following command in the offline proof container with the workspace
mounted at `/driver`, the reconstructed lockfile in place, and writable
`/driver/build`. Set the two tool paths to the binaries built from
`contracts/verifier.rev`. The stable toolchain compiles the derive probes.
The verifier selects the pinned nightly compiler for MIR extraction.

```sh
cd /driver
RUSTUP_TOOLCHAIN=stable \
CONTRACTS_CLI=/workspace/rust/target/release/contracts \
CPP_CONTRACTS_DRIVER_BIN=/workspace/rust/driver/target/release/cpp-contracts-rustc-driver \
python3 contracts/audit.py
```

Each run creates a new directory under `build`. It compiles the four exported
derive macros against raw identifiers, borrowed fields, shadowed macros, strict
lints, generics and attribute combinations. For each successful compilation,
the report includes a separate proof receipt for the generated methods.
The audit extracts the workspace inventory and verifies all targets with
error-source checking and the proof cache disabled in each configured profile.
The scorecard uses the all-target runs, including examples and benchmarks.
The gate runs a second, uncached verification of all libraries built together
with the inventory's Cargo selection. Per-package checks can yield different
compiler identities for the same source. The joint build checks the compiler
units, definition hashes and annotations before the gate reconciles verdicts.
The gate writes its own receipts to `proofs/<profile>.json` and checks local
termination in the live replay. The audit validates each receipt separately
and requests zero unwind entries and strict anti-masking checks.
Registry assumptions are reported only when the verifier attached their
category, rationale and full premise text. Both runs reject unwind exemptions.
A policy failure leaves the remaining checks running and returns exit code 1
at the end. A tool failure stops the run with exit code 2.

The audit checks whether compression restores the output length on error,
whether a successful duration decode consumes the entire input, and whether
the frame cursor survives a failed read. Shard shifts, refresh intervals,
latency settings and reconnect delay growth have explicit constraints.
The runtime boundary identifies task spawning and interval creation as calls
that can panic. A failed contract needs investigation. Several callers can
depend on the same failed callee.

## Historical verification status

The figures below describe the earlier experiment with verifier `2005354b`.
They do not describe the stricter audit above. The original regression baseline
remains in place.

Every verdict is backed by fresh `rustc_driver` MIR extraction from actual
driver source code and live offline dual-kernel AnTT discharge (`antt check --no-cache` +
`antt-core --kernel both`, `--network none`, `allow_axioms = false`, `allow_holes = false`,
`progress.discharged_by_safety = false`, `contracts/boundaries.toml` enforced).

- **Verified across ALL 11 workspace crates (`scylla-cql-core`, `scylla-cql`, `scylla`, `scylla-macros`, `scylla-proxy`, `scylla-ccm-bridge`, `benchmarks`, `examples`, `analyze-errors-size`, `find-stale-test-keyspaces`, `generate-book-tests`) across BOTH `rust-dev` and `rust-release`, all target kinds (`lib`, `proc-macro`, `bin`, `example`, `bench`), all 11 active stable optional features, and all 11 `unstable-*` features (`cfg(scylla_unstable)`):**
  - **Full 2-profile FIM `--feature-plan` (`64` cells / `245` unique target-cell extractions, `excluded_unstable = 0`)**: **`113,628 / 113,628 = 100.00%` verified (`31,740 proved` + `81,888 conditional`, `0` unproved, `0` violated, `0` unsupported, `0` tool errors; `progress.discharged_by_safety = false`)**.
  - **Full workspace (`rust-dev` and `rust-release`, `--all-targets`, all 11 crates)**: **`4,147 / 4,147 = 100.00%` verified (`1,182 proved` + `2,965 conditional`, `0` unproved, `0` violated, `0` unsupported, `0` tool errors)**.
  - **Core 4 crates (`scylla-cql-core`, `scylla-cql`, `scylla`, `scylla-macros`)**:
    - **`scylla-cql-core` (all 8 CQL optional + unstable features)**: `1,333 / 1,333` (`0` unproved, `0` violated)
    - **`scylla-cql` (`lib` + `bench`)**: `257 / 257` (`57 proved` + `200 conditional`; `0` unproved, `0` violated), including `ResultMetadataWrapper` (`#[derive(Yokeable)]`) via generic covariant lifetime erasure (`#496`)
    - **`scylla` (`lib` + `bench`, all 11 stable + 11 unstable features)**: `2,043 / 2,043` (`0` unproved, `0` violated), including `AllocatedStream::release` (`#497`), `AllocatedStream::poll_response` Tier-2 temporal progress (`#504`), `OpenSsl010Config` (`#496`/`#499`), and `first_candidate` verified under both `rust-dev` and `rust-release`
    - **`scylla-macros` (`proc-macro`)**: `104 / 104` (`0` unproved, `0` violated)
  - **Auxiliary 7 workspace crates (`--cfg scylla_unstable`)**:
    - `scylla-proxy` (`lib` + 4 `examples`): `253 / 253` (`120 proved` + `133 conditional`)
    - `scylla-ccm-bridge` (`driver,unstable-client-routes`): `206 / 206` (`110 proved` + `96 conditional`)
    - `benchmarks` (`lib` + 3 `benches`): `131 / 131` (`9 proved` + `122 conditional`)
    - `examples` (all 27 `examples`): `82 / 82` (`34 proved` + `48 conditional`)
    - `generate-book-tests` (`bin`): `8 / 8`; `find-stale-test-keyspaces` (`bin`): `1 / 1`; `analyze-errors-size` (`bin`): `1 / 1`
- **Generic Rust M2 Executable Assurance (`contracts exec rust`, `#505`, `#506` C4-3, `#75` D-7)**:
  - Live offline M2 inspection across ALL 5 library crates (`scylla-cql-core`, `scylla-cql`, `scylla`, `scylla-proxy`, `scylla-ccm-bridge`) under BOTH `rust-dev` and `rust-release`, totaling `120` LLVM IR files, `120` `.rlib` object members, `5,172` LSDA unwind tables, `31,581` decoded x86-64 machine-code functions, **`6,710` `executable=conditional`** (including `23` LSDA-backed acyclic unwind leaves and `238` bounded loops with verified strictly-decreasing MIR ranks), and **`892` honestly reported `#341` `executable=unproved`** (down from `1,124`; remaining unsafe/unbounded/inlined/FFI targets tracked in `dkropachev/cpp-contracts#506`), each sealed with a passing dual-kernel AnTT certificate `rust_m2_cert.rust_m2_executable_accounting_ok` (`allow_axioms = false`, `allow_holes = false`, `progress_discharged_by_safety = false`):
    - **`scylla-cql-core`**: `32` LLVM IR (`16` dev + `16` rel), `32` `.rlib`, `426` LSDA, `3,900` x86-64 fns, **`1,980` `executable=conditional`** (`1,194` dev + `786` rel; `5` LSDA unwind leaves + `50` bounded loops), `410` `#341` `executable=unproved` (`1` dev + `409` rel).
    - **`scylla-cql`**: `19` LLVM IR (`9` dev + `10` rel), `19` `.rlib`, `253` LSDA, `1,974` x86-64 fns, **`496` `executable=conditional`** (`248` dev + `248` rel; `2` LSDA unwind leaves + `36` bounded loops), `12` `#341` `executable=unproved`.
    - **`scylla`**: `32` LLVM IR (`16` dev + `16` rel), `32` `.rlib`, `3,941` LSDA, `21,958` x86-64 fns, **`3,552` `executable=conditional`** (`1,776` dev + `1,776` rel; `14` LSDA unwind leaves + `126` bounded loops), `352` `#341` `executable=unproved`.
    - **`scylla-proxy`**: `19` LLVM IR (`9` dev + `10` rel), `19` `.rlib`, `335` LSDA, `2,052` x86-64 fns, **`422` `executable=conditional`** (`211` dev + `211` rel; `2` LSDA unwind leaves + `10` bounded loops), `62` `#341` `executable=unproved`.
    - **`scylla-ccm-bridge`**: `18` LLVM IR (`8` dev + `10` rel), `18` `.rlib`, `217` LSDA, `1,697` x86-64 fns, **`260` `executable=conditional`** (`130` dev + `130` rel; `16` bounded loops), `56` `#341` `executable=unproved`.
- **Three-Tier Progress Summary (`#504`, `#73` D-5, `#92` D-12, `progress.discharged_by_safety = false` across all targets)**:
  - **Tier 0 (`proved`, zero premises)**: **`891`** workspace-wide (`rust-dev` and `rust-release`, monotonic CI floor `>= 891`), including **`109`** explicit source-linked `decreases(iter.len)` loop-rank proofs across CQL wire/vint/batch/row codecs, tablet/replica/partitioner/topology/metadata loops, stream-slot allocators, connection decode/prepare loops, and metrics loops, verified against MIR `loop_progress.strictly_decreasing_vars` and `asynchronous/Temporal.antt::descend`.
  - **Tier 2 (`conditional`, explicit `progress(assumes(...), eventually(...))`)**: **`127`** verified core async driver state machines (`127` omission lassos, `254` proved dual-kernel AnTT theorems, monotonic CI floor `>= 127`), covering `scylla-cql` frame I/O (`2`) and `scylla` connection/router/handshake/auth/prepare, control connection & establisher, cluster/metadata workers & fetchers, node pool init & DNS resolution, execution/speculative fibers, `in_flight`/`limits`/`session_builder`, `pager`, and `stream_slots` (`125`) — each discharged via `asynchronous/Temporal.antt::compose` with omission counterexamples (`Temporal.antt::propagate`) and coroutine reachability checks (`0` violated).
  - **Tier 1 (`conditional`, async executor defaults)**: **`167`** suspending `async fn`s across the workspace under `runnable_eventually_polled` + `wake_eventually_delivered`.
  - **Negative `decreases(rank)` control (`--cfg scylla_contract_mutations`, `#90` D-10)**: `scylla::contract_mutations::non_decreasing_loop` is constructively rejected in CI (`negative-controls` job) with `progress.outcome = violated` and `discharged_by_safety = false`.
- **Fail-Closed External Boundaries (`extern_contract!`) & Offline `--verify-dep` (`#503`, `#74` D-6, `#93` D-13)**:
  - All 4 core driver crates (`scylla-cql-core`, `scylla-cql`, `scylla`, `scylla-macros`) declare crate-level `cpp_contracts_macros::extern_contract!` boundary tables mapped 1:1 to validated entries in [`boundaries.toml`](boundaries.toml) (`16` entries, `0` violations; WS-0 scorecard separation: `14 unverified-tcb` + `5 specification-premise` active boundaries).
  - Under `extern_boundaries.enforced == true`, all 4 crates verify with **`0` undeclared external calls** (and omitting any declared external crate fails closed with `Violated: C-2 extern_contract! fail-closed: undeclared external crate call(s)`).
  - **Offline `--verify-dep` pure-Rust dependency verification (`--network none` — `13` crates / `1,172 / 1,172` verified upstream dependency functions, `524 proved` + `648 conditional`, `0` unsupported/unproved/violated)**:
    - `lz4_flex` (`scylla-cql`): **`150 / 150`** (`0 proved` + `150 conditional`)
    - `zerofrom` (`scylla-cql`): **`48 / 48`** (`19 proved` + `29 conditional`)
    - `rand_pcg` (`scylla`): **`48 / 48`** (`31 proved` + `17 conditional`)
    - `rand_core` (`scylla`): **`84 / 84`** (`16 proved` + `68 conditional`)
    - `thiserror` (`scylla`): **`10 / 10`** (`7 proved` + `3 conditional`)
    - `futures-io` (`futures_io`, `scylla`): **`37 / 37`** (`0 proved` + `37 conditional`)
    - `base64` (`scylla`): **`137 / 137`** (`42 proved` + `95 conditional`)
    - `bitflags` (`scylla`): **`81 / 81`** (`11 proved` + `70 conditional`)
    - `tokio-rustls` (`tokio_rustls`, `scylla --features rustls-023`): **`106 / 106`** (`0 proved` + `106 conditional`)
    - `untrusted` (`scylla --features rustls-023`): **`32 / 32`** (`17 proved` + `15 conditional`)
    - `secrecy` (`scylla-cql-core --features secrecy-10`): **`19 / 19`** (`0 proved` + `19 conditional`)
    - `num-conv` (`num_conv`, `scylla-cql-core --features time-03`): **`185 / 185`** (`180 proved` + `5 conditional`)
    - `time-core` (`time_core`, `scylla-cql-core --features time-03`): **`235 / 235`** (`201 proved` + `34 conditional`)
    - All 13 crates run in CI on every PR across 4 grouped offline `--verify-dep` reports (`verify-dep-scylla-cql.json`, `verify-dep-scylla-core.json`, `verify-dep-rustls.json`, `verify-dep-cql-opt.json`) with non-empty target assertions (`> 0` extracted targets per crate) and feed directly into `contracts scorecard --dep-verify` and `contracts report --combine`, shrinking the `#340` unverified third-party surface by `1,172` verified upstream dependency functions.
    - **Honest audit of remaining dependencies outside safe-Rust `--verify-dep`**:
      - *Partially verified with `unsafe` / non-structural MIR functions honestly reported as `unsupported`*: `rustls-webpki` (`78 proved` + `207 cond` + `1 unsup`), `rustls-pki-types` (`92 proved` + `188 cond` + `2 unsup`), `uuid` (`277 cond` + `13 unsup`), `snap` (`81 cond` + `14 unsup`), `either` (`42 proved` + `131 cond` + `2 unsup`), `rand_chacha` (`9 proved` + `93 cond` + `27 unsup`), `histogram` (`395 cond` + `4 unsup`), `bigdecimal` (`1,093 cond` + `2 unsup`).
      - *Heavy low-level `unsafe` primitives outside safe-Rust structural MIR*: `bytes` (`154` `unsafe` tokens), `smallvec` (`86`), `arc-swap` (`71`), `time` (`272`), plus C FFI (`openssl` / `aws-lc-sys`).
- **Functional specification vs structural exit-only breakdown (D-3 `#71`, D-11 `#91`, D-12 `#92`, Wave 3)**:
  - **Non-trivial functional & temporal contracts (`requires`/`ensures`/`modifies`/`ordering`/`decreases`/`progress`)**: **`540`** non-mutation workspace annotations (enforced by CI floor `MIN_WORKSPACE_FUNCTIONAL = 540`; `576` including `contract_mutations.rs` in the five-axis scorecard L2 ratio **`21.7%`**, up from `15.7%` in Wave 2 and `8.5%` pre-Wave-2) spanning all critical driver subsystems (CQL wire/vint/zigzag/cursor/bitmask codecs, `TabletReplicas::mask_words`, routing/sharding/token/tablet math, stream slots, fluent opaque-sibling-preserving builders & multi-field constructors, unconditional tagged `Option`/`Result` constructors, policies/statements/session config, `109` Tier-0 `decreases(iter.len)` loop proofs, and `127` Tier-2 async progress contracts).
  - **Exit-only structural safety contracts (D-4, `#72`)**: `1,964` panic-free `ensures(true)` + `114` `exits(unwind)` (down from `224` workspace-wide; runtime library crates `scylla-cql-core/src`, `scylla-cql/src`, `scylla/src` reduced from `163` to an audited floor of **`47`** fn-level `exits(unwind)` + **`6`** `#[contract_derives(exits(unwind))]`, enforced by CI non-regression ceiling).
    - **Audited runtime-library `exits(unwind)` panic floor (`47` fns + `6` `#[derive(DeserializeRow)]` structs)**:
      1. *Documented panicking public APIs / trait `Index`/`Add`/`Sub` / precondition `assert!` (`16`)*: `FrameSlice::split_at`, `ReplicasArray::index`, `CqlTimestamp::{now, add, sub}`, `DbError::code`, `CachingSession::{from, with_hasher}`, `CachingSessionBuilder::max_capacity`, `LatencyAwarenessBuilder::scale`, `ExponentialReconnectPolicy::with_backoff_limits`, `{Exponential,Constant}ReconnectPolicy::with_jitter_range`, `PreparedStatement::set_page_size`, `Statement::set_page_size`, `Sharder::{draw_source_port_for_shard, draw_source_port_for_shard_from_range, iter_source_ports_for_shard_from_range}`.
      2. *`DeserializeRow`/`DeserializeValue` `type_check`-precondition `unreachable!`/`assert!` (`7` fns + `6` derives)*: tuple `DeserializeRow::deserialize`, 6 `DeserializeValue::deserialize` impls, and `#[derive(DeserializeRow)]` on `NodeInfoRow`, `LocalNodeInfoRow`, `ClientRoutesEntry`, `UdtRow`, `TracingInfo`, `TracingEvent`.
      3. *Explicit internal state-machine / invariant assertions (`24`)*: `SerializedValuesIterator::next`, `SerializedRequest::make` (`debug_assert!`), `BatchRoutingHint::with_routing_statement` (`debug_assert_ne!`), `parse_prefix` (`debug_assert_eq!`), `column_type_id`/`serialize_column_type` (`unimplemented!()` for `Vector`), `QueryPager::page_from_outcome`, `MetadataWorker::{handle_server_event, set_pending_request}`, `ClusterState::{iter_working_connections_per_node, iter_working_connections_to_nodes}`, `use_keyspace_result`, `ResponseFuture::poll`, `NodeConnectionPool::{with_live_connections, update_shared_conns, emit_events}`, `Metrics::new`, `MonotonicTimestampGenerator::next_timestamp`, `{QueryResult,QueryRowsResult}::request_coordinator`, `ReplicasOrderedNTSIterator::next`, `Murmur3PartitionerHasher::write` (`debug_assert!`).
    - *Remaining `67` workspace `exits(unwind)` annotations* reside in `scylla-macros` (`26`, proc-macro `syn`/derive codegen), benches (`5`), and auxiliary test/tooling crates (`scylla-proxy`, `scylla-ccm-bridge`, `benchmarks`, `examples`, `utils`).
  - **Negative mutation controls (`--cfg scylla_contract_mutations`, enforced in CI `negative-controls` job `#90` D-10 + `#91` D-11 + Wave 3)**: **`35+` functional mutations refuted as `Violated`** across `scylla` (including multi-field constructor binding and struct getter field-mismatch controls), **`1/1` progress mutation (`non_decreasing_loop`) refuted with `progress.outcome == violated`**, and **`2/2` undeclared `extern_contract!` omission controls (`compress_append`, `decompress`) refuted as `Violated`** (`0` accidental passes).
- **Honest strength & permanent impossibility boundaries**:
  - Verified MIR `exits(unwind)` targets across core crates (`scylla-cql-core` + `scylla-cql` + `scylla` + `scylla-macros`) reduced from **`290`** down to **`134`** (`45` + `8` + `55` + `26`) under both `rust-dev` and `rust-release`.
  - `#211`–`#219`: shared soundness, progress-premise, and boundary-non-promotion ceilings (`progress.discharged_by_safety = false`).
  - `#339`: impossibility of exhaustive per-build verification across all `2^33` Cargo feature combinations.
  - `#340`: impossibility of unconditional verification over unbounded third-party crates, FFI, stdlib, and open user generic/trait/proc-macro instantiations.
  - `#341`: impossibility of whole-program x86-64 machine-code preservation for dynamically linked async `Session` executables without a verified Rust compiler.

See [`.github/workflows/contracts.yml`](../.github/workflows/contracts.yml) for the exact CI job definitions.
