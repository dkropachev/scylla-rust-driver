# Verifying the Rust driver

The driver supplies [Cargo profiles and checks](../contracts.toml),
[boundary assumptions](boundaries.toml), [candidate requirements](expectations.json),
[coverage limits](source-limits.json) and inline annotations.
The [generic verifier](https://github.com/dkropachev/cpp-contracts) extracts
production MIR, checks proofs with both AnTT kernels and replays the evidence.
See the [API migration notes](MIGRATION.md) for driver changes in earlier work.

The [workspace review](limits/workspace-requirements.md) identifies candidate
behavior in all eleven packages. Five predicates have explicit compiler
bindings in both profiles. All five still need independent review.
The [derive matrix](limits/derive-fields.md),
[auxiliary tests](limits/auxiliary-targets.md), [request lifecycle](limits/request-lifecycle.md)
and [routing checks](limits/routing.md) cover additional behavior. Test
results alone give no proof credit.

The [feature inventory](limits/feature-matrix.md) explains how the
planner samples requests across the eleven packages. The
[callback checks](limits/callbacks.md), [duration rows](limits/duration-rows.md),
[paging and shutdown tests](limits/paging-shutdown.md) and
[Session linkage measurements](limits/session-linkage.md) cover specific
consumers. Each lists the observations and the open proof obligations.

## Running generic source-linked verification

Start from a clean checkout on Linux x86-64. [Cargo.toml](../Cargo.toml)
pins the generic macro to the same revision as the CLI and compiler
wrapper in [verifier.rev](verifier.rev). A change to the macro's Git revision
can alter compiler identities even when its source is identical. Extract
the affected controls and requirement bindings again before accepting
such a change. This version supports contracts for derived conversions
and direct returns of enum variants without fields.
[baseline.lock](baseline.lock) is a complete Cargo
lockfile. The historical base plus patch is no longer needed.
The toolchain image digest is in [contracts.toml](../contracts.toml).
The image runs without network access. The Rust tools run with the
production source, verifier and dependency caches mounted read-only.

The [workflow](../.github/workflows/contracts.yml) checks pull requests
against both `main` and `experiments/cpp-contracts`. The weekly run now
checks the default branch revision. The old schedule selected
`experiments/cpp-contracts` even when the workflow came from `main`.
That branch's older verifier and lockfile patch cannot run the migrated
checks. Using the scheduled revision keeps the workflow, CLI pin, lockfile
and contract inputs together.

Follow the [workflow](../.github/workflows/contracts.yml) for the exact
mounts, image identity and binary checks. The build requires stable Rust
and the nightly compiler with the compiler development libraries.

```sh
cp contracts/baseline.lock Cargo.lock
rustup toolchain install stable --profile minimal
rustup toolchain install nightly-2026-08-20 --profile minimal --component rustc-dev --component llvm-tools-preview --component rust-src
cargo +stable fetch --locked --target x86_64-unknown-linux-gnu
git clone https://github.com/dkropachev/cpp-contracts ../verifier
git -C ../verifier checkout --detach "$(cat contracts/verifier.rev)"
cargo +stable build --locked --release --manifest-path ../verifier/rust/Cargo.toml -p contracts-cli
cargo +nightly-2026-08-20 build --locked --release --manifest-path ../verifier/rust/driver/Cargo.toml
cp ../verifier/rust/driver/target/release/cpp-contracts-rustc-driver ../verifier/rust/target/release/
mkdir -p build/cargo-target build/contracts-cache build/verify
```

Use the workflow's offline container setup with the driver at `/driver`
and the verifier at `/workspace`. Run the following from `/driver` inside
that container. Start each measurement with an empty proof cache. Repeat
with the same profile and cache to measure unchanged-source reuse.

```sh
contracts boundaries validate --format json
contracts features plan --profile dev --format json > build/verify/features-plan-dev.json
contracts features plan --profile release --format json > build/verify/features-plan-release.json
contracts --container never --output build/verify/workspace-rust-dev.json verify \
  --manifest-path /driver/Cargo.toml --all-targets --cargo-check --check-error-sources \
  --profile rust-dev --target-dir /driver/build/cargo-target \
  --cache-dir /driver/build/contracts-cache/dev --budget-report build/verify/budget-dev.json --json > /dev/null
contracts --container never --output build/verify/workspace-rust-release.json verify \
  --manifest-path /driver/Cargo.toml --all-targets --cargo-check --check-error-sources \
  --profile rust-release --target-dir /driver/build/cargo-target \
  --cache-dir /driver/build/contracts-cache/release --budget-report build/verify/budget-release.json --json > /dev/null
```

### Retain and replay the feature shards

Both profiles set `scylla_unstable`. Keep the Cargo target path unchanged
for replay because it can affect provider identities. For each shard use a
fresh output directory under `build/`. Giving `verify` a directory also
records the command, exit status and digest of the raw verification report
in a sealed `run.json`. A JSON file alone omits that record.

Start with dev shard `1/2`. Repeat with `2/2`, replacing every `dev-s1`
with `dev-s2`. For `rust-release` use `1/4` through `4/4` and `rel-s1`
through `rel-s4`.

```sh
contracts --container never --output build/verify/dev-s1 verify \
  --manifest-path /driver/Cargo.toml --profile rust-dev --feature-plan --shard 1/2 \
  --cargo-check --check-error-sources --target-dir /driver/build/cargo-target \
  --cache-dir /driver/build/contracts-cache/dev-s1 --cache-trace build/verify/cache-dev-s1.json \
  --budget-report build/verify/budget-dev-s1.json --json > /dev/null
```

Check each run before replay. Pass the raw reports to the verifier in
shard order. Repeat with `release`, `rust-release` and all four release
reports.

```sh
contracts features analyze --profile dev --format json > build/verify/interactions-dev.json
contracts report --require-success --run build/verify/dev-s1
contracts report --require-success --run build/verify/dev-s2
contracts --container never features reconcile --profile rust-dev \
  --report build/verify/dev-s1/verification-report.json \
  --report build/verify/dev-s2/verification-report.json \
  --replay --target-dir /driver/build/cargo-target --rust-limits contracts/source-limits.json \
  --format json > build/verify/reconciled-dev.json
```

CI requests 14 days of retention for each archive. Use a single workflow
run and attempt for every download. Replace `<attempt>` with
`<run ID>-<attempt number>`.

| Archive | Evidence |
| --- | --- |
| `evidence-inventory-<attempt>` | Cargo plans for both profiles |
| `evidence-<shard>-<attempt>` | `run/run.json`, `run/verification-report.json`, the per-target cache trace and the budget measurement |
| `replay-dev-<attempt>` and `replay-release-<attempt>` | Cargo feature interactions and the reconciliation result for that profile |

Extract each shard separately. CI places its `run` directory under
`build/reports/s1`, `s2`, and so on, in a separate job for each profile.
The run seal covers the raw report. The cache trace refers to its
`receipt_sha256`. The budget and cache trace are diagnostics.

In a disposable copy, remove a raw report while keeping its manifest,
cache trace and budget. Then replace the missing file with another shard's
report. Each change must make `report` exit 2. A sealed run with exit code
1 must fail `--require-success` even if its proof payload matches a
successful run. Repeat a shard or supply a complete archive from a build
with different compiler inputs. In either case `features reconcile` must
fail when it regenerates the Cargo plan and compares each compiler
inventory and proof with fresh extraction.

The reconciliation lists the source build for each projected request
and flags added to enable otherwise disabled targets. Its per-request
counts are separate from the workspace scorecard. The current verifier
applies [safety limits](source-limits.json) to each request. Per-request
regression comparisons against a trusted baseline remain open in
[#122](https://github.com/dkropachev/scylla-rust-driver/issues/122).
Passing the selected builds
leaves every unplanned request open until its equivalence is proved.
Run the same reconciliation with `--require-complete` to check that an
`unproved` equivalence still blocks release.

## Migration of the checks

| Driver check | Generic command and input |
| --- | --- |
| Registry and active assumptions | `boundaries validate` with [boundaries.toml](boundaries.toml) |
| Source reports, annotation and progress thresholds | `verify` with `[rust_checks]` and fresh all-target extraction |
| Derives and individual theorem receipts | `verify-macros --verify-expanded-mir` with `[proc_macros]` and the nightly wrapper |
| Pure Rust dependencies | `verify --dependency-group` and one `scorecard --dep-verify` per group |
| Artifact certificates and object correspondence | `exec rust --profiles rust-dev,rust-release` for every `[rust_artifacts]` library, then one `scorecard --matrix` per package |
| Feature selections and projections | `features plan`, `verify --feature-plan --shard`, and `features reconcile --replay --rust-limits` per profile |
| Counterexamples | `mutate --rust-group driver --json` and `mutate --rust-group compression --json` |
| CQL source edits | `mutate --rust-edits contracts/source-edits.toml --json`, then `--replay` |
| Candidate behavior and opposite results | `expectations mutate --all-profiles --rust-coverage` with [expectations.json](expectations.json), then `--replay` |
| Verification budgets and regressions | `scorecard --rust-cache-report --require-rust-budgets --rust-limits --baseline --fail-on-regression` with all reports |
| Combined summary | `report --require-success --combine` with the two workspace reports, four dependency reports and five artifact reports |
| Independent release checks | `expectations verify`, `gate`, `scorecard --require-rust-complete` and `features reconcile --require-complete` |

The four derives each have probes for shadowed names, strict lints, raw
identifiers, borrowing, generics and attribute combinations. Every credited
theorem needs a passing dual-kernel receipt with no axioms or holes. A
cleanup-only unwind proof cannot establish panic freedom. The compiler
identifies distinct source annotations. A repeated macro expansion
cannot compensate for the loss of another declaration. Conditional
protocol proofs have their own minimum, separate from unconditional
progress, declarations and source safety.

Together the four dependency groups require all 13 named dependencies. The
`scylla-core` group also lists `base64` and `bitflags` under `compiled_only`.
Cargo compiles both through development dependencies. Each needs fresh
MIR and verification. Neither can discharge a call in the parent package
or count as an imported provider.

The negative controls compile the package first with the normal profile
and again under `scylla_contract_mutations`. Each expected violation has
a compiler target ID in the manifest. The driver group checks functional
counterexamples and the non-decreasing loop. The compression group checks
the two undeclared external calls. Neither group supplies coverage credit.

The [source edit plan](source-edits.toml) checks generated methods,
conversion errors and payloads, tuple counts, row emptiness, iterator
progress and the width precondition for variable-length integers. Each
entry binds to a compiler ID, definition and file. The CLI verifies the
original and the edit in a private copy. It restores the original and
requires an identical report from the same cache. The width check
examines one caller precondition. It leaves the caller's other premises
and progress obligations open.

```sh
contracts --container never mutate --rust-edits contracts/source-edits.toml --json > build/verify/source-edits.json
contracts --container never mutate --rust-edits contracts/source-edits.toml \
  --replay build/verify/source-edits.json --json
```

## Earlier application tests on driver base 4f9e5918

The [runtime job](../.github/workflows/contracts.yml) exercises all eleven
packages. The six library suites passed 949 tests with three ignored.
The proxy header, benchmark, TLS example and utility suites passed nine
more tests. All four selected Miri tests passed. These results cover
the tested configurations and schedules only.

## Migration measurements on the earlier driver

These measurements used driver base `a6fdbbd3`. Later changes to the
driver, derives and application tests require fresh extraction and replay.
The measurements below describe the migration and cannot establish
coverage of a later revision.

### Keeping compiler identities stable in mutation builds

On the original driver the verifier rejected the driver control group
even though it found the expected 35 functional and one progress violation.
Adding two guarded `impl` blocks changed the compiler IDs of 18 derived
methods. The verifier reported all 18 missing baseline IDs and all 18
new, undeclared IDs. It returned 1. The original receipt shows why the
normal compiler inventory must survive each mutation.

The three existing tests now have individual guards in the existing
implementations of [`DefaultRetrySession`](../scylla/src/policies/retry/default.rs)
and [`Sharder`](../scylla/src/routing/sharding.rs). This preserves the
order of the implementation blocks. At that revision only the test IDs for `partial_reset`,
`wrong_shift` and `wrong_source_port` changed in the manifest. All
normal definition IDs in both profiles stayed the same. A fresh compiler
check reproduced each of the three intended violations. The complete
driver group then passed with exactly 35 functional violations, one
progress violation and no missing or unexpected compiler IDs. The
compression group also passed with exactly two undeclared calls.

The two incremental workspace checks after the move reproduced all
4,268 verdicts per profile. The source and compiler digests changed,
so the previous receipts cannot stand in for fresh checks. The verifier
reused 89.88% of the proof cache and rechecked 10.12%. Those runs took
44.12 seconds for dev and 51.78 seconds for release. Both passed the
incremental budgets and failed the same three policy thresholds.

### Checks with verifier 6016470b

With driver source `a6fdbbd3`, verifier `6016470bf8c26a0118148463cb814403e4b3dd18`
and macro `24dc71961718e85f3ed3dc1d1c1fed0c0997b451`, the release compiler wrapper reproduced all five
candidate bindings in both profiles. The inventory digest changes when
the compiler wrapper changes. Use the coverage report produced with the
same binary as the replay. All 24 derive probes passed with expanded
MIR. Both compression controls produced the expected undeclared-call
violations. A clean repeat of the two-profile `scylla-cql-core` artifact
check produced a byte-identical receipt.

The candidate check detected all 38 single-row mutations. A fresh replay
returned a byte-identical report. Both profiles proved the shard
identifier bound and returned conditional results for
the four retry predicates. None of the five candidates had independent
approval. The stable all-features library suite passed 897 tests with
three ignored. All four selected Miri tests passed.

Both workspace checks returned 1. Each examined 4,268 definitions in 46
Cargo targets. Safety results were 972 proved and 3,296 conditional in
each profile. The checks reported three failures.

| Profile | Distinct sites (min 555) | Unconditional progress (min 1,079) | Protocol proofs (min 127) |
| --- | ---: | ---: | ---: |
| `rust-dev` | 530 | 905 | 0 |
| `rust-release` | 530 | 931 | 0 |

On a busy shared host, a clean proof cache took 664.75 seconds for
`rust-dev` and 838.92 seconds for `rust-release`. The warm reports were
byte-identical to their respective clean reports. All warm runs reused
100% of cached proofs. They took 99.72 and 71.21 seconds for `rust-dev`
and 61.28 seconds for `rust-release`. All exceeded the 60-second limit.
These individual measurements cannot replace the scorecard's independent
replay of the complete set.

The `scylla-cql`, `rustls` and `cql-opt` dependency checks passed.
`scylla-core` stopped with exit code 2 in two independent builds. Cargo
built `base64` through the development dependency `rcgen` and its dependency
`pem`. The compiler did not load that provider for the `scylla` benchmark.
An individual `--verify-dep bitflags` check failed for the same reason.
Both dependencies remain mandatory. The regression and compact scorecard
checks both rejected the incomplete set of three dependency receipts.
Inspect the Cargo dependency chains with these commands.

```sh
cargo +nightly-2026-08-20 tree --locked -p scylla --target x86_64-unknown-linux-gnu -i base64 --edges normal,dev
cargo +nightly-2026-08-20 tree --locked -p scylla --target x86_64-unknown-linux-gnu -i bitflags --edges normal,dev
```

An earlier release-profile check used driver source `a6fdbbd3` and
verifier and macro revision `e83130d08127dde3654cfba0bbfd52814af666d3`.
It also returned 1. The earlier run helps explain the outstanding checks.

* The compiler found 530 distinct nontrivial annotation sites against
  the minimum of 555. The earlier text scan covered all configurations.
  Of its 555 sites, 527 are active in this build. Another 19 are
  restricted to test or mutation builds, including ten in `scylla`
  and nine in [frame types](../scylla-cql-core/src/frame/types.rs).
  Nine more depend on optional features, with three for `openssl-010`,
  five for `metrics` and one for `unstable-csharp-rs`. All 28 remain in
  the source. The compiler also finds a conditional attribute on
  [`is_tls`](../scylla/src/network/connection.rs) and two generated
  `SerializeRow::is_empty` methods in the
  [custom serialization example](../examples/custom_serialization.rs).
  These three sites explain the difference between 527 and 530.
* The progress check found 931 unconditional proofs, 164 conditional
  proofs and 3,173 outstanding results. None of the 127 required
  protocol-specific progress proofs passed. A scheduler guarantee
  alone cannot prove that a particular peer response arrives. The
  [protocol proof work](https://github.com/dkropachev/cpp-contracts/issues/786)
  remains open.

### Dependency checks with the integration build

A separate local run after the control move used the integration CLI
with SHA-256 `e62eab4f122d64b8dcf905c42e4026b68c341efd1ed8ca60b87f0fff92ad96dd`.
The trial used the `compiled_only` subset now in the manifest.

Each group used a separate empty proof cache followed by a second run
with the same inputs. The timings are the verifier's elapsed seconds
on a shared host. Each pair of receipts was byte-identical.

| Group | Proved | Conditional | Violated | Clean (s) | Warm (s) |
| --- | ---: | ---: | ---: | ---: | ---: |
| `scylla-core` | 560 | 1,831 | 0 | 301.963 | 75.251 |
| `scylla-cql` | 70 | 388 | 4 | 69.937 | 26.866 |
| `rustls` | 471 | 1,635 | 32 | 231.956 | 41.704 |
| `cql-opt` | 683 | 1,009 | 0 | 96.045 | 46.400 |

The combined success check returned 1. In `scylla-cql`, the verifier
could not rule out panic paths in the LZ4 compressor and decompressor.
This affected `compress_append`, `decompress`, `SerializedRequest::make`
and `parse_response_body_extensions`. In `rustls`, the unresolved
panic paths in `tokio-rustls`'s `MidHandshake::poll` propagated through
`Connect::poll` to `Connection::run_router` and its callers. These
diagnostics leave panic freedom unproved. They do not establish that
an application input triggers a panic.

The incremental budget reports also flagged the warm `scylla-core`
elapsed time and the share of targets rechecked for `scylla-cql`
(42.86%) and `cql-opt` (25.95%). The limit is 25%. These results
remain separate from the workspace budget and the sealed baseline.

## Behavioral requirements and release approval

The [candidate requirements](expectations.json) cover the default
[read](limits/read-timeout-policy.md) and [write](limits/write-timeout-policy.md)
timeout predicates, [reply counts](limits/reply-counts.md) and
[shard identifiers](limits/shard-id.md). Their 19 input classes per
profile each need a proof and a detected single-row mutation.

```sh
RUSTUP_TOOLCHAIN=stable contracts --container never verify-macros \
  --target-dir /driver/build/probe-target --verify-expanded-mir \
  --driver-bin "$CPP_CONTRACTS_DRIVER_BIN" --out build/verify/macros.json
contracts inventory --driver "$CPP_CONTRACTS_DRIVER_BIN" \
  --workspace-coverage build/verify/coverage.json --rust-identities > build/verify/identities.json
contracts --container never expectations mutate --all-profiles \
  --rust-coverage build/verify/coverage.json > build/verify/expectations.json
contracts --container never expectations mutate --all-profiles \
  --rust-coverage build/verify/coverage.json --replay build/verify/expectations.json
```

The compiler listing binds each target ID to a Cargo unit, source file,
definition kind and qualified name. Compare both the `dev` and `release`
entries with the reviewed bindings in [expectations.json](expectations.json).
Keep the listing with its matching coverage report. The listing supplies
identities only. The candidate check still needs a live proof for each ID.

Use `--no-cache` in place of `--cache-dir` for the uncached workspace
audit. The library audit rechecks the joint build against the coverage
inventory, including the compiler's definition hashes and annotations.

```sh
contracts --container never gate --rust-coverage build/verify/coverage.json \
  --rust-library-proofs build/verify/proofs --deny-unwind-in-public-api \
  --max-unwind 0 --deny-anti-masking --format json
contracts --container never expectations verify --all-profiles --rust-coverage build/verify/coverage.json
```

The `strict_release` workflow input requires both checks and complete
feature and scorecard evidence. The integration owner must provide
`CONTRACTS_EXPECTATION_BASELINE` outside the checkout after independent
human review and merge. A bot review cannot approve a requirement.
The normal offline image lacks the trusted baseline and authenticated
GitHub connection needed for approvals.
Release must remain blocked while any required evidence is missing.

## Checking rejection of incomplete evidence

From `/driver` in the proof image, first produce one fresh package report.
This small build is sufficient to test rejection. It cannot supply a
workspace profile or a feature shard.

```sh
contracts --container never --output build/verify/generate-book-tests.json verify \
  --manifest-path /driver/Cargo.toml --profile rust-dev --package generate-book-tests \
  --target-dir /driver/build/preflight-target --cargo-check --check-error-sources --no-cache --json > /dev/null
```

Run each of the following commands separately. Each should exit with
code 2. The first omits one required shard. The second substitutes a
package report in both slots. The CLI should reject the first slot as
`invalid or incomplete report for rust-dev shard 1/2`.

```sh
contracts --container never features reconcile --profile rust-dev \
  --report build/verify/generate-book-tests.json --replay \
  --target-dir /driver/build/preflight-target --rust-limits contracts/source-limits.json --format json
contracts --container never features reconcile --profile rust-dev \
  --report build/verify/generate-book-tests.json --report build/verify/generate-book-tests.json \
  --replay --target-dir /driver/build/preflight-target --rust-limits contracts/source-limits.json --format json
```

The original [sealed comparison](scorecard-baseline.json) comes from
the driver on main. Its fingerprint is
`889b2e15670301d9be02a6ca8e62a92abf4c86fc23c5647241e6ce6b33c29a24`.
It has no per-profile compiler inventory. To isolate that failure,
use the same fresh package report.

```sh
contracts --container never scorecard --verify build/verify/generate-book-tests.json \
  --baseline contracts/scorecard-baseline.json --fail-on-regression --format json
```

The CLI exits with code 2 and reports `missing Rust baseline profiles`
before replaying the report. This diagnostic cannot establish a
regression result or measure a budget. A complete comparison must be
independently reviewed.

## Replaying the scorecard

In a single checkout use the reports generated under `build/verify`.
The workflow downloads the same reports under `build/reports`. It uses
a new proof cache for the measured clean pass in each profile and checks
the unchanged warm pass against it. The measured warm limit is 60 seconds.
Initial shard timings are diagnostic. They can include reused proofs.

```sh
contracts --container never scorecard \
  --verify build/verify/workspace-rust-dev.json --verify build/verify/workspace-rust-release.json \
  --dep-verify build/verify/dep-scylla-cql.json --dep-verify build/verify/dep-scylla-core.json \
  --dep-verify build/verify/dep-rustls.json --dep-verify build/verify/dep-cql-opt.json \
  --matrix build/verify/exec-scylla-cql-core.json --matrix build/verify/exec-scylla-cql.json \
  --matrix build/verify/exec-scylla.json --matrix build/verify/exec-scylla-proxy.json \
  --matrix build/verify/exec-scylla-ccm-bridge.json \
  --rust-target-dir /driver/build/cargo-target --rust-cache-report build/verify/cache-replay.json \
  --rust-limits contracts/source-limits.json --require-rust-budgets \
  --baseline contracts/scorecard-baseline.json --fail-on-regression \
  --format json --output build/verify/scorecard.json > /dev/null
```

The existing progress expectations include at least 1,079
unconditional proofs per profile and 127 conditional protocol proofs.

Keep the [previous measurements](https://github.com/dkropachev/scylla-rust-driver/blob/a6fdbbd3c3da09786240373881352ac0046663e6/contracts/README.md#historical-verification-status)
separate from current evidence. The earlier [comparison in the working series](https://github.com/dkropachev/scylla-rust-driver/issues/106)
credited 14 imported dependencies. Its four groups request 13 different
dependencies. The parent package's `benchmark` target belongs in the
source inventory. Only the dependencies explicitly extracted by the
compiler count as imports. A new comparison requires live replay and
`--compact-rust-baseline --format json` in place of the baseline,
budget and limit options. Preserve the previous sealed comparison. Never
edit a measurement to admit a build.

A direct object proof in `scylla-cql-core` covers an emitted operation.
The compiler may inline that operation elsewhere. The candidate count
measures potential matches. Linked executable preservation, functional
correctness, progress, specification adequacy and safety have separate
obligations in each profile.
