# What a checked source theorem says about a running driver

Set the [verifier environment](../README.md#running-generic-source-linked-verification) before running the commands below.

[Issue #219](https://github.com/dkropachev/cpp-contracts/issues/219) asks
whether the selected Rust proofs survive arbitrary compiler, library and
runtime behavior. They do not. The theorem concerns executions admitted
by its semantics and premises. A component outside that contract can
change what a caller sees while the original theorem stays true.

The registry records two separate obligations. Each `Session` method needs
a source proof and carries the compiler translation premise through
`compiler/session-source`. The gate rejects an unconditional verdict for
any of these methods. The `ordinary_optimizing_rust_executable` target under
`compiler/ordinary-rust` still admits only `unsupported`. Source proofs
and selected M2 checks cannot certify an entire linked executable.

## Which caller can use a provider proof

[Driver #119](https://github.com/dkropachev/scylla-rust-driver/issues/119)
tracks the remaining obligations. A declaration in `extern_contract!`
records a premise for a call that crosses a compilation unit. In particular,
the [proxy](../../scylla-proxy/src/lib.rs), [driver](../../scylla/src/lib.rs)
and [protocol](../../scylla-cql/src/lib.rs) treat the two CQL libraries
as **workspace obligations**. The registry keeps
`generated/workspace-sibling-crate-abi` for callers whose proof still
depends on them. Only the selected implementation's proof can close a call.

Check the callee definition, provider, arguments and reachable cleanup
paths for each build. Follow instantiated drop glue through field drops
to the selected destructor. A callback needs the selected implementation
or a separate reviewed premise. Keep an unresolved site open if the
dependency has only been compiled separately, is missing from the current
build, or has different features, version, source or provider identity.
Repeat extraction after a change to any premise. The old dependency totals
do not certify the providers selected by the current build.

The [proxy callback requirements](callbacks.md#proxy-notifications) are
candidates for review. Neither those requirements nor the registry grants
approval. Reconstruct the lockfile as described in the [verification
instructions](../README.md). Run the generic CLI in the proof environment.

```sh
contracts boundaries validate --format json
contracts verify --manifest-path Cargo.toml --package scylla-proxy \
  --profile rust-dev --check-error-sources --json
contracts verify --manifest-path Cargo.toml --package scylla-proxy \
  --profile rust-release --check-error-sources --json
```

Inspect each target's `active_boundaries`, source and progress outcomes.
For [cross-crate verification](https://github.com/dkropachev/cpp-contracts/issues/782)
use the verifier with `--require-closed-calls` on a full workspace build.
Check the call site and provider in `rust_builds[].delegations[].sites`.
The package checks above cannot supply omitted sibling bodies. An open
call, unresolved destructor or unchecked dispatch still blocks closure.

## Three ways to break the inference

* **Compiler.** Take a valid frame and stream ID 1. A compiler that emits
  a store of zero for the low byte of this ID selects stream 0 instead.
  Nothing in the checked source or its proof has changed. Permitting
  arbitrary translations includes this one.
* **Library.** Keep the caller, package version, API and lockfile fixed.
  Replace the [stream encoder](../../scylla-cql/src/frame/mod.rs) with
  one using little endian. The same caller now sees `01 00` in place of
  `00 01`. The peer reads 256. The [adapter](https://github.com/dkropachev/cpp-contracts/blob/41ef4f5d83b1a04c7452207bf217bd48d70bc2f4/cpp_contracts/scylla/request_evidence.py)
  rejects the changed compiler path when it sees it. If a linker selects
  the replacement *after* verification, the original source check has no
  observation of that selection.
* **Runtime.** A live response future registers a waker and returns Pending.
  The driver publishes a reply and calls the waker. A faulty executor
  discards the notification. With no spurious poll or further input, this
  task stays asleep forever, even if every runnable task gets service.
  A diagnostic poll can retrieve the reply. The fault is between invocation
  and delivery, before scheduling. In the repoll relation, dropping only
  `delivery` admits a repeating `issued.waiting` state.

These examples refute the universal implication. They make no allegation
about a particular compiler or runtime release.

## What the historical proofs require

The [#136 baseline](https://github.com/dkropachev/cpp-contracts/issues/136)
covers selected ordinary Linux x86-64 dev paths with default features.
The [source gate](https://github.com/dkropachev/cpp-contracts/blob/41ef4f5d83b1a04c7452207bf217bd48d70bc2f4/cpp_contracts/scylla/async_evidence.py) checks correspondence separately
from temporal validity and reports the six top-level results as conditional.
It also checks the direct await as a supporting theorem. A runnable task
needs a scheduler, an issued wake needs delivery, and finite synchronous
work needs CPU time. Assume normal Rust execution, including valid
ownership and no unexpected panic, abort, poison or allocation failure.

| Source result | Checked dependency | Additional trusted behavior and environment |
| --- | --- | --- |
| [Capacity](../../scylla/src/network/connection.rs) | Outer and boxed reservation frames | Tokio FIFO permit, closure and cancellation semantics, receiver service or closure, wake delivery and scheduling. Allocation success is outside the result. |
| [Repoll](../../scylla/src/network/connection/stream_slots.rs) | Both frames and the waker handoff | Exclusive polling, context identity across clones, coherent registration and replacement, mutex handoff and eventual acquisition, wake delivery and scheduling. No peer progress premise. |
| [Response](../../scylla/src/network/connection.rs) | Both frames, waker and CQL header binding after submission | Repoll premises, permit transfer, byte and slice operations, atomics and locks, matching decoded input on the same generation or detected failure, and error forwarding by `try_collect` or guard destruction. |
| [Cancellation](stale-responses.md) | Outer and boxed drop paths and generation invariant | Structural drop, Arc lifetime, lock and atomic ordering, keyed collection updates, Tokio permit disposal and at most one matching response. Safety needs no fairness. Retirement adds late delivery or detected failure, lock and worker service and eventual final teardown if needed. |
| [Speculation](../../scylla/src/client/execution.rs) | Frame, repeated selection and finite speculative budget | Finite policy budget, terminating callbacks, FuturesUnordered membership and drop, fused timer semantics, valid iteration, pending registration, clock or attempt progress as applicable, delivery and scheduling. |
| [Timed runner](cooperative-deadlines.md) | Wrapper, runner and generator frames, reservation safety | ArcSwap snapshots, child-first Tokio timeout, representable deadline, timer service across registration races, scheduling, finite polls, callbacks, cancellation and cleanup. No matching response or eventual orphan retirement required for caller timeout. |
| [Direct await](cooperative-deadlines.md) | Same frames and safety, plus capacity, response, repoll and speculative progress | Finite plan and same-target retry grants, each request and auxiliary wait resolves under its stated service premises, and speculative timers progress when needed. A silent open peer can invalidate resolution. |

Use each project's verification receipts and [`contracts/boundaries.toml`](../boundaries.toml) for the exact premises, source bindings and active boundaries. The [verification instructions](../README.md#running-generic-source-linked-verification) identify the reports and both kernel logs. These records apply only to their selected inputs. Recheck changed inputs before reusing a conclusion.

### Baseline identities

The following identify the [driver revision](https://github.com/dkropachev/scylla-rust-driver/commit/92a398bd935d2c5048ae7e9bf0a100b57e528926)
and its [verifier](https://github.com/dkropachev/cpp-contracts/commit/2fe691cc5503740838c9bbe967e51bc2cd579804)
used for the merged source check. Rebuilds can produce different tool
digests. Compare the actual run's receipts.

* The extractor used Rust `nightly-2026-08-20`, rustc
  `f7d782a3be46d6bb4b9792fe69a61db389ba1769`, LLVM 23.1.0 and
  `mir_drops_elaborated_and_const_checked`. The extractor binary SHA-256
  was `72ff551f020846b4886e3c5d736315679ed20c261aba0982d1cf492fc175f301`.
  The [vendored annotation macro](../vendor/cpp-contracts-macros/REVISION)
  records its own revision.
* [baseline.lock](../baseline.lock) plus [experiment.patch](../experiment.patch)
  gives Cargo.lock SHA-256
  `be1b53a97ad82e5c859ebeba9be463cd0257008cc17a3d383f52c8496877268a`.
  It selects scylla 1.10.0, scylla-cql 3.0.0, Tokio 1.55.0, futures
  and futures-util 0.3.34, bytes 1.12.2, arc-swap 1.9.5 and tracing
  0.1.45. The lock lists registry checksums. For each selected crate
  the inventory's `toolchain.dependency_digests` records the imported
  compiler artifacts. The source receipt binds the body, build and
  dependencies separately. A Cargo check artifact cannot identify
  the library actually loaded into a running process.
* The [proof tool lock](https://github.com/dkropachev/cpp-contracts/blob/2fe691cc5503740838c9bbe967e51bc2cd579804/environment/toolchain.lock.json)
  selects Rattle and AnTT `3237c1496bb7566637d2bacf51c67d8c984d4e56`
  with build toolchain `nightly-2026-08-15`. In the baseline transfer
  reports, `binding.tools.binaries` gives SHA-256
  `bf77df32ea4973bac416973b07b16747d2165f6d7b38dcd8ae92cf143e071a2e`
  for `antt` and
  `6db1113308bc074a14faa4c76b09117190e138f28c86223f8a1f6a72a5c7c891`
  for `antt-core`. Both `new` and `proved` check the transfers.

## What would justify an artifact claim

For an exact loaded executable, require every admitted target execution
to correspond to an admitted source execution with the same observable
results, errors and effects. For progress, rule out infinite invisible
target work and show that target service guarantees imply the source
fairness premises. Then the corresponding source theorem applies to that
execution. This conclusion remains conditional on every undischarged
provider and environment assumption.

| Current trust | Evidence that could reduce it |
| --- | --- |
| Cargo selection, macro expansion, rustc, MIR extraction, Python adapters and correspondence checks | Independently check the selected definitions and prove the source-to-model relation. Prove preservation through [source to MIR](https://github.com/dkropachev/cpp-contracts/issues/193), [MIR optimization](https://github.com/dkropachev/cpp-contracts/issues/197), [LLVM](https://github.com/dkropachev/cpp-contracts/issues/201), [machine code](https://github.com/dkropachev/cpp-contracts/issues/203) and [memory order, suspension and drop](https://github.com/dkropachev/cpp-contracts/issues/205). |
| External Rust and native libraries, allocator, runtime and policies | Verify each provider against the exact contract used above. Include unsafe boundaries, wake delivery, timer service, cleanup and explicit scheduler premises. Otherwise retain the contract as a condition. |
| Linker, startup, loader and replacements | [#209](https://github.com/dkropachev/cpp-contracts/issues/209) needs a checked map from every reachable call and relocation to its loaded implementation, ABI and provider proof, including possible dynamic and indirect targets. Reject changes outside the checked set. |
| Extrapolation from a single build | [#210](https://github.com/dkropachev/cpp-contracts/issues/210) needs the complete chain for each operation, profile, feature selection and artifact, or a checked equivalence preserving all premises. |
| Proof generator, elaborator, checker binaries and native `nat` extension | Independently reconstruct the intended statement and replay proofs. Verify the checker and its compilation or use a smaller independently checked kernel. Agreement of two kernels leaves shared inputs and native operations to justify. |
| Host and target OS, clocks, CPU, memory and devices | Verify system interfaces against stated machine and fault models. The actual hardware must still implement the model, and the environment must supply any promised resources, scheduling and peer behavior. |

Missing translations and unchecked providers are engineering gaps. The
fundamental limit is quantifying over implementations allowed to violate
the premises themselves. Until the chain exists, report the last checked
source boundary and leave executable preservation open.

## Replay both counterexamples

From a clean experiment checkout, set `VERIFIER` to a checkout of
[the pinned revision](../verifier.rev) with the extractor's nightly,
rustc-dev, llvm-tools-preview and rust-src installed.

```sh
cp contracts/baseline.lock Cargo.lock
git apply contracts/experiment.patch
python3 "$ADAPTERS/test_trust.py" -v
cargo +1.98.1 test --locked -p scylla --lib runtime_trust
cargo +nightly-2026-08-20 miri test --locked -p scylla --lib runtime_trust
```

The [Python tests](https://github.com/dkropachev/cpp-contracts/blob/41ef4f5d83b1a04c7452207bf217bd48d70bc2f4/cpp_contracts/scylla/test_trust.py) compile an unchanged consumer twice
in a temporary checkout and check the selected CQL implementation each
time. They also extract the ordinary driver and replay the repoll graph
with and without delivery. The [Rust test](../../scylla/src/network/connection/stream_slots/tests/runtime_trust.rs)
exercises the real stream reservation, registration, response publication
and repoll with a one-task executor. These finite runs support the
counterexamples. They add no new compiler or kernel theorem.
