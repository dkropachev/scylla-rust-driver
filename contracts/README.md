# Rust driver contract experiment

## Run the contracts

Use [the CI replay instructions](CI.md#local-replay) for the complete
worker commands. The stable Rust CLI in the pinned verifier reads
[`contracts.toml`](../contracts.toml) and checks the
[boundary registry](boundaries.toml). Use `contracts scylla run` for
collection and `contracts scylla gate` to join the receipts.
The gate and runtime job need no Python. Source, executable and
incremental proof generation still use the verifier's Python engines.

### Individual proof adapters

The narrower commands below exercise individual proof engines for
development. Run them from the driver root. Use the pinned image when a
command needs proof tools. Set `VERIFIER` to the verifier checkout
(`/workspace` inside the image), then set the adapter environment once.

```sh
export SCYLLA_DRIVER="$PWD"
export PYTHONPATH="$VERIFIER"
export CONTRACTS_SCYLLA="$VERIFIER/rust/target/release/contracts"
export ADAPTERS="$VERIFIER/cpp_contracts/scylla"
```

The CLI sets these paths for CI jobs. The fork contains the Rust test
fixtures, declarations and AnTT inputs. The verifier revision selects
the commands and their proof adapters together.

## Unmodified baseline

The fork's previous main was `44b5159fa61dba0912cfc2f60cecf78b0d75bd28`.
Upstream main was `66dfe00aed579b8e04ae7e34f858cfa88cdbfda2`.
The fork had zero unique commits and was 2,698 commits behind.
A single atomic, non-forced push fast-forwarded the fork's main and created
`experiments/cpp-contracts` at that upstream commit. All four other fork
branch tips were unchanged. Upstream is read-only.

Repeat the baseline from the experiment checkout with a new worktree.
Use x86_64 Linux, Rust 1.98.1 (stable for this run), Rust 1.96.0 (MSRV),
cargo-nextest 0.9.137 and Compose. The saved Cargo dependency resolution
has SHA-256 `eb8f1630dde022e2bd37f59656d5b448dde4a8cff6bcd2dc6161f6a210a15238`.

```sh
git merge-base --is-ancestor 44b5159fa61dba0912cfc2f60cecf78b0d75bd28 66dfe00aed579b8e04ae7e34f858cfa88cdbfda2
git worktree add --detach ../driver-baseline 66dfe00aed579b8e04ae7e34f858cfa88cdbfda2
cp contracts/baseline.lock ../driver-baseline/Cargo.lock
cd ../driver-baseline
export CARGO_BUILD_JOBS=4 CARGO_PROFILE_DEV_DEBUG=0
cargo +1.98.1 build --locked -p scylla -p scylla-cql -p scylla-cql-core
cargo +1.96.0 build --locked -p scylla -p scylla-cql -p scylla-cql-core --target-dir target/msrv
cargo +1.98.1 nextest run --locked --all-features -E 'not binary_id(scylla::integration)'
docker compose -p driver107 -f test/cluster/docker-compose.yml up -d --wait
cargo +1.98.1 nextest run --locked --all-features --no-fail-fast -j 6 -E 'binary_id(scylla::integration)'
docker compose -p driver107 -f test/cluster/docker-compose.yml down
```

Both builds passed. All 705 unit tests and 169 selected integration tests
passed with ScyllaDB 2026.4.1 on three nodes. The default profile excludes
30 CCM tests, which require separate cluster management. No nightly compiler,
annotation dependency or proof tooling was used for those checks.

On this host rootless Podman 5.7.0 and Compose 5.3.1 split the CQL query
in the healthcheck into separate arguments. While Compose waited, the
following local override preserved the original query. Prefix the integration
test command with `podman unshare --rootless-netns` to access the bridge.

```sh
for i in 3 2 1; do
    podman update --health-cmd="cqlsh 172.42.0.$((i+1)) -e \"SELECT * FROM system.local WHERE key='local'\"" "driver107-scylla$i-1"
done
```

## Executable linkage

[Loaded request evidence](LINKAGE.md) covers one static CQL token exchange
and checks provider selection in a separate dynamic Session executable.

## Public operations

[Executable coverage](EXECUTABLE_MATRIX.md) maps the public inventories to
linked Session clients and checks a public predicate at its loaded entry.

[Public driver contracts](PUBLIC_API.md) maps the dev and release inventories
to operation laws, effect frames, cancellation and cleanup obligations. It
includes the independent compiler replay, caller model and mutation checks.

[Public request completion](COMPLETION.md) covers admission through return,
including cache wrappers, first pages, response side effects and caller drop.

[Session shutdown](SESSION.md) follows admission through cancellation and
drain, forced worker teardown, public pager ownership and final drop.

[Prepared statements](PREPARED.md) covers keyspace changes, concurrent
cache misses, binding order, metadata snapshots and UNPREPARED recovery.
[Connection ordering](KEYSPACE.md) covers PREPARE and driver-issued USE
through response, cancellation or teardown.

[Query execution](QUERY.md) connects bound values and batch order to
message fields, winning responses, local errors and lost replies.

[Automatic paging](PAGING.md) follows opaque tokens, buffered pages,
row order, fetch errors and worker cancellation through the Session pager.

## Compiler inventory

Build `contracts-cli` and the separate compiler helper as described in [CI.md](CI.md).
Install its pinned nightly and compiler components as described in
`docs/rust-extractor.md`. Set `VERIFIER` to the absolute verifier checkout path.
Run from the experiment root with a fresh output path.

```sh
mkdir -p build
"$CONTRACTS_SCYLLA" scylla collect build/inventory --rustc-wrapper "$VERIFIER/rust/driver/target/debug/cpp-contracts-rustc-driver"
```

The Rust collector keeps the source receipts, dependency graph and
coroutine dispatch mappings used in request replay. Each extraction has
a fresh nonce. Compare the profile fingerprints and units across runs.
The raw extraction digest includes the nonce. Collection alone leaves
scalar translation and contract type checking unexamined.

The initial default-feature dev inventories were generated twice with
nightly-2026-08-20 on the unmodified baseline. Both runs matched byte for
byte per package. The 31 production targets in the [Rust inventory](https://github.com/dkropachev/cpp-contracts/blob/41ef4f5d83b1a04c7452207bf217bd48d70bc2f4/rust/crates/contracts-scylla/src/inventory.rs) each resolved
to one definition. The report records their identities and blockers in
`backlog.json`. Each package's `inventory.json` retains all rows and compiler
arguments. Release and other feature combinations remain unexamined.

| Package | Definitions | Supported bodies | Unsupported bodies | Pending annotations |
| --- | ---: | ---: | ---: | ---: |
| scylla | 1,884 | 0 | 1,884 | 1,884 |
| scylla-cql | 252 | 0 | 252 | 252 |
| scylla-cql-core | 1,185 | 0 | 1,185 | 1,185 |

Seven bodies lowered to scalar MIR but their signatures fell outside the
supported proof boundary. Annotation status is independent of body support.

## Scalar safety suite

The production sharder calls `bias_token` after casting the token to `u64`.
The proof concerns adding the sign bit modulo 2^64. The signed cast, shift
and widened product are separate obligations. The configuration reporter
calls `positive_timeout` on the saturated millisecond count. Its proof covers
the floor at one. Conversion from `Duration` and saturation are outside that
helper. Differential tests check the original expressions at both call sites.

Run in a clean experiment checkout in the pinned proof image with the driver
mounted at `/driver`, its `build/` directory writable and the built verifier
at `/workspace`. Supply the pinned Rust sysroot and Cargo dependencies as
for the downstream Rust example. Use a new output directory for each run.

```sh
python3 "$ADAPTERS/scalars.py" /driver/build/scalars --verifier /workspace
```

The script enables `scylla_contract_mutations` only for proof extraction.
One mutant adds the wrong high bit and the other drops the floor at one.
Both use the corresponding production contract and a zero witness. The
suite requires full correspondence for all four definitions, checked
positive theorems and checked counterexamples. A failed proof alone is
insufficient. The safety suite leaves asynchronous progress open.

### Preservation through Linux x86-64 object code

Run the following commands under the same mounts in the pinned image.
They also run after the public operation and CQL checks in source and full CI.

```sh
cd /driver
export CPP_CONTRACTS_DRIVER_TARGET_DIR=/driver/build/proof-driver PYTHONPATH=/workspace
python3 "$ADAPTERS/scalar_preservation.py" build/check/source-object --verifier /workspace
python3 "$ADAPTERS/test_scalar_preservation.py"
```

The first command uses real dev and release Cargo builds. It requires the
same production definitions, unsigned 64-bit contracts and successful
replay through both AnTT kernels. The reports include typed source,
drop-elaborated MIR, the optimized `instance_mir` query, codegen partitions,
settings, emitted LLVM bodies, selected SSA intervals, object bytes,
relocations and proofs. Both
helpers have standalone LLVM definitions in dev. The release proof keeps
production inlining and local ThinLTO enabled.

* The release token bias reaches the shift in
  `routing::locator::with_computed_shard`. Check the actual inlined addition
  against both its input MIR and the source for every input bit pattern.
  The optimized LLVM uses XOR. The gate checks the original transfer,
  six additional copies in two generic `choose` instantiations and five
  more in the two replica iterators. Each copy must use the expected
  live input and hand off the verified value to its shift.
* Five timeout scopes in four `DriverConfigReporter` methods reach the
  connection, control plane, request defaults and exponential reconnection
  reports. Check each dynamic input and the edge specialized for
  `u64::MAX`. Both paths must deliver the same local to the same join. The
  normal continuation must carry it unchanged to the reviewed report field.
  In LLVM the four methods inline further into `report`. The proof checks
  the emitted comparisons and both selects, including the saturated arm
  that masks a speculative narrowing. The gate binds each actual store
  operand to its reviewed stack destination, following matching value
  and destination phi edges when necessary.

The second command mutates compiler observations while retaining the
source and contracts. It checks the original dev mutations, wrong inlined
constants, a misfolded timeout, a missing site, a bypass redirected to
itself and a lost consumer operand. LLVM controls change a wrapping flag,
a bias copy, the saturated result, a comparison, a truncation promise,
the copy inventory and a report field offset. Machine controls change
the dev conditional branch, inlined XOR masks, register copies, a timeout
conditional move, a caller store and both spill addresses. Source and
full CI both run these checks.

The machine check reads each rustc archive twice, using the same codegen
units as the LLVM proof. It covers both standalone dev functions under
the System V integer ABI. In release, `scalar_machine.py` names the
function-relative byte intervals and live locations for all 12 token
inputs and five timeout values. The iterators share machine tails. The
gate checks both possible producers of the hoisted mask on each chained
`choose` path. The plain `choose` and iterator paths transfer the mask
through a checked register copy before the token arrives at the XOR.
Two interleaved caller stores must retain their exact offsets and values.
One timeout is split across report construction. Its floor and saturation
mask must survive the gap in aligned private spills at `rsp+256` and
`rsp+264`, respectively.
The verifier decodes every selected interval and compares its execution
with the corresponding LLVM transfer for all admitted values. A changed
register map, missing site or overlapping relocation fails the gate.

The theorem covers transfers from the observed scalar inputs to the live
outputs in the selected scopes. It trusts rustc's type checks, partition
and source-scope attribution, the LLVM inline identities, typed adapters
and core arithmetic. At every release interval, caller-supplied token bits,
shift-count byte, seconds and subsecond word must be defined and free of
poison. The mask bounds an already defined byte. The proof does not establish
these facts about caller loads or return values. The release object
theorems assume the reviewed instruction boundaries and register inputs,
including high and low halves after the timeout scale. They end at the
result register. They assume private scratch locations and preserved
live values between separate ranges. Caller execution, serialization,
downstream instantiations and final linkage remain outside the proof.
See the verifier's `docs/rust-llvm.md` and `docs/rust-machine.md`
at `contracts/verifier.rev`.

## Cluster metadata

[Metadata snapshots and schema agreement](METADATA.md) covers retained
routing views, overlapping full and partial updates, refresh responses,
observed schema versions and convergence before a deadline.

## Routing arithmetic

[Partition placement](PLACEMENT.md) follows the encoded key through
token and shard calculation, replica selection and default plan exhaustion.
It distinguishes arbitrary input invariants, concrete snapshot results,
production checks and their remaining assumptions.

Run the second suite with the same image and mounts.

```sh
python3 "$ADAPTERS/scalars.py" /driver/build/routing --verifier /workspace --suite routing
```

For every positive shard count, `route_port` must return the port remainder,
and `scale_token` must return the mathematical product divided by 2^64,
rounded down. Both results must be strictly less than the shard count.
The production callers supply the count from `NonZeroU16`. The port range
calculation uses the same remainder helper as `shard_of_source_port`.
The negative cases substitute division for remainder and shift by 63 bits.

The `ranges` suite checks both public methods, `Sharder::shard_of` and
`Sharder::shard_of_source_port`. The receiver supplies a positive count
through the compiler-recognized NonZero field. The token contract treats
the signed value as an unsigned bit pattern, biases the sign bit and scales
the shifted value. The port contract checks the remainder and shard bound.
The suite also checks the least candidate port and the inclusive upper bound.

```sh
python3 "$ADAPTERS/scalars.py" /driver/build/ranges --verifier /workspace --suite ranges
```

The token calculation requires `msb_ignore < 64`. The constructor and
server options parser do not enforce that assumption. A mutation shifts by
64 at the boundary. Another adds one to the public port result.
The candidate theorem states that the first matching
port is in the half-open interval from the range start to that start plus
the shard count. Arithmetic stays wide until the inclusive end check.
The mutations skip a valid start or truncate the candidate too early.
Differential tests compare the original checked offset against the actual
range method for every allowed start and representative counts, shards and ends.
The bounded job also checks the range method's exact calls, the
identity of both endpoints and that the original wide candidate is tested
before narrowing. The random draw and iterator remain outside these proofs.

## CQL zig-zag conversion

```sh
python3 "$ADAPTERS/scalars.py" /driver/build/zigzag --verifier /workspace --suite zigzag
```

The contracts on the two production functions specify their mathematical
values using parity and sign. The encoder maps nonnegative inputs to twice
the input and negative inputs to twice the magnitude minus one. The decoder
halves even inputs and maps each odd input to minus one minus its integer
half. The mutants use an incorrect sign shift and drop the decoder negation.
The witnesses are the minimum signed 64-bit integer and the unsigned value 1.

The `roundtrip` suite composes the production functions in both orders.
The test-only callers quantify over all signed and unsigned 64-bit inputs.
Each mutation corrupts the intermediate sign bit and uses zero as a witness.
The verifier must check both production leaves again in the same run.

```sh
python3 "$ADAPTERS/scalars.py" /driver/build/roundtrip --verifier /workspace --suite roundtrip
```

Run `cargo +stable test -p scylla-cql-core --lib frame::types` for boundary
round trips, truncated VInts, suffix preservation and length sentinels.
The suite covers the scalar conversions. Tests on buffers do not establish
formal properties of VInt encoding or raw value consumption.

## Retry limits and timeout eligibility

```sh
python3 "$ADAPTERS/scalars.py" /driver/build/retry --verifier /workspace --suite retry
```

Every error is classified before `DefaultRetrySession::take_retry` chooses
the retry target. The contract specifies no retry for serial consistency,
the Next or Same target for eligible cases, and each final flag in terms
of its own entry state and error class. The compiler records the five
candidate tags and three target tags in the proof receipt.
The read and write helpers specify the response threshold, data presence,
idempotency and batch-log requirements. The negative cases allow a second
retry, reject a read with exactly enough responses or skip idempotency.

The production test `limited_retry_decisions_preserve_independent_session_state`
checks all eight initial flag combinations, both serial consistencies,
ordinary consistency and both idempotency settings. It checks decisions,
all flags and an independent session after each error, including after
reset. The contract on `DefaultRetrySession::reset` itself checks all
three final fields for every initial state. The mutation preserves a used
write-timeout flag. The [policy and consistency checks](CONSISTENCY.md)
trace full error payloads into candidates, policy state and subsequent
attempts for queries, prepared statements, batches and automatic pages.

## Stable annotation dependency

The experiment uses the stable proc-macro crate in
`contracts/vendor/cpp-contracts-macros`. Only formatting and trailing whitespace differ.
Its source revision in
`dkropachev/cpp-contracts` is recorded in `REVISION`. This keeps the
experimental clauses available without a published crate or a nightly
toolchain. No verifier or proof checker is linked into the driver.
To compare the vendored files with the corresponding local verifier revision,
set `VERIFIER` to its checkout and run the following commands at the driver root.

```sh
vendor=contracts/vendor/cpp-contracts-macros
rev=$(cat "$vendor/REVISION")
git -C "$VERIFIER" show "${rev}:rust/contracts-macros/Cargo.toml" | cmp - "$vendor/Cargo.toml"
git -C "$VERIFIER" show "${rev}:rust/contracts-macros/src/lib.rs" | rustfmt +stable --edition 2021 --style-edition 2024 --emit stdout | cmp - "$vendor/src/lib.rs"
git -C "$VERIFIER" show "${rev}:LICENSE" | sed '${/^$/d;}' | cmp - "$vendor/LICENSE"
```

## Stream bitmap

```sh
python3 "$ADAPTERS/scalars.py" /driver/build/streams --verifier /workspace --suite streams
```

The claim and release contracts specify the observed word and the update at
one atomic operation. The winner test examines the word returned by the
claim. A duplicate allocation, a relaxed claim and a release that sets
bits each have a negative case. The order check compares compiler-resolved
orderings. The proofs leave cross-thread synchronization, slot locking,
selection of a single bit and the lifetime of the allocated stream open.

`cargo +stable test --locked -p scylla --lib stream_slots` exercises every
bit position, duplicate claims, release and reallocation, real response
delivery, cancellation and shutdown. The race test can also run under Miri.

## Conditional progress models

```sh
python3 "$ADAPTERS/progress.py" /driver/build/progress --verifier /workspace
```

The six statements in `Progress.antt` quantify over traces indexed by
natural time. Each eventuality has a finite witness with no common upper
bound. The progress model checker elaborates in a fresh directory and checks
the named positive and negative theorems with both kernels. The report
includes each premise and a separate Rust correspondence field. The file
hashes detect changes to the relevant implementation. They do not establish
that implementation events satisfy the predicates in the model.

* Submission needs a reserved slot or closure, notification, eventual
  polling and the reserve future's poll rule.
* A submitted live request needs a matching response or detected failure,
  eventual access to its slot and publication under that lock.
* Shutdown racing a live registration uses both possible fence orders
  and both lock orders. This needs a common fence order, visibility of
  the earlier publication, lock handoff and publication of the error.
* A resolved pending registration needs a wake, delivery and a fair poll.
* An orphan needs either a late response and access to the tracker or
  eventual destruction of the connection. Shutdown alone does not release it.
* Speculation uses twice the remaining retry count plus outstanding attempts
  as a natural rank. Starting another attempt reduces the rank by one.
  Settling an attempt also reduces it by one. The proof requires productive
  timers or completions, fair branch selection and the stated transition rules.

The negative scenarios use infinite constant traces. They cover a full
queue, a silent peer, an undetected failure, missed publication, a lost wake, a starved task,
lock starvation, a retained connection, a frozen timer and a pending attempt.
These statements remain conditional model results. The separate source
gate below uses its own transfer theorems and progress premises.

## Rust async evidence

Both verification scopes run the ordinary dev build before enabling the
negative scalar fixtures. Each adapter checks selected driver paths,
derives the Rust transition system, and calls the verifier to check its
projection, fairness and temporal conclusion. A model verdict, source
location match or isolated transfer cannot satisfy the source gate.
The checks require the actual adapter results, supporting lemmas and
both AnTT kernels. The source adapter, pinned rustc and its MIR extraction,
AnTT elaborator, kernels and native extensions are trusted. These results
are conditional on the listed library and environment contracts. They
cover selected normal Rust executions and cleanup. The separate
[stream object check](STREAM_MACHINE.md) follows a direct submission
through response polling and destruction in the dev build. Other async
paths still need executable preservation checks.

* Capacity, response and repoll have separate proofs. Submission includes
  the stream encoding in the ordinary `scylla-cql` build. Response and
  repoll also depend on waker registration and shutdown.
* Cancellation checks both generation safety and eventual retirement.
  Channel closure alone does not retire an orphan. The separate
  [lifetime check](cancellation_refinement.md#individual-orphan-lifetime)
  covers a silent peer when a per-connection limit is enabled.
* Speculation combines a productive selection proof with induction over
  arbitrary finite work. The frozen-clock and stuck-attempt examples
  retain the workload at the start of the stall.
* [Execution profiles and observers](OBSERVERS.md) cover selection,
  remapping, per-attempt history and metrics, tracing and conditional
  result preservation with both metrics feature configurations.
* [Optional session limits](EXECUTION_LIMITS.md) share retry credit across
  fibers and automatic repreparation. They cover one outer duration per
  request or page and propagate orphan age to the connection monitor.
* The timed and untimed unpaged runner proofs have different premises.
  A silent peer can coexist with a timed caller returning RequestTimeout.
  The timer and scheduling assumptions give no wall-clock bound.
  A dropped attempt can still own an orphan reservation. The untimed
  theorem requires a matching response or detected failure or teardown.

Read `summary.md` or `summary.json` under `async_progress` for identities,
goals, outcomes, costs, supporting proofs and per-theorem premises.
The `async/` directories contain the complete relations in `spec.json`,
generated AnTT sources, tool and driver evidence in `report.json`,
and kernel logs. In the speculation directory, `selection/` covers one
selection and `rank/` checks the induction and negative scenarios with
both kernels. `speculation.json` records the composition. The inventory
and pinned revisions identify the compiler inputs.

To check a retained artifact, mount its `async/` directory read-only at
`/prior/async` and repeat the bounded job in the pinned image on the same
clean revisions with the same dependency artifacts.

```sh
python3 "$ADAPTERS/check.py" /driver/build/recheck --verifier /workspace --replay-async /prior/async
```

The job regenerates every proof in a new directory and compares retained
projects, receipts and kernel logs. Output paths and elaborator timings
can differ. Missing or weaker evidence, changed premises, different MIR,
dependencies, build configuration or proof tools invalidate the run.
Full verification repeats extraction and all async proofs with an empty
proof cache. The scalar benchmark below measures incremental reuse
separately. Async verdicts always require fresh evidence.

## Measuring verification and annotation costs

Run in the pinned image with stable Rust available and the same Cargo lockfile.

```sh
"$CONTRACTS_SCYLLA" scylla run benchmark --verifier "$VERIFIER" --run-id measurement-1
```

Each phase runs in a fresh process. The benchmark clones the local revision
under the output directory and edits only that copy. It checks all annotated
production functions in `scylla` without mutation cfg. It requires complete
warm reuse and invalidation of both token bias and its caller after a literal
edit. A reference pass runs again on the edited tree with an empty store.
It must agree on every input, selected verdict, evidence stage and assumption.
The report lists every additional recheck, including source span changes.
The peak is the largest single-process RSS measured for the phase. It does
not sum simultaneous child processes. The benchmark always checks both source kernels and the Rattle path.

The final four measurements alternate stable `cargo check` runs with the
attributes present, removed, removed and present. All use the same warmed
dependencies and force a rebuild of the driver crate. The proc macro stays
in the dependency graph. These observations measure the marginal compilation
cost of applying the annotations. The separate [routing benchmark](routing_cost.rs)
builds two release examples in that disposable clone and checks identical
checksums across twelve alternating samples of twenty million calls to
`Sharder::shard_of`. The signed median delta compares the annotated binary
with the stripped copy. The samples measure a local arithmetic loop.
They do not bound request latency or predict cluster performance.

## Borrowed byte cursor

```sh
python3 "$ADAPTERS/scalars.py" /driver/build/cursor --verifier /workspace --suite cursor
```

The production `read_raw_bytes` contract checks success exactly when the
count fits and the remaining cursor length on both outcomes. The verifier
tracks the returned prefix and the suffix assigned to the cursor through
the original `split_at` call. The mutation returns the prefix but forgets
to advance the cursor. Reading one of two available bytes exposes it.
The existing boundary test also checks pointer identity and error fields.

## Bounded and scheduled verification

The [fork workflow](../.github/workflows/contracts.yml) accepts a bounded
source selection on pull requests to `experiments/cpp-contracts`. The
[driver coverage gate](CI.md) describes the scheduled and manual selections,
budgets, report fields, current coverage gaps and exact local replay commands.
A successful CI job covers its stated selection. Complete driver verification
remains blocked on missing proofs, unexamined configurations and independent
replay across all reachable operations.

To run only the selected scalar and progress checks in the prepared proof
image, use a fresh output directory under `/driver/build`.

```sh
python3 "$ADAPTERS/check.py" /driver/build/check --verifier /workspace
python3 "$ADAPTERS/check.py" /driver/build/full --verifier /workspace --scope full
```

The job writes `summary.md` and `summary.json` before checking the suites
and after each package. Partial reports list unfinished suites. The full
job checks each selected MIR verdict, including the negative cases, and
links to the retained receipts for the selected package and definition.
Negative controls include a swapped null and unset mapping, rejection of
exactly enough bytes, a narrowed product, a missing serial guard and a
write to the wrong session flag.

The combined `summary.json` records all inventory targets, per-case kernel
results, negative witnesses and separate progress claims. A passing positive
case in this bounded job has a checked source contract and an overall
`unproved` outcome because Rattle did not run. Only the full safety suite
can return `proved`. The progress checker reports conditional models
separately and never upgrades a Rust safety verdict.

The `streams` suite also checks the cancellation decision used in
`AllocatedStream::drop`. Only a waiting slot needs orphan tracking. The
negative case selects a ready slot and would release the reservation
prematurely on tag 1. The proof observes the discriminant under the
existing shared borrow. The subsequent tracker mutation and lock release
still require their own correspondence checks.

## VInt wire format

The `vint` suite checks the production encoder's width for every possible
leading-zero count, including zero input and the nine-byte escape form.
The encoder and decoder share the checked flag calculation for zero to
eight continuation bytes. The decoder reads the suffix through
`read_raw_bytes`. The `vint-words` suite proves that packing and stripping
preserve every payload disjoint from its length bits, including a zero flag
word for the nine-byte escape. Mutations change the width, set the wrong
flags, keep the flags instead of the payload or lose a payload bit.
Unit tests cover all first-byte values and all shorter suffix lengths.
The bounded job matches the MIR for the signed wrappers, the unsigned
encoder and decoder and the one-byte reader. It checks the slice extent,
the offset and value of the first-byte write and the timing of the
big-endian snapshot. The job rejects wrong header width and reversed
byte order in altered compiler receipts.

The separate `wire.json` model partitions all unsigned values into 65
leading-zero classes. Each variable bit has a distinct symbol. It checks
that no flags overlap the payload, the first byte selects exactly the
encoded length and the restored bit vector equals the input. It also
checks decoding of all 256 possible first bytes, including noncanonical
forms. These results assume the observed scalar contracts, leading-bit
counts, big-endian byte operations and sufficient output capacity.
Neither the model nor the path checks prove external buffer behavior
or full Rust refinement.

The `consistency` suite checks the actual `Consistency::is_serial` method
used by `decide_should_retry` to supply the serial guard. Its tag is the wire
discriminant. Only 8 and 9 are serial. The mutation omits LocalSerial and
is rejected on code 9. Unit tests exercise all eleven consistency codes.

The `cursor` suite also checks the classification of all signed 32-bit
lengths used by `read_value`. The compiler receipt maps the unsigned
discriminants back to Bytes, Null, Unset and Invalid. The negative control
accepts -3 as unset. The bounded check links both checked bodies
to the ordinary build by compiler identity, source, IR and contract.
It checks both paths through `read_array`, the four-byte big-endian
conversion in `read_int`, and all six normal paths through `read_value`.
This includes forwarding short header and payload errors, returning the
two sentinels, preserving the invalid length and advancing only on the
data path after the header. Core calls such as `split_first_chunk`,
`from_be_bytes` and residual conversion remain symbolic. Unit tests check
the returned sentinel, error fields and suffix pointer.

## Stream event order

The bounded job also checks eleven event sequences on the normal MIR edges
of six production methods. This includes publication before the shutdown
fence, that fence before each scan lock, slot lookup and locking before
the allocation fence and closed read, and guard destruction before wake
or release. Each check records the graph digest, method identity and a
block path on failure. No matching final event is a failure too.
These checks concern control flow. They do not establish object identity,
poison handling, successful lock acquisition, visibility between threads,
or that every outstanding request eventually receives a wake.

The `speculation` suite checks that a timer consumes exactly one remaining
retry before starting another attempt. The negative case admits another
attempt at budget one without spending it. The bounded job also traces
the return value of this helper in the compiled `execute` coroutine. After
one initial push, each further push into FuturesUnordered requires its own
successful reservation. The check follows resume edges and revisits the
loop with the updated permission. On the first traversal the path check follows the policy's budget into
the mutable reservation call and the zero test, the original task set
through pushes and selection, and the fused timer through reset. It
also checks immediate return, ignored errors, setting the budget to
zero after plan exhaustion and both final emptiness tests. Calls remain
symbolic. [Repeated selection](speculation_refinement.md) and
[finite retry accounting](RETRY.md) check the closure, saved state,
termination and task counts under explicit runtime premises.

The bounded job also checks normal paths after the guarded take in
`StreamSlots::complete`. It binds the derived Free default, checks that
Free and Ready are restored intact on rejection, and requires the Waiting
case to publish Ready and wake the registered waker exactly once if present.
For Orphaned it checks that tracker removal precedes release and the slot
keeps the Free default. The report includes each observed block sequence,
including alternatives introduced by drop elaboration. A separate check
follows the original ID into lookup, removal and release, the response
into Ready, and the selected waker into wake. It also checks rejection
when the segment is absent. It leaves the indexing closure, contents of
the response payload and unwinding open.

The `stream-ids` suite checks the production conversion from a bitmap
coordinate to a stream id. For all 512 blocks and 64 offsets it proves
nonnegativity and exact recovery of the block and offset by the division
and remainder used on release. Both operations select the mask through
`stream_mask`. Negative cases use 63 as the stride and shift the wrong
bit. A differential test compares every legal id against the previous
trailing-zero calculation. The bounded job checks the first traversal of the bitmap and
shutdown loops separately from these scalar proofs. A failed claim must
feed the observed word back to the availability test, a full word must
advance the iterator, and a winning claim must use the same offset for the
mask and ID. The release path must divide the ID by 64 to select the
word and clear the complemented remainder mask. For shutdown it checks
that only Waiting changes, that Ready stores the failure and that a
registered waker is invoked after unlocking. These checks leave the
iterator and closure bodies, assertion safety and cross-thread visibility
open.

## Dispatch and ownership checks

The bounded job compares compiler identities and source, IR and contract
fingerprints of production cases across the ordinary and mutation builds.
It records three composition lemmas separately because they only exist in
the verification build. It also checks the following normal MIR paths.

- Retry dispatch enumerates each request and database error, each write
  type, idempotency tests and the received, required and data-present
  fields. It checks calls to the eligibility routines, the serial guard,
  the session update and the translation of each possible retry target.
  The external consistency method is matched by crate and path. The
  separate core-package extraction has a different Cargo crate identity.
- Polling takes the stream, restores the same value on Pending, and calls
  release on Ready. The inner poll stores or updates the context waker or
  takes a Ready response. The release path consumes the handle through
  forget and forwards its original owner and ID.
- Cancellation uses the same ID for the slot and orphan insertion, or
  writes Free before unlocking and releasing the ID.

These are structural checks with symbolic calls. Only returning paths
supply return guarantees. Poisoning, panics, memory visibility and
eventual wake delivery remain outside these checks. The bounded job also
alters copies of the MIR receipts to check that it rejects swapped read
counts, a lost waker update, an unrelated orphan ID on insertion, removal or release,
the wrong value passed to wake, a swapped claim test and a missing shutdown wake. These regression
tests are separate from the kernel-checked source mutations.

The request check covers both coroutines of `RouterHandle::send_request`.
It follows the boxed capacity wait, the inner channel reservation and the
response await from resume to repoll, Pending and cancellation. The job
records any unsupported coroutine shapes elsewhere in the package. It
checks the direct submission and abort call edges. It follows the immediate
permit to submission, the full-channel branch to the exact nested coroutine
with its captured request, and the queued permit to submission. Each normal
path must propagate the selected error or poll the resulting response.
These observations cover entry to return or suspension. This does not
prove channel or executor semantics, queue fairness or the correspondence
between Rust execution and the infinite progress traces.

## Conditional live control flow

Both jobs retain `awaits.json`. The checker follows the pin from each
lowered frame field into poll and checks normal cancellation drops.
It compares the normal calls, discriminant choices and outcomes of
promoted and generated MIR between poll boundaries. It checks eventual
Ready for both request futures, including arbitrarily many spurious
repolls. Each await has separate resolution, wake issuance, delivery
and scheduling premises. Dropping each premise produces a reachable
infinite starvation cycle. A successful response and an error both
count as Ready. The check assumes a live task, valid registration,
sticky resolution and normal termination of calls and destructors.

The selection future has a weaker goal of returning or reaching the
next selection after Ready. Each generated continuation must match an
origin-checked path. For every backedge the checker bounds the change
in `2 * retries + active + armed` over natural numbers. A launch spends
a retry and adds one task. A completed attempt removes one task. Plan
exhaustion can discard extra retries. A spent timer consumes its armed
bit and cannot fire again without a reset. These steps strictly decrease
the rank even for a spent timer. This argument requires the stated
FuturesUnordered, fused timer, branch selection and counter assumptions.
Their implementation and the full Rust correspondence to the separate
AnTT protocol theorems remain open.

## Slot layout and exhaustion

The ordinary dev profile records the two paths through `locate`, the
segment size passed to `get_or_init`, its nested initializer, the lookup
closure in `complete` and the segment scan in `fail_all`. The layout check
matches those graphs before checking every nonnegative i16 ID. Each ID
has a distinct in-bounds slot and matching bitmap position. Changing the
offset base to 63 or 65 breaks the mapping at ID 64. A missing final
bitmap word leaves ID 32704 without a bit. The negative checks change
copies of the ordinary compiler graphs.

The allocation check considers every possible full prefix of the bitmap
and every first zero in the next word. With no competing changes a non-full
word wins that bit. A full scan returns None. With concurrent releases
the mask can exclude IDs that have already become available. It supplies
no atomic snapshot. The stable exhaustion test
fills all 32768 slots and checks late responses at segment boundaries.

The submission check follows the allocated ID into the outgoing frame,
the permit and request into send, and the handle into the response future.
It checks the drop of both inputs when the allocation fails. The guard
check follows the lock result through unwrap and matches explicit and
implicit releases on normal paths and backedges. A wake requires all
these guards to have been dropped. Standard library iteration, atomic
linearization, mutex handoff and OnceLock semantics remain premises.

## Stream safety model

The bounded job retains `lifecycle.json` with the reachable per-ID state
space, transition relation, assumptions and shortest negative traces.
It separates the bitmap claim from installation, closure publication
from the scan, and retirement from clearing the bit. The model uses
the observed completion relation and requires the ownership and loop
checks to pass. The other transitions are protocol rules. The checker
explores until the reachable set stops growing. Exhausting its resource
budget is an unsupported result.

The model checks reservation and tracker consistency, unique ownership,
at-most-once acceptance and delivery, wake issuance and absence of a
waiter stranded after the scan. Counterexamples remove claim exclusion,
release an orphan early, omit tracker insertion, clear a bit twice, accept
a second response, lose a wake, signal an obsolete waker or miss the
close publication. The rules assume per-bit linearization, serialized
slot updates, publication visibility, no panic and no stale response from
a previous generation of the same ID. The closure does not establish
these premises, Rust refinement or eventual progress.

The same model permits arbitrary scheduler delays through a self-loop at
each state. A separate check quantifies over infinite paths. It checks
that a waiter resolves or is cancelled, a ready handle is polled or
cancelled, an orphan is released or torn down, and a retiring handle
clears its bit. Each claim states the weak fairness it needs for message
handling, shutdown, wake delivery, polling, teardown or the final atomic
clear. The model distinguishes the first registration from a replacement.
An issued wake reaches the runnable queue in a separate step. A poll or
cancellation can intervene before delivery. Removing
each fairness premise individually must produce a path to a violating
cycle that still honors the other premises. These witnesses are recorded
in `lifecycle.json`. This complements the kernel-checked progress theorems
and uses the same model-only scope.

## Progress bindings

For each model claim, `summary.json` records the ordinary compiler identities,
required internal calls, digests of relevant path checks, selected contract
receipts and theorem logs. Direct calls in promoted coroutines must match
the callee's compiler definition hash and path. A missing edge, failed
observation or mismatched production contract fails the binding. The report
keeps the binding check, the conditional kernel theorem and the unresolved
Rust correspondence separate. The driver and verifier revisions, profile,
inputs, model, claim and listed dependencies enter the binding fingerprint.

## Port selection

The ordinary MIR checks follow the shard guard, inclusive endpoints,
nonzero step, exact length and half-open random index range through
`draw_source_port_for_shard_from_range` and
`iter_source_ports_for_shard_from_range`. The former returns None for an
empty choice. Its public wrapper expects a port and panics if there is
none. The iterator returns an empty sequence. Invalid shards fail the
assertion in both methods. The two halves of the rotation use the same
pivot and cloned stepped range.

`Ports.antt` checks minimality, index bounds, remainder preservation,
strict increase, coverage and the disjoint rotation in natural numbers.
The premise for a nonempty sequence is that the first candidate is no
greater than the inclusive upper endpoint. Its length is one plus the
quotient of the remaining distance by the shard count. The two kernels
check each theorem separately. The model assumes the standard library
iterator behavior and a random index within the specified range. The
normal MIR paths and arithmetic model remain separate from the direct
production contracts. A stable test compares choices and rotations with
an independent filter of the original range, including singleton ranges
and port 65535.

## Cursor arithmetic

`Readers.antt` uses start offsets into an arbitrary byte sequence. It
checks successful and failed splits, signed length tags represented by
their 32-bit patterns, consumption on every exit from the value reader
and bounds on suffix indexing. A short payload preserves the input after
the consumed header. A short header preserves the whole input. The VInt
checks start with the number of extra bytes determined by the header.
The model also checks the identity of trailing bytes after either type
of value. Kernel receipts are in `readers/report.json`. The result assumes
the library split and decoding semantics and the observed dispatch.
The report distinguishes it from the checked contracts on the Rust
classifier and raw reader and the normal MIR path checks.

For a registration racing shutdown, `shutdown_publication` also checks the
two possible SC fence orders against both observations. It uses the slot
and loop checks for initialization and the segment scan. The conditional
model assumes that these operations publish and observe the same two
one-way locations, and that both misses impose opposite coherence
constraints on SC fence order. Weakening either fence to AcqRel in a
copy of the selected graph admits a joint miss. The model records both
counterexamples separately from the execution tests. This check leaves
the library implementation and cross-thread object identity unproved.

## Interference, callbacks and wait cycles

Run in a clean fork checkout using the verifier with
`cpp_contracts.rust_frontend.interference_proof` and the standard pinned
proof image mounts described above. Give the script a fresh directory.

```sh
python3 "$ADAPTERS/test_stream_interference.py" \
    /driver/build/interference --lock /workspace/environment/toolchain.lock.json
cargo +1.98.1 test --locked -p scylla --lib network::connection::stream_slots
```

The test binds 13 methods and helpers to the ordinary request evidence.
The bindings include all 32,768 stream IDs, the two publication sites,
direct submission, a full queue, response polling, concurrent completion,
cancellation and router teardown. Every acquisition of a slot must precede
any nested tracker acquisition. Each projected store or guard borrow
requires its live mutex. Unlock publishes to the next holder. A relaxed
bitmap load only suggests a candidate. The winning Acquire RMW reads the
release sequence following a reset. The two SC fences and the slot
handoff prevent both registration and the scan missing each other.

The proof assumes the transport and queue can make progress independently
of the selected tasks, including when the channel is full. Waker clones,
drops, wake, OnceLock initialization and logging must finish without
blocking on these resources or synchronously reentering the protocol.
The leaf summaries in `stream_interference.py` include iterator and
closure bodies and formatting before panic. They assume no additional
blocking or unguarded mutation. The verifier retains the waits and live
guards leading up to a panic, even on branches excluded by slot invariants.
The verifier checks for internal cycles under these contracts. Service
availability, callback implementations, poisoning, panic, unwind, scheduler
fairness, bounded contention and arbitrary user wakers remain outside
the result. Treat each access as an access to one selected slot. Different
slot IDs have independent storage and share the same lock order.

The script writes `controls.json` with a contended lock search and a
single-task search. It also checks a reentrant clone and recompiles two
mutations in a private source copy. In the first, cancellation holds the
slot after marking it orphaned and completion holds the tracker before
inspecting that slot. Each waits for the other. The second weakens the
registration fence, allowing two stale reads. The kernel logs, source
receipts, contract and normal path projections are under `stream/`.

### Reader progress

[Reader dispatch and failure publication](READER.md) traces partial reads,
event service and router termination to the live waiter continuations.

### Nested request progress

Run this check in the pinned image after preparing the experiment lockfile.

```sh
python3 "$ADAPTERS/nested_request.py" build/check/nested --lock /workspace/environment/toolchain.lock.json
```

The adapter follows the live `Connection::send_request` future from its first
poll. A serialization error can return locally. Otherwise the same serialized
request moves to the selected router. The adapter checks both permit paths,
enters their common submission continuation and propagates the router error
or passes the response to the parser. The result concerns eventual return,
including a local or connection error. Parsing and serialization have
separate functional obligations.

The compiler-derived capacity and response contracts supply the child
graphs. The proof covers queue saturation and receiver closure, an immediate
child result, reply publication racing registration, replacement of an old
waker and progress through the parent continuation. The stream interference
analysis supplies the wait graph. The task must stay live. All library,
transport, scheduling, CPU and lock progress premises remain explicit in
`report.json`. Each justice condition has an omitted-premise witness there.
In particular, finite synchronous bitmap work is a premise at this boundary.
A caller can otherwise lose claims indefinitely in the original allocator.
The
`poll3/response/finite-work` condition can be discharged for the bounded
allocator by replaying [#162](https://github.com/dkropachev/cpp-contracts/issues/162)
against the same source revision. Its step bound rules out the abstract
lost-race cycle given CPU service and terminating primitives. The result
gives no time bound or claim of successful allocation.

The in-process cases in `deadline_tests::nested` run the production connection
through a full channel. They replace the current task's waker, select a ready
branch while dropping its waiting sibling, and join a request observing
receiver closure. These cancellation scenarios are separate from the live
outer-call proof.

#### Replay against the default compiler builds

The [matrix job](CI.md) reruns the transfer in the cold and primed default
builds. To check just this comparison in the pinned image, use a fresh
output directory and the same checkout and build environment for both stages.

```sh
out=/driver/build/check
python3 "$ADAPTERS/build_matrix.py" "$out" empty
python3 "$ADAPTERS/build_matrix.py" "$out" primed
"$CONTRACTS_SCYLLA" scylla replay-controls
```

Each stage independently rebuilds the caller and router for the default
dev profile. The verifier checks the compiler, frontend binary, target,
profile flags, revision and workspace source digests against the selected
workspace build. Both deserialization modules use Cargo's crate directory
to preserve their README symlink paths in rustc's input list. The adapter
uses a fresh target outside the checkout so that generated dependency files
stay outside the workspace source set. Its path stays fixed because rustc
records absolute paths for generated files.

Each stage retains the model, transfer, kernel logs and nine starvation
cycles under `progress/send_request/`. The matrix summary keeps the
conditional result, premises, cycles and certificate digest. The controls
change a network premise and a compiler input digest and remove each kernel
log in turn. The proof supplies no release or feature-variant progress
claim, executable guarantee or whole-driver verdict.

## Bounded stream allocation

Both immediate and queued channel permits enter the same synchronous
bitmap search. On a lost claim the search remembers the union of the local
mask and the word observed by the acquiring fetch-or. A loss establishes
that the selected bit was already set. All lower bits were set in the local
mask. The first clear bit therefore moves strictly right, even if another
thread releases every earlier ID.

[Allocation.antt](Allocation.antt) assigns 65 units to each remaining word
and subtracts the low occupied prefix of the current mask. A claim attempt,
word advance or final exhaustion costs one transition. Every prefix fits
33,280 transitions, including at most 32,768 claims. The proof applies to
each scan separately. It assumes that enabled operations finish and the
caller continues running. It requires no interval free of competing claims.
The bound excludes queue waiting, lock acquisition, slot initialization,
sending and the response wait. Those still require their own service,
resource, publication and cleanup premises.

The ordinary compiler path check binds the mask update and both inputs to
the retry backedge. The request checks establish the first-zero selection,
the atomic winner test, unique slot ownership through release, and both
permit continuations. The scalar and publication checks remain required.
The model receipts and the source binding are separate in the check output.

* A free bit observed clear in every sampled mask through its claim
  guarantees a winner unless the search already succeeded. In particular,
  a quiescent scan must see earlier releases for this guarantee. Each
  successful fetch-or selects a unique owner until release resets that bit.
* Exhaustion, including losing all observed opportunities, returns
  `UnableToAllocStreamId`. Both the permit and request drop without sending.
  A racing release can leave an available ID at return.
* Closure before admission follows the existing channel error path.
  A claim racing teardown still follows the slot lock and publication
  fences. Registration observing closure installs the stored failure.
  Otherwise a racing scan observes the registration or a response wins.

The earlier recurrence replaced the mask on a loss. Two IDs can alternate
between free and occupied while other callers complete. Each new attempt
then loses the other ID. The `alternating` theorem checks both losses,
and `no_service` shows why an unscheduled caller has no completion bound.
The integration check also restores the old recurrence in the compiler
graph and requires rejection. The deterministic runtime test stops the old
loop on attempt 65 and observes exactly two losses and restored channel
capacity on the bounded implementation.

Run the focused tests and local measurement from a locked checkout.

```sh
cargo +1.98.1 test --locked -p scylla --lib stream_slots
cargo +1.98.1 test --locked --release -p scylla --lib measure_stream_allocator -- --ignored --nocapture
```

Twenty alternating runs per version on this host used the same test hook
and 100,000 iterations per worker. Throughput includes completion and
release. Latencies time allocation only. These are medians of the runs.

| Workers | Search | Million operations/s | p50 ns | p99 ns |
| --- | --- | ---: | ---: | ---: |
| 1 | Previous | 12.95 | 30 | 41 |
| 1 | Bounded | 12.85 | 30 | 41 |
| 4 | Previous | 12.26 | 130 | 546 |
| 4 | Bounded | 10.72 | 130 | 551 |

The four-worker median throughput was 12.6% lower with the bounded scan.
The middle half of measurements spanned 9.78 to 14.16 million operations/s
before the change and 10.38 to 11.18 million afterward. The measurements
include scheduling variation on a shared host, so they cannot isolate
the cost of the additional local OR on a loss. The test hook compiles out
of production.

## Writer queue and flush service

[Writer service](WRITER.md) covers admission order, queued permits,
partial writes, failure propagation and the frame bound before a flush.
It includes the saturated writer comparison and proof commands.

## Bounded synchronous work

[Work in one request poll](POLL_WORK.md) describes the per-frame costs,
cooperative checkpoints, source checks and external service assumptions.
The ordinary verification job checks both the compiler graphs and the
kernel model. This bound permits indefinitely many polls of a live task.

## CQL transport frames

[Protocol framing](FRAMING.md) covers the nine-byte header, wire and
decoded body limits, codec negotiation, extensions, fragmentation and
the connection state after malformed input.

## Connection setup

[Connection admission](CONNECTION_SETUP.md) covers the selected transport,
TLS identity inputs, CQL startup, repeated authentication challenges, control
connection registration and cancellation before handoff. The suite extracts
the ordinary dev build and all three combinations of TLS features separately.

## Connection pools

[Membership and refill](POOL.md) describes the live checkout snapshot,
shard preference, generation checks, stream ownership and conditional
recovery. It includes local replay and scripted peer test commands.

## CQL values and nested frames

[The CQL cell contract](CQL.md) defines the type matrix, canonical
observations, malformed inputs and partial writes. The public CI step
checks the built-in method matrix and normal MIR paths independently
of the two-kernel model proof. Full Rust refinement remains unproved.

## Downstream extension points

[Public extension contracts](EXTENSIONS.md) lists provider obligations
and derive attributes. Its standalone consumer exercises generic rows,
nested UDTs, a bounded retry policy and an open callback. The public job
checks the actual expansions and replays dispatch and mapping laws.

## Cross-subsystem verification

[Prepared page handoffs and coverage](HANDOFF.md) connects routing, pool
replacement, execution, paging and shutdown. The per-operation ledgers
retain unresolved dependencies in both compiler profiles.
