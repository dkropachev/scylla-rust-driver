# From a prepared pager to its attempts

Set the [verifier environment](README.md#individual-proof-adapters) before running the commands below.

[Issue 183](https://github.com/dkropachev/cpp-contracts/issues/183) asks
whether every public promise has checked production evidence. The current
answer is **no**. The inventory covers four crates in both dev and release.
The following proofs apply to selected paths in ordinary dev with default
features. A new build needs its own correspondence and proof receipts.

## Checked handoffs

[The compiler checks](https://github.com/dkropachev/cpp-contracts/blob/41ef4f5d83b1a04c7452207bf217bd48d70bc2f4/cpp_contracts/scylla/handoff_sources.py) start at
`Session::execute_iter`. They follow the captured session, statement and
values through admission, serialization, rejection and pager construction.
The partition key comes from that binding. The eager and worker routing
records receive the same partition token. A partition token picks a route.
A paging token instead identifies a continuation. The checker follows the
plan through the stability prefix, filtered fallback and node/shard mapper.
It checks pool lookup, including the unavailable path, and requires both
tracing arms of the runner to dispatch the connection used for the coordinator.

The ordinary function and workspace inventories use distinct Cargo
invocations. Match the qualified definition, source anchor, complete file,
reviewed body, target, features and compiler configuration. Keep both
identities. Within each invocation, use the compiler's dependency identities.
Check that preparation, query and paging agree on the same EXECUTE body,
and that paging and retry share the same attempt, plan and budget inputs.
The session, pool and placement adapters supply their own compiler receipts.

[The joint safety project](Handoff.antt) imports the checked subsystem
modules, including their generated MIR projections. Both kernels replay
each theorem in the new project with a fresh proof cache.

* **replacement** uses the [placement](PLACEMENT.md) eligibility rule and
  [pool](POOL.md) probe order. A successful eligible checkout names the
  first live probe. A late disconnect and retirement of another allocation
  preserve this one's membership and stream table. A policy or a previous
  coordinator can still choose an unavailable node. Availability at send
  time does not follow from a probe.
* **resume** combines [prepared identity](PREPARED.md), the
  [attempt history](CONSISTENCY.md), [paging](PAGING.md) and the
  [EXECUTE encoder](QUERY.md). The observed opcode, ID, bound bytes, size,
  consistency and continuation agree with the corresponding plan position
  and winning page history. Use a direct preparation or a retained cache
  handle, compatible descriptors in one epoch, stable marker meaning and
  the same operation for every continuation. The theorem assumes successful
  binding and decoding, with histories projected from the same dispatch.
* **teardown** compares two observations of the same failed final fetch.
  Draining exposes the prefix seen before cancellation followed by the
  unread suffix including the final error, even with empty pages. An
  abandoned consumer has no obligation to receive that error.

[The temporal project](HandoffProgress.antt) imports the [session](SESSION.md)
and pager rules over a single copy of Temporal. The pager cleanup conclusion
supplies the cancellation premise of guard release. Each released guard
reduces the finite count after closure. The resulting graceful drain uses
the forced task shutdown theorem for the tracked join. This needs service
for callers, tasks, timers, aborts and destructors, resolution or cancellation
of admitted work, finite close races, and termination of blocking jobs.
The untracked page worker can outlive the join. Releasing a guard does not
establish that a stream ID is free or that the server rolled back.

The checker mutates each conclusion and requires rejection at the intended
declaration. Separately it removes a reachable private lookup, substitutes
the QUERY body for the EXECUTE body and hides an indirect call. A mismatch
or missing receipt fails the selected checks. Structural correspondence
still trusts the MIR projection, library semantics, callback contracts and
the reviewed adapters. A conditional model law covers only the stated
projection of a public promise.

## Structured value transfers

[Structured laws](https://github.com/dkropachev/cpp-contracts/blob/41ef4f5d83b1a04c7452207bf217bd48d70bc2f4/cpp_contracts/scylla/structured_values.py) run for each selected profile and
feature set. Read `structured-dev/spec.json` or `structured-release/spec.json`
beside the ledger. Look up the definition ID under `claims`. The matching
report names the theorem for that identity. The certificate includes every
selected transfer and both AnTT kernels check it. Validation regenerates
the project in a fresh directory, repeats both checks and compares the
retained certificate, command lines, proof inputs and transcripts.

* A callable tuple or variant constructor has one returning MIR block.
  The checker compares its declared type and variant, actual aggregate and
  field moves. For arbitrary opaque values at the argument slots, projecting
  the constructed fields recovers them in declaration order. A public
  constructor with this exact law and no dependencies receives conditional
  source credit. A unit constructor without executable MIR stays open.
* `NodeAddr::into_inner` returns the active socket address.
  `Response::into_non_error_response` preserves each success variant and
  payload, and returns the peer's error through the error arm. The
  `CqlValue::as_*` methods check the selected field, including the named
  UDT fields, and return None on every other variant. The checks cover
  all declared tags and reject a missing arm, invalid downcast, cycle,
  cleanup, call or exceptional exit.
* The checker compares both `CqlTimestamp` field bounds, eight request
  opcodes, four flag values and the default cache capacity with explicit
  expected values. Integer operands assume rustc constant evaluation.
  The external providers of timestamp bounds remain separate obligations.

[Mutation controls](https://github.com/dkropachev/cpp-contracts/blob/41ef4f5d83b1a04c7452207bf217bd48d70bc2f4/cpp_contracts/scylla/test_structured_values.py) change the socket address
variant, replace the minimum timestamp field bits and redirect the error
edge to Ready. Each change must fail at the named definition in each
profile. See `rejected_structured` under that profile in the summary.

The ledger keeps the original selector in `previous_blocker` and records
the next obligation in `blocker`. Assumptions include valid initialized
inputs, Rust ownership, live borrows and authentic compiler observations.
Private definitions remain visible even without a public witness. Field
transfer alone leaves borrow validity, full operation laws and emitted
instances open. The default job checks the selected capture. The full
job also rebuilds the compiler inventories independently.

## Public aliases and generated methods

[Public alias promises](public_aliases.tsv) identify the namespace and
exporting module, provider module, defining item kind and member names.
A renamed member uses `visible=original`. The OpenSSL configuration adds
one promise when the effective scylla features include `openssl-010`.
The [provider checker](https://github.com/dkropachev/cpp-contracts/blob/41ef4f5d83b1a04c7452207bf217bd48d70bc2f4/cpp_contracts/scylla/provider_bindings.py) compares each target with
the declaration in the defining crate. This distinguishes the type,
constructor and derive macro even when their spellings agree.

The default inventory has 379 public bindings per profile. Their
non-callable targets account for 184 alias roots and 257 reexport
boundaries. All features add one root and one boundary. The two kernels
check that alias resolution preserves any summary indexed by the
provider identity. The provider's own behavior remains a separate
obligation. The ledger keeps those dependencies and the previous
`export` classification.

Each `origins-dev` or `origins-release` project binds the profile, input
and import digests, expansion sites, provider declarations, expanded HIR
and available contracts. Follow a definition's ordered `expansion` list
and the provider edges in `dependencies`. Each external expansion
boundary references its sites in `spec.json`. The macro crate's host and
library builds in release have separate identities.

The source proofs cover `SerializeRow::is_empty` on unit, the zero-length
byte array and tuples of arity 1 through 16. The typed expressions have no
effects. All subtraction intermediates fit and each comparison agrees
with the receiver arity. Generated defaults must return LocalQuorum for
Consistency, Murmur3 for PartitionerName and Free for a stream slot.
Provider implementations on arbitrary inputs, other generated bodies,
expression-only expansions and emitted code remain open. The checks
assume valid Rust inputs, live references and authentic compiler output.

[Controls](https://github.com/dkropachev/cpp-contracts/blob/41ef4f5d83b1a04c7452207bf217bd48d70bc2f4/cpp_contracts/scylla/test_provider_bindings.py) change a derive input digest, replace
the DeserializeRow provider, remove a generated item's expansion stack,
retarget Counter to CqlDate and alter the comparison and default. See
`origins.rejected` under each profile in the handoff summary.

## Read the ledger

Each JSON line identifies a definition, emitted copy, alias, open boundary
or unsafe implementation. Look up a public row's ID in the matching
`public/specification.json` profile. Its `specification` digest binds the
entire operation law. Follow `dependencies` in the same listing and
`predecessor` back to one shortest public witness. A boundary identifies
its owner. A missing witness means no path through the captured graph.
Open dispatch can hide a path, so these entries remain blocked. Unsafe
implementations have their own rows even without a callable root. The counts
include distinct instances and per-owner boundary obligations. They must
reconcile independently to the compiler counts.

## Scalar operations

In the default dev build, [the scalar checker](https://github.com/dkropachev/cpp-contracts/blob/41ef4f5d83b1a04c7452207bf217bd48d70bc2f4/cpp_contracts/scylla/scalar_handoff.py) joins
31 production annotations to [independent typed clauses](https://github.com/dkropachev/cpp-contracts/blob/41ef4f5d83b1a04c7452207bf217bd48d70bc2f4/cpp_contracts/scylla/scalar_laws.py).
The public laws cover both Sharder methods, DefaultRetrySession::reset
and Consistency::is_serial. The other 27 are private helper contracts.
A private row's specification digest covers the operation in its claim.
Its premises include local progress and the primitive operations it uses.
The contract lists every permitted write. These synchronous bodies have
no suspension points or owned cleanup and the source proofs forbid panic.

The three rustc invocations have different purposes. The ordinary package
inventory supplies the original body, the proof build enables mutation
fixtures and the workspace build supplies public roots and call sites.
Match source span, file contents, target, cfg and compiler settings.
Allow the mutation cfg only in the proof build. Compare the lowered body,
contract and method projections to the ordinary build and check each
theorem in both kernels. Keep the workspace ID, package ID, proof receipt
and translation status separate.

* Shard selection takes a signed token and requires a shift below 64.
  The count comes from the nonzero field. The token bias uses wrapping
  addition. Scaling takes the high product word. Port routing takes the
  remainder. Both port callers pass the positive count. The first
  candidate also requires an in-range shard. The verifier substitutes
  each actual argument and discharges the callee's guards in the caller.
  A caller needs the exact callee proof used for this expansion.
* Reset writes just the three flags to the values observed at construction.
  Retry, orphan tracking, value length and serial checks use compiler
  discriminants. The launch budget consumes one available retry. The
  atomic helpers cover a single word at one linearization point under
  the stated Acquire or Release premise. Cross-thread ordering still
  requires the separate [synchronization checks](README.md).
* The cursor proof checks success and remaining length. The MIR path
  check also follows the borrowed prefix and suffix, verifies the
  error-only length call and checks both fields of TooFewBytesReceived.
  The result assumes the usual slice length and split semantics.
  The integer codecs cover individual words and masks.

The controls remove each routing callee and check exactly which callers
lose their verdict. They also change the proof, arguments, divisor,
public result, error-only call and error payload. See
`selected.rejected_scalars` in the handoff summary. The prepared pager
can reach the shard and cursor routines. Its own complete law stays open.

These results are conditional at source level. Provider, constant,
panic-runtime and emitted-instance rows remain separate. A release or
other feature selection needs its own checked receipts. To list the
remaining [functional obligations](https://github.com/dkropachev/cpp-contracts/issues/269),
run the following command in each handoff directory.

```sh
jq -c 'select(.blocker == "law" or .blocker == "callee")' dev.jsonl release.jsonl
```

Use `blocker` to select each unresolved operation and `issue` for the
corresponding implementation task. A cause identifies the first known gap.
Another may appear after that one closes.

| Selector | Tracking issue |
| --- | --- |
| construct, constant, signature, enum, value, control | [MIR values and control flow](https://github.com/dkropachev/cpp-contracts/issues/262) |
| borrow, place, unsafe | [Memory and unsafe operations](https://github.com/dkropachev/cpp-contracts/issues/263) |
| generic, instance, shim | [Specialization](https://github.com/dkropachev/cpp-contracts/issues/264) |
| closure, dispatch, indirect | [Call targets](https://github.com/dkropachev/cpp-contracts/issues/265) |
| macro, export | [Expansions and reexports](https://github.com/dkropachev/cpp-contracts/issues/266) |
| external | [Provider contracts](https://github.com/dkropachev/cpp-contracts/issues/267) |
| async, drop, panic | [Suspension and destruction](https://github.com/dkropachev/cpp-contracts/issues/268) |
| law, callee | [Functional contracts and composition](https://github.com/dkropachev/cpp-contracts/issues/269) |

## Loans, writes and unsafe implementations

[The loan checker](https://github.com/dkropachev/cpp-contracts/blob/41ef4f5d83b1a04c7452207bf217bd48d70bc2f4/cpp_contracts/scylla/loan_evidence.py) selects every original borrow, place
and unsafe definition in each build, including those without a public
path. It also selects the peer replacement and Clone methods needed by
unsafe markers. See `loans-dev/spec.json` and `loans-release/spec.json`
in the corresponding handoff directory. Every selected definition is
either in `claims` or in `open_sites` with the stopping reason. A claim
can cover a prefix. Check `stop` before relying on a return. The handoff
summary keeps those counts separate. The ledger retains each unresolved
operation and the previous blocker when the next obligation changes.

The proof assumes valid initialized Rust values with the required argument
permissions on entry. Check the compiler layout at each projected access
and the separation of every sibling of a written field. No byte reads of
record padding are authorized. Both AnTT kernels replay the concrete
intervals, permissions and generic access, separation and frame lemmas.
The controls expire a reference, overlap mutable loans, interchange two
in-bounds field offsets and remove an unsafe implementation.

* `PartialMetadataChanges::merge_peers` moves the new peers into Some,
  drops the old peers and immediately installs the replacement on normal
  return. The two maps retain their values if the old destructor confines
  its effects to the replaced field. The schema and route merges borrow
  their respective fields. Their later branch and call effects remain open.
* `SerializedRequest::get_data` reborrows the full initialized byte slice
  through the resolved Vec index implementation. The pinned alloc contract
  supplies the slice length, provenance and lifetime.
* A generated TrivialClone commitment is conditional on the matching
  nominal Clone method returning exactly a copy of its shared receiver.
  StableDeref and CloneableCart delegate to the selected bytes 1.12.2
  methods. Their storage and ownership guarantees remain external premises.
  The Yokeable lifetime conversion remains open. The checker neither
  infers provider behavior from an artifact hash nor extends a prefix
  across an arbitrary call, cleanup or raw pointer operation.

## Generic definitions, emitted copies and call shims

[Specialization checks](https://github.com/dkropachev/cpp-contracts/blob/41ef4f5d83b1a04c7452207bf217bd48d70bc2f4/cpp_contracts/scylla/specializations.py) run for each profile and
feature selection. In the handoff directory, open
`specializations-dev/spec.json` or `specializations-release/spec.json`.
Each ledger row selected by the command below links to a section and key
in that plan. An external shim boundary uses the key of its owning adapter.
The summary counts each emitted adapter once.

```sh
jq -c 'select(.blocker == "generic" or .blocker == "instance" or .blocker == "shim")' dev.jsonl release.jsonl
```

* `generics` lists the parameters, inherited bounds and emitted copies.
  A generic root with no emitted copy still needs a parametric law.
* `copies` records each emitting unit, substitution, instantiated bounds,
  signature and incoming edges. Rustc checks the predicates and compares
  declaration types with the ordered MIR arguments and result. Both
  kernels check a single transfer rule quantified over substitutions,
  signatures and inputs. The operation law for every allowed substitution
  remains a premise. This leaves specialized body behavior open.
* `shims` records forwarding targets, argument order, result and cleanup,
  or an open reason. Both kernels check the argument equations for every
  observed layout and the result or unwind paths with and without receiver
  destruction. Target behavior, valid arguments and destructor contracts
  remain premises. Indirect targets, aggregate Clone adapters and coroutine
  construction require further checks.

The certificate binds the full compiler profile. A changed callee also
invalidates caller evidence. [Production controls](https://github.com/dkropachev/cpp-contracts/blob/41ef4f5d83b1a04c7452207bf217bd48d70bc2f4/cpp_contracts/scylla/test_specializations.py)
remove the DeserializeOwnedRow bound, exchange the NodeInfoRow and
LocalNodeInfoRow copies of TypedRowStream::poll_next and change the
target of a FnOnce adapter. These partial checks confer no whole-driver
or machine-code verdict.

## External providers

[The call checker](https://github.com/dkropachev/cpp-contracts/blob/41ef4f5d83b1a04c7452207bf217bd48d70bc2f4/cpp_contracts/scylla/external_calls.py) joins each external function use
to the imported provider, Cargo package and features, signature and
substitution. In each profile look up the ledger's `external[].group`
in `external-dev/groups.json` or `external-release/groups.json`. Use
the group's `unit` and `provider` to find the exact artifact hashes in
the compiler profile's `providers` table. A position indexes the owner's
`boundaries.calls`. A negative position `p` means an independent
function value at `boundaries.references[-1-p]`. Emitted copies have a
null position. A delegated wrapper or marker retains its underlying
calls in `external_methods`.

Four source assumptions are selected in both profiles and feature
sets. Each assumes valid, initialized inputs, no writes to the prior
frame, no errors, panic or unwind and a normal return after finite
work. The pin for core covers the compiler and imported metadata.
The tracing-core 0.1.37 pin covers its registry identity, std feature
and Rust sources. Every use also binds the actual imported artifacts.

* `DefaultCallsite::new` preserves the supplied static metadata
  reference. It initializes interest to 255, the next pointer to null
  and registration to zero. The equation consumes the two atomic
  constructor rules and the null pointer rule. Registration, concurrent
  access and the metadata initializer itself remain separate.
* `NonZeroU16::get` yields the stored positive count.
  `u64::wrapping_add` yields the sum modulo 2^64.
  `<[u8]>::len` yields the live byte slice's extent.

Follow a claim's `site` into the matching `spec.json`. The compiler
definition, individual operands, normal target, destination and full
premise set identify that use. Both kernels replay its continuation
equation under the listed assumptions. Equal equations can share a
theorem. A boundary receives conditional credit only if every use
has this proof. Separate function values, other substitutions, missing
signatures and emitted implementations remain open. A caller's
complete law and linkage still need their own evidence.

The [controls](https://github.com/dkropachev/cpp-contracts/blob/41ef4f5d83b1a04c7452207bf217bd48d70bc2f4/cpp_contracts/scylla/test_external_calls.py) replace the tracing provider,
change its artifact, weaken addition progress and remove the null
pointer premise. The profile summary's `external.rejected` lists stale
sites and public consumers in the conservative graph. A public path
indicates a possible dependency. It does not establish execution.
The full coverage gate must still account for all outstanding rows.

## Coroutines, destructor calls and panics

[Exit evidence](https://github.com/dkropachev/cpp-contracts/blob/41ef4f5d83b1a04c7452207bf217bd48d70bc2f4/cpp_contracts/scylla/exit_evidence.py) adds an `exits` section to each profile.
The `cleanup` entry on each async, drop and panic row points into
`cleanup-dev/spec.json` or `cleanup-release/spec.json`. Use the same
profile and feature selection throughout. Each source site records the
zero-based body and block in `boundaries.exit_flow`. Boundary rows keep
their owner, including private owners without a public witness.

* `sources` checks that a failing assertion or unwinding drop follows
  the compiler cleanup edges to resume or process termination. A rank
  decreases on each branch. Open loops need a separate termination proof.
  Assertion truth and the effects of each destructor stay open.
* `frames` links each async constructor to the lowered compiler child.
  Check the discriminant, every drop arm and both branches of each flag
  before using any stronger ownership evidence. A supported poll graph
  also records the reachable saved owners, loans, flags and child origin.
  Dropping before first poll or from any supported suspension consumes
  each live owner once, including when one destructor unwinds. Dropping
  after Ready or poison cannot repeat destruction. A second panic may abort.
  A frame with only dispatch evidence still needs the ownership argument.
* `glue` uses the emitted drop shim for each instance. For direct structs
  check the ordered field drops on both normal and exceptional paths.
  The pager receiver releases its channel endpoint before its task
  handle. The task handle drops its optional abort guard. The effect of
  Tokio's abort guard is a library premise.
* `channel` checks registration and replacement in the pager slot, on
  both sides. The closer takes the peer waker, unlocks and invokes it
  on the Some arm. [Theorems](ExitWake.antt) cover a waiter that remains
  registered until close and the opposite order where close wins.
  Normal locking, cloning and invocation are premises. Wake delivery,
  repoll, worker service and destructor termination are separate.
* `registration` follows the task from the tracker through the local
  abort guard to the caller. The [registration checks](https://github.com/dkropachev/cpp-contracts/blob/41ef4f5d83b1a04c7452207bf217bd48d70bc2f4/rust/crates/contracts-scylla/src/ownership.rs)
  join each call and drop in the compiler's cleanup graph to its operands.
  Both kernels check the [ownership transitions](Registration.antt) on
  return and on unwind from registry access, abort handle lookup or
  insertion. All three unwind paths drop the local guard before the lock.
  The registry keeps earlier tasks available to shutdown even if a panic
  poisoned the mutex.
* The proof starts after the tracker returns a join handle. It assumes
  infallible guard construction, correct Tokio abort behavior, terminating
  destructors and preservation of prior live handles during compaction
  or allocation failure. Abort requests can race with execution. They
  give no deadline for termination. Process abort and failures inside
  the spawn operation remain outside the claim.
* The [registration test](https://github.com/dkropachev/cpp-contracts/blob/41ef4f5d83b1a04c7452207bf217bd48d70bc2f4/rust/crates/contracts-scylla/src/runtime/controls.rs) compiles a temporary
  copy with a panic before the second insertion. A single-thread runtime
  waits until after unwind to poll the tasks. The new task must drop its
  sender without running. Shutdown must stop the first task and reject
  another spawn. Moving guard construction past insertion lets the
  second task run and must fail this test. A separate [runtime
  test](../scylla/src/utils/background_tasks.rs) panics in the caller
  after receiving its guard.

Four compiler-generated async closures retain exceptional edges without
frame layout credit. They occur in `Request::run_request_no_side_effects`,
`Session::query`, `resolve_contact_points` and `resolve_contact_points_inner`.
The checker follows both repeat-poll assertion edges. Their reachability
under the caller's polling contract remains open.

Both kernels check destruction, task ownership and the wake model. The
compiler, graph interpreter and binding to the model are trusted.
[Controls](https://github.com/dkropachev/cpp-contracts/blob/41ef4f5d83b1a04c7452207bf217bd48d70bc2f4/cpp_contracts/scylla/test_exit_evidence.py) remove a peer wake, duplicate a field
drop, omit the blocked sender's destructor and alter the setup panic
edge. They also bypass the abort guard at each registration unwind,
drop the wrong guard and copy the guard during handoff. The setup check
requires both the TCP and transport waits.
[Executable preservation](https://github.com/dkropachev/cpp-contracts/issues/205)
still needs the same states, flags, loan and pin locations, registration
and cleanup edges in generated code. These selected results leave full
verification blocked.

## Replay

Run the [locked contract jobs](README.md) on a clean checkout. Both run
`check.py` and [plan.rs](https://github.com/dkropachev/cpp-contracts/blob/41ef4f5d83b1a04c7452207bf217bd48d70bc2f4/rust/crates/contracts-scylla/src/plan.rs). After the pool, session and
public API checks, the default command below creates `build/check/handoff/`.
The full job also does independent clean compiler replay and creates
`handoff-all/` for all features. The validation command compares retained
rows, proofs, source and summary against the same checkout. Use the same
mounts as the original run. A successful selected job leaves the whole
driver unproved.

```sh
cd /driver
python3 "$ADAPTERS/handoff.py" build/check
python3 "$ADAPTERS/handoff.py" build/check --validate
python3 "$ADAPTERS/handoff.py" build/check --all-features
python3 "$ADAPTERS/handoff.py" build/check --all-features --validate
jq -c 'select(.blocker == "indirect" and .reachable)' build/check/handoff/dev.jsonl
cargo +stable test --locked -p scylla --lib paging_tests
```

The scripted peer drops a real socket after an empty prepared page.
A same-target retry uses another connection and the same value and token.
The test observes a new pool member, checks that the next page resets
consistency, then holds a request while shutdown starts. It tests both
dropping the stream and forcing transport failure through the live stream.

## Timeout and retry callbacks

For [#265](https://github.com/dkropachev/cpp-contracts/issues/265), inspect
`profiles[].callbacks` in the summary and `callback` in each selected
ledger row. [The adapter](https://github.com/dkropachev/cpp-contracts/blob/41ef4f5d83b1a04c7452207bf217bd48d70bc2f4/cpp_contracts/scylla/callback_targets.py) preserves individual calls
behind a shared boundary ID, including receiver and substitutions.
Closure rows keep capture order, ownership, observed borrows and direct
writes. Missing provenance and unknown providers remain open.

Both kernels replay [four conditional laws](CallbackTargets.antt) per
profile. The general transfer rule requires membership of the actual
target and proofs for every candidate and external implementation. Each
observation records these outstanding premises. No list of local overrides
establishes a closed receiver set.

* At `ExecutionLimits::run`, check the registered argument against all
  observed callers. Follow it through the timer frame into the expiry
  closure alongside the selected duration. On invocation the closure
  calls the pointer once. It wraps a normal result in `Err`, propagates
  an unwind and cannot return from a stalled call. The five reviewed
  targets preserve the duration in the expected nested error. This uses
  initialized captures, valid shared borrows, the specified behavior of
  `unwrap_or_else` and ordinary compiler coercions and closure shims.
  Timer service, cancellation and the whole coroutine remain separate.
* In the speculative fiber, dispatch to the checked fallthrough override
  on a valid exclusive receiver returns `DontRetry` without changing
  policy state. [Other providers](EXTENSIONS.md) still owe independent
  implementation laws. The scripted disconnect exercises a custom retry
  policy. Its runtime behavior supplies no general proof.

Each law has a rejected mutation. [Source controls](https://github.com/dkropachev/cpp-contracts/blob/41ef4f5d83b1a04c7452207bf217bd48d70bc2f4/cpp_contracts/scylla/test_callback_targets.py)
also add a registration, substitute an unchecked pointer, change a captured
field, select another override and change the retry decision. Run the
handoff and stable paging commands above to reproduce the checks. Any
remaining gap keeps the operation open.
