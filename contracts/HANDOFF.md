# From a prepared pager to its attempts

[Issue 183](https://github.com/dkropachev/cpp-contracts/issues/183) asks
whether every public promise has checked production evidence. The current
answer is **no**. The inventory covers four crates in both dev and release.
The following proofs apply to selected paths in ordinary dev with default
features. A new build needs its own correspondence and proof receipts.

## Checked handoffs

[The compiler checks](handoff_sources.py) start at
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

## Read the ledger

Each JSON line identifies a definition, emitted copy, alias, open boundary
or unsafe implementation. Look up a public row's ID in the matching
`public/specification.json` profile. Its `specification` digest binds the
entire operation law. Follow `dependencies` in the same listing and
`predecessor` back to one shortest public witness. A boundary identifies
its owner. A missing witness means no path through the captured graph.
Open dispatch can hide a path, so these entries remain blocked. Unsafe
implementations also remain open without a callable root. The counts
include distinct instances and per-owner boundary obligations. They must
reconcile independently to the compiler counts.

The checker attaches ordinary scalar annotation results, including
unproved translation stages. For `Consistency::is_serial`, the compiler's
variant names and tag projection match the two tested discriminants.
The pure terminating body has no callable dependencies, requires no extra
domain restrictions and forbids panic. Its complete source law holds under
the public local-execution premise. A changed LocalSerial comparison fails
this check. Its emitted instance remains a separate obligation. Other
annotations can prove a property without covering the full operation law.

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

## Replay

Run the [locked contract jobs](README.md) on a clean checkout. Both run
`check.py` and [public_ci.sh](public_ci.sh). After the pool, session and
public API checks, the default command below creates `build/check/handoff/`.
The full job also does independent clean compiler replay and creates
`handoff-all/` for all features. The validation command compares retained
rows, proofs, source and summary against the same checkout. Use the same
mounts as the original run. A successful selected job leaves the whole
driver unproved.

```sh
cd /driver
python3 contracts/handoff.py build/check
python3 contracts/handoff.py build/check --validate
python3 contracts/handoff.py build/check --all-features
python3 contracts/handoff.py build/check --all-features --validate
jq -c 'select(.blocker == "indirect" and .reachable)' build/check/handoff/dev.jsonl
cargo +stable test --locked -p scylla --lib paging_tests
```

The scripted peer drops a real socket after an empty prepared page.
A same-target retry uses another connection and the same value and token.
The test observes a new pool member, checks that the next page resets
consistency, then holds a request while shutdown starts. It tests both
dropping the stream and forcing transport failure through the live stream.
