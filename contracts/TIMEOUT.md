# Unpaged request deadlines

Set the [verifier environment](README.md#individual-proof-adapters) before running the commands below.

For admission, public return and cancellation see [public request completion](COMPLETION.md).
This is the inner timer. The optional [session limits](EXECUTION_LIMITS.md)
cover a larger interval. The observation here starts when the live caller reaches
`Request::run_request_no_side_effects` and ends with its returned
`Result`. The selected paths are `Session::query_unpaged` and
`Session::execute_unpaged` in the ordinary scylla build. Admission,
preliminary serialization and routing, profile selection, plan creation
and the initial history callback precede the timer. The timer covers the
entire runner, including connection selection, preparation inside an
attempt, queueing, replies, retries, tablet updates and speculative
fibers. One timer spans those attempts. It does not reset on a repoll.

A statement duration wins, including zero. Otherwise the driver takes the
request timeout from a snapshot of the statement's execution profile or
the session default profile. The default remains 30 seconds. A profile
with timeouts disabled and no statement override gives a direct await.

## What returns

* With a configured timeout the result is success (including an ignored
  write error), a request error, or `RequestTimeout` with the selected
  duration. No response, failure detection, free queue space or eventual
  orphan retirement is needed. Tokio polls the child first. A ready child
  can win even on the first poll at or after expiry. If that poll yields
  Pending and the timer is ready, expiry wins. The request error maps to
  `ExecutionError::RequestTimeout` with the same duration.
* Without a timeout the result is success or a request error under the
  resolution premises below. A silent peer on an open connection can keep
  the caller pending forever.

Both claims assume normal Rust execution and a live task. Individual polls
return Ready or Pending. The [per-poll checks](POLL_WORK.md) bound
immediately ready retries and lost bitmap claims under finite child
and synchronous work costs, including tracing, history, policies and
destructor lock acquisition. Checkpoint wakes must survive a race with
Pending. The timer cannot interrupt a blocked callback. A runnable task
must eventually run. For the timed claim a
representable deadline must be reached, the timer serviced and its wake
delivered even across registration races and budget exhaustion.

Dropping the runner cancels unfinished children. A queued reserve has no
stream. A pending response can leave an orphan, and an already published
response can be cleared. The generation invariant in the cancellation
proof covers each losing attempt. Late delivery and connection teardown
have their own retirement premises. A timeout says nothing about whether
the server received or applied a request. It does not release every stream
immediately. Destructors and final history callbacks still run before
return. Keyspace changes, schema agreement, result conversion and paging
checks in the session are outside the timer. There is no hard wall-clock
bound on either the runner or the public API.

## How the transfer is checked

`timeout_evidence.py` selects exact compiler definitions and matches
symbolic MIR paths through both profile fallbacks, request construction,
the wrapper's option split, child and duration arguments, poll and return.
It follows the captured duration through each normal branch of the elapsed
handler. The constructor lacks an effects graph, so its whole source body
must match the supported expression. Reviewed source fingerprints close
the fragment around opaque calls and macro expansions. Source changes
require review of the reduction. The adapter, rustc and extractor remain
trusted. The kernels check the resulting relations and temporal claims,
without establishing executable preservation.

Three frame transfers check saved children, repeated polls and cancellation
in the wrapper, runner and generator. Through the attempt and wire
operations the adapter checks the first normal drop from every suspended
variant, including the tracing branch that owns a pinned query beside its
borrowed poll function. It uses the cancellation proof for the matching
submission and the speculative collection's structural drop contract.

`timeout_refinement.py` binds fresh request, cancellation and speculative
proofs to the same input. In the timed graph, any number of early Pending
repolls remains in the pre-deadline interval. Nothing about the network
is inferred from leaving that interval. The timed proof consumes the
reservation safety contracts without importing retirement progress.

The direct-await graph hides finite prefixes and distinguishes possible
sources of indefinite delay. The load-balancing iterator is finite, and
the retry policy grants finitely many same-target retries per target.
Each trip through the fiber loop either consumes a target, consumes one
of those grants, or returns. Each unpaged attempt has finitely many wire
operations, including at most one reprepare per execute. The untimed
transfer includes a separate wait for [keyspace admission](KEYSPACE.md).
Earlier waiters need polling or cancellation. Holders must submit or
release, and submitted conflicts must receive a matching reply or lose
their connection. The expiry proof requires none of that progress.
Each live reserve
needs capacity or closure. Each outstanding generation needs a matching
response or detected failure, with lock acquisition, wake delivery and
scheduling as in the request proofs. Tablet-update sends must resolve.
Together these give the active-attempt premise of the finite speculative
selection proof. Its timer, collection and wake contracts still apply.
The source adapter implements this reduction. The two AnTT transfers
check progress on the resulting finite systems separately.

## Replay

The enclosing driver verification supplies a fresh ordinary scylla bundle,
scylla-cql inventory, tool identities and checked dependency reports to
`verify_timeout`. Each transfer directory contains its inputs, generated
theorem and receipts for the new and proved kernels. The timed and
untimed reports each contain `omitted` traces with a reachable prefix
and a repeating cycle for every omitted fairness premise.

With the selected verifier on `PYTHONPATH`, run
`python3 "$ADAPTERS/test_timeout_refinement.py" path/to/scylla-bundle.json`
to replay the compiler mutations and stall witnesses. Run
`cargo test -p scylla --lib deadline_tests` for deterministic paused-time
tests using the actual runner, one-slot submission queue, response
futures and speculative dispatcher. The test supplies the writer and
reader events in memory.
