# Session admission and shutdown

Set the [verifier environment](README.md#individual-proof-adapters) before running the commands below.

[Issue 180](https://github.com/dkropachev/cpp-contracts/issues/180) concerns a
successfully constructed session. One `Session` owns one admission tracker and
one background task registry with its own tracker. All `Arc<Session>` handles
share these. Dropping a nonfinal clone does nothing to admission. A retained
`ClusterState`, node, or public pager can outlive the session.

## Which request wins

Constructing a future does no admission or shutdown work. The first poll of
a shutdown starts closing admission. The linearization point is the close
operation on the admission tracker. The bit stays set through cancellation,
repeated calls and concurrent shutdowns. `is_shutdown()` observes this bit.
It can be true while workers and requests are still running.

The pinned tokio-util tracker uses one atomic word for the closed bit and
the count. A successful admission linearizes at the token increment.
The first closed check avoids touching the count after observing closure.
A second check follows the increment. If the close precedes the increment
in modification order, the increment preserves the closed bit and coherence
requires the second load to see it. Such a request drops its tentative token
and fails. A racing increment before close can still be rejected by that
second check. Classify the increment by the outcome of the operation.
Every accepted increment before close remains counted until its guard drops.
A late tentative increment after an idle observation cannot become a guard.

One admission covers a public Session operation, including internal retries,
prepare, schema checks and other nested steps. The first automatic page is
part of construction. Each later fetch enters separately. A cache wrapper
can perform several separate Session calls or just a local lookup.
[Request completion](COMPLETION.md) details the method boundaries and
typed errors. A rejected Session operation reports `SessionShutDown` in
the relevant error type. A later fetch reports `NextPageError::SessionShutDown`.
Local accessors and buffered reads remain usable.

[Session.antt](Session.antt) proves the closed and racing decisions and two
invariants by induction over every finite ownership history.

* The request tracker count equals live guards plus tentative tokens.
  Issued admissions equal live guards plus dispositions. Observing idle
  after close therefore accounts for every accepted admission.
* The worker tracker count equals registered live futures plus outstanding
  blocking jobs. After registration stops and the tracker reaches zero,
  neither remains. The abort loop visits each target in the taken vector.

For one accepted owner, the first release fixes its disposition. Success,
failure including timeout, and cancellation are mutually exclusive.
Cancellation can discard a response. A page fetch can release its guard
before processing or publishing the response. A disposition concerns
local ownership and permits no inference about remote execution, rollback
or exactly-once server delivery. Rust ownership and the generated drop
checks tie the per-operation rule to the aggregate counts.

## Shutdown boundaries

| Action | What it waits for | What can remain |
| --- | --- | --- |
| `shutdown()` | Closed admission and idle requests, then worker teardown | Caller results, buffered pages and references to closed pools |
| `shutdown_forced()` | Closed admission and worker teardown | Caller guards, racing results and public pager tasks |
| `shutdown_timeout(d)` | Graceful shutdown until the timer wins, then forced shutdown | As for the branch that finished |
| Final drop | No asynchronous wait | Cancellation and socket destruction may still be pending |

Graceful shutdown preserves admitted requests unless another caller forces
teardown. A live caller can succeed even after force if its response is
available. Other calls can see broken connections, closed pools, exhausted
plans, timeouts or a shutdown error. A dropped metadata refresh or USE
channel maps to the shutdown error. Force does not poll caller futures.
A concurrent graceful call can still be waiting for a parked caller to
resume or drop. A timeout returns true if its own graceful future won.
Another caller may have forced the shutdown concurrently. The deadline
includes teardown and supplies no wall-clock bound on return.

Cancelling a shutdown leaves admission closed once it was closed. During
drain the workers may still be running. Once a forced close polls its stop
path it requests cancellation synchronously before suspending. A later call
can resume waiting. All callers share the same terminal state.

## Owners and progress premises

* `BackgroundTasks::spawn` tests the stopped flag and registers under the
  mutex used by stop. A stopped registry drops the unspawned future.
  The [local guard](HANDOFF.md) requests abort if insertion unwinds.
  Shutdown recovers the mutex guard after a panic so it can still
  reach earlier tasks. Compaction discards only finished handles.
  Stop takes the vector under that lock, aborts each handle outside it
  and closes the worker tracker.
  A racing stop may take an empty vector and still has to wait for zero.
  The tracker accounts for task destruction. It does not collect task
  return values. A dropped individual owner requests abort as well.
* The cluster and metadata workers own update processing, control connection
  work and pending fanout. The registry also covers single-connection
  metadata page workers, [pool refillers](POOL.md) and connection routers.
  Refiller destruction publishes Closed even to retained snapshots.
  Router destruction closes the socket and fails outstanding waiters.
  See [metadata](METADATA.md), [connection setup](CONNECTION_SETUP.md)
  and [stream retirement](cancellation_refinement.md). Storage reclamation
  can require later release of snapshots, checkouts and other owners.
* The blocking replica locator uses the tracker directly. It has no abort
  handle. During construction it is awaited before publication. Afterwards
  only a tracked cluster worker can start it. A final executing poll can
  still launch such a job after stop. The parent token bridges that race.
  No new blocking job can start after the last worker exits.
* Public [pager](PAGING.md) workers belong to their receivers. They can
  wait on a full slot without holding a guard. Continued demand or receiver
  destruction is needed to finish them. A pending fetch can delay graceful
  drain. Dropping the cursor requests abort. The latency-awareness updater
  belongs to its load-balancing policy, which can be shared across sessions.
  Session shutdown has no join for these external owners.

[SessionProgress.antt](SessionProgress.antt) uses natural-time eventualities.
It descends finite guard and worker counts under eventual service of each
next release. It takes the finite blocking job count only after worker
teardown. Assume a live executor, delivered wakes, eventual lock access,
finite synchronous work, returning callbacks, normal destruction, no
counter overflow and no leaked owners. Poll the shutdown future through
completion. Graceful drain additionally needs each accepted operation to
finish under its own peer, channel or timer premises or be cancelled.
Pre-close racers must settle. A silent peer or a parked caller can prevent
drain indefinitely. Force requires cancellation service and finite blocking
jobs, independently of peer progress. Final drop only initiates that process.

## Evidence

Run `python3 "$ADAPTERS/session.py" build/check` in the pinned proof environment
after [the selected proof adapter](https://github.com/dkropachev/cpp-contracts/blob/ceef2026098a70c9535e8478208e31174ffa00da/cpp_contracts/scylla/check.py) has produced the ordinary default-feature dev
inventory. Both contract jobs require this check. The command creates
`build/check/session/` with separate source, safety, progress and negative
evidence.

[Source checks](https://github.com/dkropachev/cpp-contracts/blob/ceef2026098a70c9535e8478208e31174ffa00da/cpp_contracts/scylla/session_paths.py) follow the admission branches and both
tracker clones, call operands and await order for shutdown, registry
operations, worker ownership, pager cancellation and refiller drop.
The checker traverses the lowered fresh, resumed and cancellation entries
of 17 request bodies. It requires every accepted Pending path to retain the
guard and every normal Ready or cancellation exit to release it once.
Reviewed spans constrain opaque accessors, configuration and library calls.
The driver passes the three extracted admission decisions to the safety
model. Both AnTT kernels replay all named positive and counterexample
theorems. Source correspondence is a separate structural check. Neither
the temporal premises nor whole-program executable refinement are proved.

[Controls](https://github.com/dkropachev/cpp-contracts/blob/ceef2026098a70c9535e8478208e31174ffa00da/cpp_contracts/scylla/test_session.py) change compiler paths and retain countertraces.
Ignoring the second check admits after precheck, close and token increment.
Losing a worker handle leaves a pending peer wait even with a fair executor.
Separate cycles omit caller, timer, receiver, blocking job or executor
service. Every altered safety statement must fail at its named theorem.

Run the stable regressions with the prepared experiment lockfile. The
last command requires the standard three-node integration cluster.

```sh
cargo +stable test --locked -p scylla --lib --features metrics -- shutdown_tests background_tasks paging_tests
cargo +stable test --locked -p scylla --test integration session::shutdown
```
