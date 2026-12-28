# Execution profiles and observers

Set the [verifier environment](README.md#individual-proof-adapters) before running the commands below.

## Which settings reach a request?

In the ordinary dev builds, including the build with `metrics`,
`Session::connect` validates the builder's cloned config before setup.
An empty seed list gives `EmptyKnownNodesList` first. Otherwise a present
zero keepalive interval gives `IllegalConfig`. Inconsistent schema fetch
options and an explicitly shorter client metadata timeout produce warnings.
Validation can succeed and connection setup still fail. Unstable client
routes add restrictions outside these builds.

The builder sets the default **handle**. A statement handle takes priority.
One `ArcSwap::load_full` on the selected handle supplies all profile fields.
The load may race a store, so either linearized version is permitted. The
load occurs during execution, potentially after admission and input work.
It need not coincide with future creation. A request retains an immutable
Arc or copies of its settings and cloned policy Arcs. A remap via any
handle clone changes later loads. It cannot replace these retained values.
The mutable state of a policy behind a selected Arc is a separate concern.

| Setting | Fresh profile | Effective value |
| --- | --- | --- |
| Consistency | LocalQuorum | Statement if set, otherwise profile. An authorized retry may subsequently change it. |
| Serial | LocalSerial | Statement `Some(None)` clears the phase. Unset inherits the profile. |
| Request timeout | 30 seconds | Statement `Some(d)` wins. Statement `None` inherits. Profile `None` disables this timer. |
| Load balancing | DefaultPolicy | Statement policy if present, otherwise profile |
| Retry | DefaultRetryPolicy | Statement policy if present, otherwise profile. New retry session per fiber on first error. |
| Speculation | Disabled | Profile only, gated by the idempotence declaration |
| Idempotence, history and CQL tracing | Statement settings | False, absent and false on a fresh statement |

Builder setters replace individual fields, including explicit absence.
A builder copied from a profile initially retains all fields. The default
handle comes from the same field defaults. Query, prepared execution,
bound execution and batch use the selected settings. For a batch the
batch config supplies them. Manual calls load afresh for each page.
The first and background pages of an automatic pager share the initial
settings. Each page has its own runner, plan and retry state. See
[consistency](CONSISTENCY.md) for changes within a page.

The internal fixed-connection pager takes its regular and serial
levels from the connection path and its timeout from the prepared
statement or its optional profile. It uses fallthrough, no load-balancing
feedback and no metrics, speculative policy or history. Control queries
set a timeout on a per-use prepared clone. The client override wins,
otherwise the server override plus a saturating one-second margin applies,
or 30 seconds when both are absent. Standalone preparation, metadata
setup, schema agreement, keyspace switching and connection creation
have their own controls outside the session statement profile.

## Observation points and prefix rules

* Before the first poll or after pre-runner failure, the history prefix
  may be empty. When enabled, request history starts with a fresh request ID
  before the inner timer. A zero duration still allows the initial child
  poll. A ready child wins.
* The original fiber has no speculative ID. An extra polled fiber gets a
  fresh ID for this request when history is enabled and records a speculative
  execution on the span. Picking a target, exhausting credit and failing to
  get a connection do not count as attempts for history or request metrics.
* After acquiring a connection the driver records its shard, increments
  the attempt counter for unpaged, manual or automatic work, samples the
  clock and starts attempt history with the request and optional fiber IDs.
  This opens a fresh attempt ID before sending. An attempt can end without
  any bytes on the wire.
* Both tracing branches run the same attempt closure. When enabled, the
  client span covers each poll and drops its entry guard before returning
  that poll's result. On success the driver offers elapsed milliseconds to
  the histogram, logs attempt success and gives load-balancing feedback.
  A histogram error is discarded. On error the driver counts a failure,
  gives feedback, obtains the retry decision and reports the error and
  decision together. Both retry decisions increment the retry counter
  even when the next attempt never starts.
* A completion closes only its corresponding open ID, at most once.
  Ignoring a write error yields an attempt error and a request success.
  With history enabled, the wrapper reports one matching success or error
  on normal completion before response processing. Later public errors
  remain possible.
* Inner expiry counts one timeout and closes the request with an error.
  Pending attempts can retain unfinished IDs. Dropping a speculative loser
  generates no attempt completion. Dropping the runner, including by an
  [outer timeout](EXECUTION_LIMITS.md), generates neither a request
  completion nor an inner timeout increment. Already recorded events remain.
  A final hook panic can prevent delivery even after recording a completion.
  None of these local observations establishes server execution.
* The metrics-disabled build calls no-op sinks. With metrics enabled,
  counters are relaxed atomic increments and totals also mark the rate
  meter. The proof covers update sites, excluding coherent multi-counter
  snapshots, numeric overflow and accuracy of the meter or histogram.
  Client tracing is distinct from the CQL tracing bit. The latter can
  change server work and return a trace ID. Hold it fixed for isolation.

## Callback premises and limits

For isolation compare executions with the same settings apart from passive
hooks, input and external choices. Match target and retry decisions,
serialization, random choices, server replies, scheduling, cancellation,
deadline races and speculative winners. State includes every value that
can affect the subsequent functional result, including errors. Independent
observer storage, metrics and history are excluded. The proof erases each
passive step by induction over arbitrary finite prefixes. Matching clocks
means matching relevant decisions. Equal elapsed times are unnecessary.

| Extension | Contract and possible effects |
| --- | --- |
| History listener | Generate fresh IDs, preserve request state, use the supplied parent and completion IDs and record only corresponding events. ID reuse or a poisoned collector can lose correlation. |
| Tracing subscribers, formatters, metrics sinks | Finish each entry, callback and drop normally with private effects. Lock contention and synchronous work can delay the poll and change the next timer observation. |
| Plan, target selection, load-balancing feedback, retry and speculative policies | Active code. Order, consistency, suppression of errors, replay and launch timing can change the result. The percentile policy reads the histogram and defaults to 100 ms on error. |
| Serialization, deserialization and other user implementations | Active code. Require the specified conversion or error and normal termination. Side effects can affect later callbacks. |

Each synchronous invocation, construction, reset and drop must return
normally for a normal return guarantee. Reentry is permitted only under
the same conditions, without repolling the same future, waiting on it,
forming a lock cycle or changing relevant state. Remapping a handle can
be safe for this request's selected values and still affect other requests.
The driver does not catch listener panics here. An unwind can interrupt
delivery even after success, abort can terminate the process and a worker
panic can end background fetching. A blocking hook can prevent a ready
timer from being observed. The final hook is outside the inner timer.
The [runner premises](TIMEOUT.md) and [finite-work conditions](RETRY.md)
remain necessary for progress. No uniform latency bound follows.

## Evidence and replay

The normal [proof job](https://github.com/dkropachev/cpp-contracts/blob/0030f3ba3d1d36a563bccb6350668dab47be6418/cpp_contracts/scylla/check.py) compiles both ordinary inventories at one
clean revision. [Profile checks](https://github.com/dkropachev/cpp-contracts/blob/0030f3ba3d1d36a563bccb6350668dab47be6418/cpp_contracts/scylla/profile_snapshot.py) reuse the attempt
and pager data-flow checks and compare exact setter effects, fallback
expressions and retained values. [Event checks](https://github.com/dkropachev/cpp-contracts/blob/0030f3ba3d1d36a563bccb6350668dab47be6418/cpp_contracts/scylla/observer_events.py) follow
MIR branches, identifier and argument origins, resumes and returns. They
generate the next observable edges per fiber and per wrapper independently.
Discarding unobserved control flow can merge paths. Both builds have the
same set of projected edges. That comparison alone cannot establish
identical histories, multiplicities or interleavings. Matching external
choices is an explicit premise of the separate erasure theorem. A request
can contain multiple interleaved fibers. No global ordering across requests
is claimed.

The pinned compiler and extractor, adapters, reviewed bodies without
scalar effects, standard library, ArcSwap linearizability and Tokio's
poll contract remain trusted. The selection proof concerns the normal
compiled paths, with body review for opaque expressions, macros and
async captures. It excludes executable preservation and arbitrary user
implementations. [Source mutations](https://github.com/dkropachev/cpp-contracts/blob/0030f3ba3d1d36a563bccb6350668dab47be6418/cpp_contracts/scylla/test_observers.py) run after selection,
including reversed timeout precedence, a second request completion and
a missing attempt-success event in the metrics-enabled projection alone.

The prefix theorem counts distinct IDs per listener and request, assuming
each completion consumes the corresponding live ID. The sum of closed
and unfinished attempts equals all starts. Kernel witnesses retain an
unfinished attempt after inner timeout, after caller drop and after a
different speculative attempt wins. The count abstraction does not
establish uniqueness for an arbitrary listener.

Run these commands in a clean checkout with the locked dependencies,
using the configured integration cluster for integration tests and the
[proof image](README.md) for the final command.

```sh
cargo +stable test --locked -p scylla --lib callback_tests
cargo +stable test --locked -p scylla --features metrics --lib callback_tests
cargo +stable test --locked -p scylla --test integration session::profile_observers
cargo +stable test --locked -p scylla --features metrics --test integration session::profile_observers
python3 "$ADAPTERS/check.py" /driver/build/check --verifier /workspace
```

Inspect `observers/binding.json` for source checks, feature configurations,
edges and rejections. `observers/model/report.json` contains the independent
model verdict, premises and kernel logs for [Observers.antt](Observers.antt).
The two kernels check the event table, precedence, snapshots, erasure,
conditional progress and countermodels. A model receipt alone establishes
no Rust correspondence. The cluster test records the actual level passed
to the retry policy after reentrant remapping, then catches a listener
panic after a successful server response.
