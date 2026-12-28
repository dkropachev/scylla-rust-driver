# Stream cancellation and retirement

Set the [verifier environment](README.md#individual-proof-adapters) before running the commands below.

`verify_cancellation` checks the ordinary scylla request path for an arbitrary
nonnegative stream ID on one connection. It produces two claims.

* **Generation safety** holds without fairness. Until the old reservation
  has reset its slot and cleared its bit, another claim cannot win.
  Final storage destruction ends ownership without making that storage
  available for reuse.
* **Retirement** starts when destruction begins with a stream or a release
  is in progress. With the progress premises below, that reservation reaches
  its clear or storage destruction. Cancellation before allocation owes no
  release. The proof gives no elapsed time bound.

## How the code determines ownership

The adapter reuses the [request path checks](request_refinement.md) for
permit transfer, submission, registration, ID arithmetic, segment lookup,
shutdown visibility and reader dispatch. Its own checks follow the
`StreamSlots::new` result into an `Arc<RouterHandle>`, the cloned Arc into
the router guard and the original Arc into the connection. A request and
reader borrow the same storage. The adapter checks observed callers of
mutating slot operations and rejects a custom destructor on storage or
the response future.

The outer and boxed coroutine certificates separately check saved values,
resumption and generated drop paths. The outer unpolled frame drops its
request. The boxed reservation drops its Tokio waiter and captured request
without a stream. At response suspension, the frame destructor drops the
pinned `ResponseFuture`. The checked submit and poll paths establish that
the stream field holds exactly one `AllocatedStream` until a ready poll
takes it. Rust structural drop then invokes its destructor once. A ready
poll instead consumes the stream, forgets that destructor and releases once.

The slot lock orders publication and destruction. Each row below records
the state visible after the critical section. If an operation blocks inside
it, the reservation stays held. No competing slot operation can observe
a partial tracker update.

| First operation | Slot and tracker | Next step |
| --- | --- | --- |
| Drop while waiting | Orphaned, both indexes contain this ID and one timestamp | Keep the bit set |
| Late response | Take the orphan, remove both index entries using the stored timestamp | Unlock, then release |
| Response or shutdown while waiting | Ready with the response or failure | A ready poll or drop resets the slot and releases |
| Shutdown after orphaning | Orphan and bit unchanged | A matching late response or final storage destruction retires it |

The old callback can still be running while a new generation uses the ID.
The wake follows unlock and has no remaining write to the slot or bitmap.
The relation conservatively permits a late completion even after channel
closure while storage is still alive. A new allocation observing closure
can succeed but starts in `Ready(Err)`. No open waiter is installed there.

The finite graph retains the first generation and a reuse flag. Each new
winning claim renames its fresh generation to current. Earlier generations
have no owning handle or release left. This allows indefinitely many reuse
cycles. Other IDs use distinct slots and bits. Their lock contention, failed
claims and unrelated activity can delay a transition indefinitely.

## Premises and limits

CQL identifies a stream by ID alone. The protocol must deliver only matching
frames on this connection, at most once, with no stale frame after reuse.
A negative witness replays an old packet against the new waiting slot.
The real completion branch would accept it. The request checks separately
bind the serialized header. This claim starts from the ID passed to
`set_stream` and a decoded frame supplied to the reader.

Safety uses normal Rust execution without panic, abort, poison or allocation
failure, exclusive polling and dropping, structural destruction, Arc and
collection semantics, Tokio permits, waker contracts and Rust memory rules.
No step must eventually occur for safety. For progress each of the following
premises has a separate omission cycle.

| Premise | What may otherwise stall |
| --- | --- |
| delivery | No matching late frame, failure or guard cancellation reaches the router |
| locks | The late handler waits indefinitely for slot or tracker access |
| drop-locks | The destructor or finite shutdown scan cannot acquire a lock or finish a library call |
| teardown | After closure the last owner keeps the allocation alive forever |
| schedule | A worker stops after unlock before its atomic clear |

The trusted Python adapter interprets the selected source and MIR with
rustc and the extractor. AnTT checks both frame certificates and the
resulting relation, safety and temporal transfer with both kernels.
This scope excludes compiler preservation, arbitrary unsafe callers,
whole-driver liveness and network implementation verification.

## Replay

Use the matching verifier and freshly extracted ordinary scylla inventory.
Omit both optional flags for the source, graph and mutation checks alone.

```sh
python3 "$ADAPTERS/test_cancellation_refinement.py" "$INVENTORY" \
  --lock "$VERIFIER/environment/toolchain.lock.json" --kernels build/cancellation-proof
cargo +1.101.0 nextest run --locked --all-features -p scylla --lib stream_slots_cancel
cargo +nightly-2026-08-20 miri test --locked -p scylla --lib stream_slots_cancel
```

The cancellation report includes the frame receipts, selected guarded
effects, four safety witnesses and the five omission cycles. Replay the
cycles using edge IDs in the adjacent `spec.json`. The Rust tests exercise
IDs 63, 64, 127 and 128, reuse during an old wake, late completion after
closure, and final destruction with a remaining orphan.

## Individual orphan lifetime

The default count monitor tolerates up to 1,024 old orphans. A single
unanswered request can remain reserved for the life of its connection.
An enabled `ConnectionConfig::orphan_lifetime` adds an independent
monitor. Both control and regular connections forward this option. This
claim starts with the connection configuration. Session policy selection
belongs to the [execution limits check](EXECUTION_LIMITS.md).

The lifetime starts when the destructor records the cancellation under
the tracker lock. It includes time waiting to write a queued frame.
Cancellation while reserving channel space has no stream. Dropping an
already published response clears its bit without starting a timer.

* With `None`, the router runs only the existing count check.
* With `Some(limit)`, including zero, the monitor checks the oldest
  timestamp under the tracker mutex. If its age reaches or exceeds the
  limit, the monitor returns `OrphanLifetimeExceeded(limit)`. The router
  closes the transport, fails all remaining waiters and reports the
  failure to the connection owner. A competing terminal error can win
  first. Responses already published survive shutdown.
* A matching late reply can win the tracker lock and remove the orphan
  before the check. The monitor resamples the index after each timer
  wake. It never uses a remembered ID to close or release a stream. If
  expiry wins, the orphan remains reserved through transport destruction.
  The new transport has independent storage even when it uses the same
  numeric ID. Connection replacement depends on pool service.

The watcher initializes one notification before its first snapshot.
A cancellation already committed under the mutex is visible to that
snapshot unless a matching reply already retired the orphan. A later
insert observes the initialized signal through the same mutex handoff.
The destructor releases both locks before invoking the wake. A single
watcher and a stored permit cover a notification arriving between an
empty snapshot and waiter registration. Coalescing is safe because
every wake rescans the entire ordered index by taking its first entry.

### Conditional bound

Let B be the insertion time and L the common lifetime. If the orphan
is still present, the first timestamp F is at most B. A running sleep
based on an older snapshot also has F at most B. For a positive delay
computed at S, the sum of S and `L.saturating_sub(S - F)` is F + L.
Later inserts cannot increase the deadline of an existing entry. Once
time reaches B + L the next locked check either sees that the chosen
entry has gone or returns a terminal error. Zero makes an orphan eligible
at the first check. It does not force synchronous teardown in Drop.

Eventual retirement requires a common advancing clock, notification and
timer delivery, fair scheduling, finite polls and library calls, mutex
service, completion of an unlocked release and eventual relinquishment
of the last storage owner. A silent peer need never send another byte.
The safety premises above still apply, especially matching responses.
An indefinitely retained connection handle can keep its closed storage
alive even after the transport has gone.

A numerical bound additionally needs the following finite service caps,
all in the same monotonic clock units.

* A bounds registration to notification and sampling to arming a sleep.
* P bounds timer rounding and delivery, wake delivery, scheduling and
  lock acquisition up to the next sample from readiness. It also covers
  an active monitor between polls, including the aggregate check.
* C bounds the remaining late-handler clear or the error, scan, transport
  teardown and final storage destruction suffix.

For the last wait crossing B + L, either the watcher is active, waiting
for the signal, or sleeping until an earlier or equal deadline. The
sample occurs by B + L + A + P. Retirement follows by B + L + A + P + C.
An earlier matching response or shutdown uses the same suffix cap. Without
these additional caps the result is eventual progress only. The duration
setting alone provides no real-time guarantee.

### Evidence

The normal source job in the [experiment instructions](README.md) includes
the following checks in `build/check/retirement/`.

* `age/report.json` checks the age arithmetic, observation cases, bound
  and progress composition through both AnTT kernels. Counterexamples
  cover selecting the newest timestamp, expiring early and relying only
  on an aggregate count.
* `paths.json` records the compiler routes and resumes for both waits,
  the joined monitors and the router, plus the generation proof's
  ownership evidence. The adapter checks the selected option, notification
  after unlock, oldest index entry, saturated subtraction, rechecks and
  error handoff. It pins the aggregate monitor separately.
* `lifetime/spec.json` projects a tracked generation onto the wait at its
  deadline and the two safe retirement suffixes. `lifetime/report.json`
  retains both kernel checks. `binding.json` retains a stalled cycle for
  each omitted service premise. The summary records compiler mutations,
  including missing wakes, wrong age and premature release.

This reduction trusts the ordinary dev compiler extraction, Python
adapter, clock, Tokio notification and timer contracts, futures polling
and the earlier storage and publication assumptions. The temporal model
alone supplies no source or executable correspondence. The numerical caps
must come from the environment.

Run the focused checks in a clean stable checkout. The tracing timestamp
needs access to the host clock under Miri. The large count sweep runs
in the stable suite.

```sh
cargo +stable test --locked -p scylla --lib stream_slots
MIRIFLAGS=-Zmiri-disable-isolation cargo +nightly-2026-08-20 miri test --locked -p scylla --lib orphan_expiry -- --skip lifetime_does_not_depend_on_the_aggregate_threshold
```
