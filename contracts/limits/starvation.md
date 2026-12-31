# When a live request can stop making progress

Set the [verifier environment](../README.md#running-generic-source-linked-verification) before running the commands below.

[Issue 216](https://github.com/dkropachev/cpp-contracts/issues/216)
rejects the claim that every live request eventually returns even if its
task can be starved or a required resource can stay unavailable forever.
Consider one uncancelled invocation of
[`RouterHandle::send_request`](../../scylla/src/network/connection.rs)
without a timeout. Other tasks can continue in both executions.

* **Saturated queue.** The first submission fills a one-place writer
  channel. The next call gets `Full`, queues a reservation and returns
  `Pending` without allocating an ID. Keep the receiver alive and never
  drain it. Each additional poll can return `Pending` with the same queue
  and slot ownership. Repeat forever, even giving the waiter a poll on
  every turn. Scheduling alone cannot supply a permit.
* **Starved task.** Let the receiver drain the channel, deliver the wake
  and poll the waiter so it submits and registers its response waker.
  Publish a matching response, invoke the waker and deliver it to the
  executor. Now schedule only other tasks. The result stays in the slot
  and the task stays runnable. No one performs the poll that returns it
  to the caller. The same stall can occur at a delivered grant before
  submission.

Repeating the final delay preserves the state that prevents completion.
The first trace violates queue service alone, the second violates
scheduling alone. Losing a wake **before** it marks the task runnable is
a different trace. Fair service of runnable tasks permits that waiter
to sleep forever.

## Conditional guarantees

The [waker relation](https://github.com/dkropachev/cpp-contracts/issues/141)
covers one owned wait and allows cancellation. The
[request transfer](../boundaries.toml) from
[issue 142](https://github.com/dkropachev/cpp-contracts/issues/142)
specializes it to live calls.

| Transition | Progress needed on this path |
| --- | --- |
| First poll to reservation | An immediate permit or closed channel needs no receiver service. A queued waiter needs enough FIFO service to reach its place, or closure. A suspended waiter also needs wake delivery and scheduling. |
| Issued wake to next poll | The live task becomes or remains runnable. The executor retains that fact across coalescing and eventually polls this continuously runnable task. An active poll that sees the result needs no extra wake. |
| Submitted stream to publication | A live connection needs matching decoded input for this generation. If broken, the router must detect failure or its guard must be dropped. An already closed slot needs neither. Publishers and earlier steps in the finite shutdown scan must obtain their locks. |
| Published result to caller | The winning response or error must survive until the poll consumes it. The poll needs its slot lock and, when asleep, the handoff above. This phase needs no more queue or network service. |

These are eventual, path-specific premises. The proofs require no
uniform time bound or global round-robin schedule. The selected workers
must get CPU time for finite sections. The channel must preserve each
waiter's place and grant, locks must publish on handoff and the task must
stay live. Assume valid frame attribution, normal execution, available
memory and terminating library calls, callbacks and cleanup except for
the modeled waits. A poisoned mutex, process abort or stopped runtime
falls outside the result. A grant alone does not imply submission.

### A separate allocator obligation

In the [original allocator](https://github.com/dkropachev/scylla-rust-driver/blob/92a398bd935d2c5048ae7e9bf0a100b57e528926/scylla/src/network/connection/stream_slots.rs#L169-L200)
a caller can have a permit and keep running inside a single poll. Suppose
it sees an empty bitmap word. A competitor claims bit 0 first. The
caller's atomic operation then observes 1 and selects bit 1 next.
Another request claims bit 1 and the owner of bit 0 completes and releases
it. The caller now observes 2 and selects bit 0. A competitor claims bit
0 and the owner of bit 1 releases it. The caller observes 1 again.
Repeat with enough channel and response service for the competitors.
Neither word is full and every claim by the caller loses.

The [response graph](https://github.com/dkropachev/cpp-contracts/blob/41ef4f5d83b1a04c7452207bf217bd48d70bc2f4/cpp_contracts/scylla/request_refinement.py) admits this
`allocate → lost-race → allocate` cycle with **all** current fairness sets
satisfied. It occurs before the submitted trigger. Extending the trigger
back to allocation would need a driver argument such as bounded attempts
or fair admission, tracked in
[issue 162](https://github.com/dkropachev/cpp-contracts/issues/162).
Giving the task more polls cannot resolve a loop inside one poll.

## What a policy can change

A fail-fast admission policy could reject a full queue on the first
poll. Reserved capacity can protect a class of requests while its
reservation lasts. FIFO admission prevents bypass only if enough capacity
returns. Neither a reservation nor a fair queue can make a stopped
provider serve work.

The [configured timeout](cooperative-deadlines.md) can end the caller's queue wait
without a free permit. Its clock and timer must advance, the wake must be
delivered, the executor must run the caller, polls must return and
cleanup must finish. Expiry while queued leaves no stream. After send,
timeout can leave an orphan. A watchdog with independent resources and
scheduling can report a stalled executor to a separate observer. It
cannot force a return in a task that never runs.

## Replay

From a clean experimental checkout, use the verifier at
[`contracts/verifier.rev`](../verifier.rev) and the
[generic verification setup](../README.md#running-generic-source-linked-verification).

```sh
cp contracts/baseline.lock Cargo.lock
git apply contracts/experiment.patch
cargo +stable test --locked -p scylla --lib stream_slots::tests
cargo +nightly-2026-08-20 miri test --locked -p scylla --lib starvation
mkdir -p build
"$CONTRACTS_SCYLLA" scylla collect build/stalls --rustc-wrapper "$VERIFIER/rust/driver/target/debug/cpp-contracts-rustc-driver"
python3 "$ADAPTERS/test_request_refinement.py" build/stalls/scylla/inventory.json --cql build/stalls/scylla-cql/inventory.json
```

The [Rust tests](../../scylla/src/network/connection/stream_slots/tests/starvation.rs)
exercise finite prefixes using the real submission and response futures,
a controlled receiver and a manually scheduled waiter. They resume
service to check ID assignment, response consumption and release. A
paused-clock test also cancels the queue wait without draining the
channel and checks that the next permit is available once drained.

The [replay test](https://github.com/dkropachev/cpp-contracts/blob/41ef4f5d83b1a04c7452207bf217bd48d70bc2f4/cpp_contracts/scylla/test_request_refinement.py) checks two omitted
premises for the waker, three for capacity, five for response and three
for repoll. For each trace it follows actual graph edges from the
initial state through the trigger, checks that the outcome never occurs
after the trigger, and verifies that the cycle returns to its start.
Every remaining fairness set contains a recurring edge. Only the
omitted set lacks one. Repeating the cycle gives an infinite witness.

These are diagnostics over compiler-derived graphs. To check the
positive transfers with both AnTT kernels, use the
[generic verification commands](../README.md#running-generic-source-linked-verification)
in the pinned proof image. The Rust compiler, extraction and source
adapters remain trusted. This result covers selected source paths and
makes no claim about executable preservation.
