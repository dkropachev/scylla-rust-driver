# A request across timeout, a late reply and shutdown

These candidate requirements for [#117](https://github.com/dkropachev/scylla-rust-driver/issues/117)
apply to one connection and one generation of each stream ID. They await
independent review.

## Ownership and progress

The [router](../../scylla/src/network/connection.rs) reserves writer
capacity before assigning a [stream](../../scylla/src/network/connection/stream_slots.rs).
A cancelled queue wait must return any grant without sending a frame.
An unsuccessful scan must return the permit. A successful claim must
change only its selected bit. Clearing an ID must preserve all bits in
the keep mask. The inline atomic contracts describe a single operation
at its linearization point. Concurrent claims may change the word again.

Submission transfers the frame to the writer. From then on, cancellation
of a waiting request retains its ID even if the writer has yet to run.
Publish the orphan and record its age before calling out to the executor.
Never run a waker's destructor under the slot lock. Code called from that
destructor can reenter the connection.

For each live waiter, the first response or shutdown error wins.
Publish it before waking the latest registration. Leave that value in
place until the waiter takes it or drops. A late response to a cancelled
waiter must retire the orphan without notifying the next generation.
Shutdown forbids live reuse on that connection and can retain an orphan
until the last owner drops the storage.

## A finite trace

The [paused-clock test](../../scylla/src/network/connection/stream_slots/termination.rs)
polls the submission future and router, inspects OPTIONS frames on a
duplex stream and returns SUPPORTED frames. The mask is the first bitmap
word. Each wake count belongs to the current waiter on the named ID.

| Event | Mask | Required observation |
| --- | --- | --- |
| Submit A, cancel a second sender in the full queue | 1 | Only A writes, on 0 |
| A times out after one second | 1 | Retain 0 |
| Submit B | 3 | B writes on 1 |
| Deliver A's late reply | 2 | No wake for B |
| Submit C and deliver B's reply | 3 | C writes on 0, only B wakes |
| Drop the router | 3 | Only C wakes |
| Consume B then C | 1 then 0 | B succeeds on 1, C receives a broken connection error |

Run with the [verification lockfile](../README.md) from the repository root.

```sh
cp contracts/baseline.lock Cargo.lock
git apply contracts/experiment.patch
RUSTFLAGS="--cfg scylla_unstable" cargo test --locked --all-features -p scylla --lib network::connection::
```

In separate builds, suppress the wake in `StreamSlots::complete`, release
the ID on timeout, or skip `RouterGuard::drop` cleanup. The trace must fail
at B's wake count, A's reservation, or C's wake count respectively.

## Premises and open proofs

The executor serializes polls and destruction, delivers issued wakes and
eventually polls runnable tasks. Lock acquisition, callbacks and individual
I/O polls finish. Writer admission and any blocked event delivery need
queue service or closure. The reader must yield between bounded bursts
of ready frames so the writer and monitors can run.

When the writer uses a millisecond coalescing delay, an admitted request
can still be in the local buffer. Each armed delay needs timer service
before the writer can check the queue again. A peer cannot reply to bytes
it has yet to receive. The scheduler, wake and peer premises on
`RouterHandle::send_request` leave this step open.

The [coalescing test](../../scylla/src/network/connection/stream_slots/termination.rs)
sets a four-millisecond delay. Stream 1 joins the queue while the writer
buffers stream 0. The first expiry lets the writer dequeue 1 and start
another delay. Both slots stay reserved and the peer sees no bytes at
three and seven milliseconds. After the second expiry the peer receives
both OPTIONS frames and replies in reverse order. Each waiter releases
its own slot. This trace covers one batch with a paused clock.

Each due orphan-count check needs a running clock and timer service.
With a finite lifetime, a recorded orphan must retire or cause expiry
while the monitor remains live. These obligations start at a scheduled
check or an orphan insertion. A healthy idle router may run indefinitely.
Neither timer requires a response from the peer.

A live untimed request still needs a matching reply or detected failure.
See [silent peers](silent-peer.md), [single-reply attribution](stale-responses.md)
and [scheduling](starvation.md). The trace and local bitmap equations leave
the concurrent protocol, timer triggers, callback behavior, complete
feature inventory and executable correspondence open. A generic temporal
composition theorem alone cannot certify these paths.

## Regression checks

The [cancellation test](../../scylla/src/network/connection/stream_slots/tests/runtime_trust.rs)
drops the last waker reference during cancellation. Its destructor uses
`try_lock` to observe the orphan and its tracker entry without blocking,
then delivers a late reply. In the initial implementation it could not
acquire the slot lock. The caller now drops the old slot contents after
publishing the transition and releasing both locks.

The [reader test](../../scylla/src/network/connection/reader_tests.rs)
offers two bursts of ready frames followed by a live reply and EOF.
The original reader reached EOF on its first poll. It now charges the
[cooperative budget](../../scylla/src/utils/poll_budget.rs) before each
frame, including ignored streams and events. After each burst it requests
a wake and returns control to the router. This bounds frames started per
poll. It places no bound on elapsed time or scheduling delay.
