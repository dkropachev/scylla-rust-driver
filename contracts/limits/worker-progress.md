# Pool, metadata and page worker progress

These candidate requirements for [#118](https://github.com/dkropachev/scylla-rust-driver/issues/118)
await independent review. Each guarantee starts with one accepted operation.
A healthy session can serve another operation indefinitely.

## Transitions and ownership

| Operation | Transitions while running | Cancellation and shutdown |
| --- | --- | --- |
| [Pool](../../scylla/src/network/connection_pool.rs) | Register for publication before checking initialization. A successful open publishes a usable member. Exhaustion publishes an error. The refiller can retry after a policy delay. | Cancelling one waiter leaves the others registered. Dropping the refiller publishes closure before notifying everyone and retires its connections. A later lookup must see the closed pool. |
| [Refresh](../../scylla/src/cluster/metadata/worker.rs) | Admission → bounded channel → next eligible full fetch → merged update → publication or error → one response per live requester. An earlier snapshot cannot answer a later request. | Cancellation releases the caller's admission. Losing the consumer must release any queued reply senders. A worker that is already merging owns the update until it finishes. |
| Partial fetch | The [worker](../../scylla/src/cluster/metadata/worker.rs) can have a client routes fetch, a topology fetch and a schema fetch in flight. Every continuously ready slot must get a turn within three partial completions, even if another slot refills. | A full fetch can subsume the partial work. A connection change can replace it. A losing poll alone must preserve all unfinished fetches. |
| [Page](../../scylla/src/client/pager.rs) | Admit one fetch → await reply → release admission → hand off one page → repeat if more pages remain. The receiver owns the worker handle. A full slot delays delivery without retaining the request guard. | Dropping the pager closes the slot, releases buffered data and aborts the worker. Wake, clone and destructor callbacks must run outside the slot mutex. |
| [Shutdown](../../scylla/src/client/session.rs) | Close admission → wait for admitted callers → abort tracked workers → wait for their destruction. | Force skips the caller wait. The caller still owns its guard until completion or drop. A cancelled shutdown can resume by calling shutdown again. |

A reconnect delay or keyspace timeout that cannot be added to the current
clock must leave the worker running and cancellable. A long delay must
neither wrap to an immediate retry nor unwind the worker.

## Progress premises

Runnable tasks are polled again, wakes reach their tasks, the clock advances
and due timers run. Individual polls, destructors, application callbacks,
blocking jobs and lock acquisition finish. The outer worker races must
eventually select a continuously enabled branch. A random starting index
alone provides no bound on that wait. A live fetch needs a reply, failure,
timeout or cancellation. A page consumer must take another item or close.
A pending refresh needs the metadata and cluster workers to service the
request or close their channels.

These assumptions permit per-request progress. They do not imply that
an endless page sequence terminates, a silent peer replies or a parked
caller releases its guard. See [scheduler assumptions](starvation.md) and
[cooperative deadlines](cooperative-deadlines.md).

## Checks

Use the [verification lockfile](../README.md) and run these checks from
the workspace root.

```sh
RUSTFLAGS="--cfg scylla_unstable" cargo test --locked --all-features -p scylla --lib -- \
  connection_pool::tests::generations metadata::worker metadata::merge_channel \
  slot_channel::tests session::paging_tests session::shutdown_tests
```

- Register three initialization waiters and cancel the middle one. The
  cancelled waiter must release its registration. Closing the pool must
  wake both survivors. A new waiter must immediately observe closure.
- Stall a refresh and add 34 callers, exceeding the 32 queued entries.
  Cancelling one queued caller and one sender leaves 33 admissions. Force
  stops the tasks. Observing the first error leaves 32 admissions. The
  remaining callers must each get a shutdown error before drain returns
  with zero admissions.
- Hold page one unread. Page two fills the slot and page three waits to
  publish. Graceful shutdown must finish with zero admissions and zero
  tracked tasks. The three rows remain readable in order. Attempting the
  next page reports shutdown once and ends the stream.

The initial implementation can overflow pool timers, replace a waker while
holding the page mutex, retain a pending metadata reply after receiver
drop and repeatedly favor a replenished client routes fetch. The tests in
the corresponding fixes reproduce each failure on the initial runtime.

The [pool tests](../../scylla/src/network/connection_pool/tests/generations.rs)
exercise `Duration::MAX` after a failed connection attempt and during a
keyspace switch. Both previously unwound on clock addition. The pool now
uses Tokio's timer deadlines, stays responsive to shutdown during backoff
and releases the switch reply sender on cancellation.

The [page slot tests](../../scylla/src/client/pager.rs) replace a registered
waker on each side. The last destructor previously observed a locked slot.
Both endpoints now copy and discard registrations outside the mutex. A
dropped receiver also releases the unread page without waiting for another
worker poll. Dropping the sender still leaves a buffered page readable.

Previously an idle metadata publisher could keep the queued response
senders alive after the cluster worker had stopped. The [merge channel](../../scylla/src/cluster/metadata/merge_channel.rs)
now releases the update on receiver drop or when a concurrent merge
finishes. Two queued refreshes and a receiver dropped from inside the
merge callback exercise both paths. The channel takes ownership of the
pending update while merging outside the slot mutex. A receive polled
inside the callback must wait for the finished update. Receiver drop and
publication check the same closed flag under the same lock.

In the [partial fetch test](../../scylla/src/cluster/metadata/worker.rs),
a fresh client routes fetch can start before the next poll. The fixed
scan order previously returned three client routes results, leaving both
other ready fetches untouched. The worker now resumes at the next slot
and returns one result of each kind over the same three polls.

The page receiver constructor checks both field transfers. The async
annotations declare response assumptions. Local transfer and exit proofs
cannot certify service order, cross-task cancellation or resource drain.
The full transition proofs, feature combinations and executable evidence
remain open. The pinned verifier also lacks the necessary transfer rules
for allocated pool construction and nested optional metadata state.
