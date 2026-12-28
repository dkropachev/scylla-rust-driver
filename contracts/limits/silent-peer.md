# What a silent server leaves unknown

[Issue #211](https://github.com/dkropachev/cpp-contracts/issues/211)
rejects a universal claim. Even a live, fairly scheduled client cannot
always obtain a definitive server result for an untimed request. A local
timeout also leaves open whether a write took effect.

## Two executions with the same client observations

Take a single unpaged INSERT on a healthy connection. The writer has
flushed it on stream `s`. There is no speculative attempt, independent
status lookup, cancellation, keepalive or transport failure signal.
The client clock runs and every poll finishes. Choose any finite time
`T` after submission.

| Event | Silent peer | Delayed success |
| --- | --- | --- |
| After the write | Peer discards the query and leaves the connection open | Peer applies the query and withholds the reply |
| Through `T` | No incoming bytes, EOF or failure | No incoming bytes, EOF or failure |
| After `T` | Silence continues forever | Peer sends `RESULT VOID` on `s` |

Fix the same client scheduling and random choices through `T`. The peer's
private actions differ, but the client sees identical inputs. If the
client decides at any finite time in the silent execution, choose that
time as `T`. The same decision in the delayed execution cannot correctly
distinguish the two effects. Waiting for more information can last forever
in the first execution. A local error can end the wait without deciding
the effect.

The untimed [runner model](https://github.com/dkropachev/cpp-contracts/blob/0030f3ba3d1d36a563bccb6350668dab47be6418/cpp_contracts/scylla/timeout_refinement.py) reaches
`outstanding` via `submitted`. With the `network` premise removed,
`silent-peer` can repeat forever. Each delayed execution takes finitely
many such steps followed by `response-or-failure` and a successful return.
The infinite execution needs no scheduler starvation. The absence of an
incoming frame leaves the response future with nothing to publish.

## Contract for end-to-end completion

[Issue #169](https://github.com/dkropachev/cpp-contracts/issues/169)
can compose the [request runner result](../TIMEOUT.md) from
[#145](https://github.com/dkropachev/cpp-contracts/issues/145) as follows.

* **Untimed.** Once submitted, each live outstanding generation needs a
  matching response, detected failure or teardown. With finite plans and
  retries, queue service or closure, auxiliary operations that resolve,
  lock access, wake delivery and fair scheduling, the runner can return
  success or an error. A connection failure can still leave the write's
  effect unknown.
* **Timed.** A configured, representable deadline permits a local
  `RequestTimeout` without peer progress. A ready child can win even on
  the expiry poll. Otherwise expiry wins when the timer is ready and the
  child is pending. Time must advance, the runtime must service the timer
  and deliver its wake, and the caller must run again. Both paths require
  a live task, finite polls and terminating callbacks and cleanup.
* **After return.** A timeout drops the pending attempt. Its stream can
  remain reserved for a late response or final destruction of the
  connection storage. See [generation safety](../cancellation_refinement.md)
  and [#166](https://github.com/dkropachev/cpp-contracts/issues/166).
  Under permanent silence, a single orphan can persist on a retained
  connection.

Admission, initial serialization and final result processing outside
the runner need their own progress arguments. A bounded-response service
contract could exclude indefinite silence. An enforced transport lease or
a serviced keepalive timeout could instead force a local failure decision.
The [session defaults](../../scylla/src/client/session.rs) enable keepalives.
The witness deliberately disables them. To recover a definitive outcome
after communication loss, the client still needs an available authoritative
answer, for example a durable server record keyed by operation ID.

## Replay the finite prefixes

From a fresh experiment checkout on Linux with Rust 1.98.1, run

```sh
cp contracts/baseline.lock Cargo.lock
git apply contracts/experiment.patch
cargo +1.98.1 test --locked -p scylla --lib deadline_tests::silent_peer_and_late_success
```

The [paused-clock test](../../scylla/src/network/connection/deadline_tests.rs)
runs the request runner, writer and reader against an in-memory proxy.
It checks that the peer receives the same query in both executions.
The proxy either discards it or returns a success after 20 virtual seconds.
Only the test harness can see the proxy's receipt before the reply.

| Profile timeout | Both peers at 10 seconds | Silent peer at final check | Delayed success at final check |
| --- | --- | --- | --- |
| Disabled | Pending | Still pending | Success |
| 10 seconds | `RequestTimeout` | One old orphan | Orphan retired |

The test checks that no connection failure or second query explains the
difference. It models a success reply without running a database.
The indistinguishability argument above covers arbitrary delays and
permanent silence. The test exercises finite prefixes only.
