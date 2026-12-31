# Which request owns a response after stream reuse?

[Issue 213](https://github.com/dkropachev/cpp-contracts/issues/213) asks
whether the driver can always reject an old response while accepting a
matching fresh response on a reused stream. With the current CQL header,
a driver that continues to serve requests on that connection cannot
guarantee both outcomes if the peer can duplicate responses.

## Two histories, one observation

Use uncompressed CQL v4. The client sends `OPTIONS` twice on stream 0.
Call the requests A and B. A third request N keeps stream 1 busy.
The labels are local names. The following hex bytes are the complete
stream 0 request Q and reply R. The reply is a `SUPPORTED` map with
`CQL_VERSION` set to the one-element list `["3.0.0"]`.

```text
Q  04 00 00 00 05 00 00 00 00
R  84 00 00 00 06 00 00 00 18
   00 01 00 0b 43 51 4c 5f 56 45 52 53 49 4f 4e 00 01 00 05 33 2e 30 2e 30
```

| Observed event | Fresh history | Duplicate history | Driver state after the event |
| --- | --- | --- | --- |
| Send Q | A | A | 0 waits for A |
| Timeout and drop A | No reply yet | No reply yet | 0 is orphaned and reserved |
| Submit N | Stream 1 | Stream 1 | 0 remains reserved |
| Receive R | A's late reply | A's late reply | 0 becomes free, N still waits |
| Send Q | B | B | 0 waits for B |
| Receive R | B's reply | Another copy of A's reply | 0 holds a successful reply for B |

The two executions can have identical clocks, schedules, random choices
and local generation counters. The final R has identical framing, stream,
opcode and payload. The same observations therefore require the same
decision. Acceptance misattributes a duplicate in one history. Rejection
discards a valid reply in the other. Even a detector that waits for more
evidence can see the same silent continuation in both histories. Waiting
forever gives up completion. A later unexpected frame could expose a
protocol violation after delivery, too late to justify the original decision.

Here the duplicate is a second complete application frame. The example
does not depend on the transport delivering a retransmitted TCP segment
twice. It also does not show that every pair of operations has identical
replies. One such pair defeats the universal claim.

## What the driver can guarantee

The [ownership proof](../../scylla/src/network/connection/stream_slots.rs) from
[issue 143](https://github.com/dkropachev/cpp-contracts/issues/143)
protects a reservation on one connection. Its
[stale-frame counterexample](https://github.com/dkropachev/cpp-contracts/blob/41ef4f5d83b1a04c7452207bf217bd48d70bc2f4/cpp_contracts/scylla/test_cancellation_refinement.py) reaches
a second owner after release, claim and send. Safe attribution requires
the following premises.

* Frame decoding preserves boundaries, direction and stream IDs. Transport
  and reader dispatch preserve each response on its originating connection
  without duplication or injection.
* The peer sends at most one terminal response for each submitted request
  with the correct ID. It sends no unsolicited replies on request streams.
  Different streams may complete out of order.
* Each connection has its own reader and slot storage. An old reader,
  buffered frame or callback cannot publish to the replacement's slots.
  The Rust ownership and synchronization assumptions of the proof hold.

Under these premises, only one live or abandoned request can own an ID on
an open connection. A cancelled waiter retains the ID until its reply
arrives or that connection is retired. Consuming the one matching reply
exhausts the peer's permission to reply to that request. The next owner
can then safely use the ID. A duplicate hitting a free or already ready
slot causes an unexpected-stream error, but that check cannot distinguish
the two histories once B is waiting.

A local timeout supplies no evidence of consumption. If cleanup simply
frees 0 on timeout, the sequence A, timeout, B, first reply to A already
misdelivers a response **even with a conforming peer**.
[Issue 166](https://github.com/dkropachev/cpp-contracts/issues/166)
must retain the orphan or retire the whole connection before permitting
reuse of an unresolved ID. Closing fails waiting callers and prevents new
live waiters there. It may leave orphan storage until a matching late
completion or final destruction. A new connection can start at 0 once
isolated. Without delivery or teardown there is no finite retirement bound.

## Changes that would distinguish the histories

An echoed request generation would let the receiver compare the returned
pair with its current reservation. The peer must bind the generation to the
original request. The pair must stay unique for as long as a stale reply
could survive, including across wraparound. With unbounded delay a finite
counter needs a drain or retirement rule before reuse. Alternatively a
peer-confirmed barrier can certify that no old reply can arrive after the
barrier, including replies buffered in transit or awaiting dispatch.
A local flush alone cannot establish that fact. Either change introduces
a protocol obligation. A local counter alone leaves R unchanged.

## Replay

In a fresh experimental checkout with the pinned dependency set, run

```sh
cp contracts/baseline.lock Cargo.lock
git apply contracts/experiment.patch
cargo +stable test --locked -p scylla --lib stream_slots::tests
cargo +nightly-2026-08-20 miri test --locked -p scylla --lib stale_responses
```

The [wire tests](../../scylla/src/network/connection/stream_slots/tests/stale_responses.rs)
use the production submit path, frame reader, slot dispatch, response poll
and parser. An in-memory transport feeds R twice. The negative control
clears the orphan early in test code only. The teardown case delivers an
in-flight frame to closed storage while the replacement waits on the same
numeric ID. The existing `stream_slots_cancel_then_close_retains_orphan`
test also exercises final storage destruction with an outstanding orphan.
These tests exhibit specific executions. The indistinguishability argument
establishes the general limit under the observation model above.
