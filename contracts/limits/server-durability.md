# What a successful write tells the client

[Issue #215](https://github.com/dkropachev/cpp-contracts/issues/215) concerns
a single nonconditional update. Even if the driver sends `QUORUM` and receives
a matching CQL `RESULT VOID`, the exchange alone cannot establish that a
quorum stored the update, that the update will survive a restart, or that
the next quorum read will see it.

## Indistinguishable acknowledgements

Let A, B and C hold the value 0 for the same key. Write a newer value 1.
In each history the coordinator answers with exactly the same frame
(`ss ss` echoes the two stream bytes).

```text
QUERY  UPDATE ks.t SET v = 1 WHERE k = 7    consistency 00 04
RESULT 84 00 ss ss 08 00 00 00 04 00 00 00 01
```

After the acknowledgement, restart all replicas, discarding volatile state.
Read the same key at `QUORUM` from B and C. The coordinator chooses the newer
of the two versions. Only the newer version carries value 1 in this example.

| History | Updated before reply | Updated on stable storage | B, C after restart | Read |
| --- | --- | --- | --- | --- |
| Durable quorum | A, B | A, B | 1, 0 | 1 |
| Volatile quorum | A, B | None | 0, 0 | 0 |
| Only one replica | A | A | 0, 0 | 0 |

The second history satisfies the replica count but loses both copies.
The third keeps its one copy and violates the required replica count.
These are hypothetical peers. No defect in a particular server follows.

Fix the client's initial state, clock observations, scheduling and random
choices through the reply. The incoming and outgoing bytes agree, so the
client must draw the same conclusion in all three histories. A certificate
of durability inferred from that transcript would be false in the second
history. A certificate of quorum participation would be false in the third.
The later read distinguishes the first history from the other two, too late
to justify either certificate at reply time. Even a successful read would
only observe a value at that point in time.

## Conditional contract

The client can establish which consistency it requested and what the peer
reported. For the tested unpaged, uncompressed CQL v4 path, assume an
accurate transport, a matching response on the active stream, a fixed
execution profile, no serial consistency and one attempt.

1. [RequestExecutionParams::new_for_session_apis](../../scylla/src/client/execution.rs)
   takes the statement's consistency when present. Otherwise it uses the
   profile. A write override of `QUORUM` with profile `ONE` and a read without
   an override with profile `QUORUM` both select `QUORUM`.
2. [Connection::query_raw_with_consistency](../../scylla/src/network/connection.rs)
   passes that argument into [QueryParameters::serialize](../../scylla-cql/src/frame/request/query.rs).
   [Quorum has discriminant 4](../../scylla-cql-core/src/frame/types.rs).
   [write_consistency](../../scylla-cql/src/frame/types.rs) writes it as a
   big-endian short, hence `00 04`.
3. [Result::deserialize](../../scylla-cql/src/frame/response/result.rs)
   maps kind 1 to `Void`. The [result conversion](../../scylla/src/response/request_response.rs)
   yields a non-row result without any replica identities or persistence
   evidence. The peer's subsequent `ROWS` response carries the observed value.

This reasoning concerns the selected successful attempt. A public
`Ok` alone can carry even less evidence. The [session](../../scylla/src/client/session.rs)
can synthesize a void result for `IgnoredWriteError`.
[Issue #173](https://github.com/dkropachev/cpp-contracts/issues/173) must
distinguish that path from a real response and prove the public result
mapping. [Issue #175](https://github.com/dkropachev/cpp-contracts/issues/175)
must establish the consistency actually used on each attempt, including
policy changes on retry. The [request progress proof](../request_refinement.md)
assumes matching input and does not inspect storage.

To infer durability and read visibility in this example, require all of
the following from the server.

- Membership stays fixed at A, B and C. A successful write means at least
  two distinct members have persisted the new version before the reply.
- The fault model allows a simultaneous crash and restart. Stable media
  survive, recovery restores acknowledged versions before serving reads,
  and no member supplies fabricated data.
- A successful read reconciles at least two distinct members and returns
  the latest version. There are no other writes, deletes, expiry or changes
  to routing. The update orders strictly after the initial value. No clock
  synchronization is needed given that ordering. A timestamp-based system
  must separately justify the order, including any clock-skew assumptions.

The two stable copies survive the allowed failures. Any two read participants
intersect the write set because 2 + 2 exceeds 3. At least one read participant
therefore has the update and reconciliation selects it. This proves visibility
for a successful read in this history. Availability, arbitrary concurrent
histories and survival of media loss require additional premises.

A verified server could discharge the replication and recovery obligations
against a storage model. A protocol could instead return independently
checkable, distinct replica receipts tied to the operation, version and
membership epoch. That would expose the one-replica history. Ruling out the
volatile history still requires evidence that each receipt follows a stable
write and that storage survives the stated failures.

## Replay

Run the [duplex test](../../scylla/src/network/connection/durability_tests.rs)
in a fresh experiment checkout. No cluster is required.

```sh
cp contracts/baseline.lock Cargo.lock
git apply contracts/experiment.patch
cargo +1.98.1 test --locked -p scylla --lib durability_tests
```

The test compares complete write requests and replies, checks the wire
consistency for both queries, requires a successful non-row write result
and decodes each read through the driver. The two faulty histories serve
as negative controls for unconditional guarantees. The peer and restart
are simulations. The test bypasses session admission, routing and retries.
It supplies executable witnesses for the argument above, without claiming
whole-driver or server verification.
