# Statements and query results

These candidate requirements for [#112](https://github.com/dkropachev/scylla-rust-driver/issues/112)
cover statement options and the CQL v4 exchanges below. Independent review
is pending.

## Execution options

A setter changes only its selected option. The inline contracts compare
the old and new values for consistency, timestamp, tracing, idempotence,
the metadata cache flag and, where present, page size. For optional scalars,
preserve the presence bit and compare payloads only when present.
A timeout getter returns the statement's own optional timeout, including
`None`. This precedes execution profile resolution.

`QueryResult::new` must move the coordinator, optional metadata and rows,
tracing ID and warnings from the same response into the result. The
constructor's field equalities cover this transfer. They do not establish
which response belongs to a stream.

## Request and response checks

The [connection tests](../../scylla/src/network/connection/query_tests.rs)
use an independent duplex peer. It reads the request bytes without using
the driver's request decoder and sends responses on the observed stream IDs.

| Exchange | Required observation |
| --- | --- |
| QUERY | Return column `v` and signed value `-81` with the original trace and warnings. Reject truncated metadata and an unexpected PREPARED response. |
| PREPARE and EXECUTE | For markers `(v, k)`, encode the map `{k: 23, v: 17}` as two four-byte integers, 17 followed by 23. Reject tuples with one or three values. |
| EXECUTE after UNPREPARED | For ID 11 and unchanged bindings, send identical bytes once more. For replacement ID 12, return `RepreparedIdChanged` with both IDs and retain ID 11 on the original handle. |
| Mixed BATCH | Keep prepared ID 11 and value 19, the literal statement with zero values, then automatically prepared ID 12 and value 21. Preserve the batch timestamp, consistency, serial consistency and server error. |
| Two concurrent pages | Deliver the second reply first. Bind row 10 to continuation 71 and row 20 to continuation 72. Each continuation must return to its own query, followed by a final page with no token. A failed typed read must leave the row available for a compatible read. |

The initial implementation accepts a replay when the same prepared ID
occurs twice in a batch and only the first occurrence's bindings agree
with the new PREPARE response. An `int` and a `float` both use four bytes.
Replaying one as the other changes the meaning of those bytes. Check
every occurrence of the reported ID before retrying.

Run the wire checks from the workspace root with the [pinned lockfile](../baseline.lock).

```sh
cp contracts/baseline.lock Cargo.lock
RUSTFLAGS="--cfg scylla_unstable" cargo test --locked -p scylla --all-features --lib network::connection::query_tests
```

## Remaining proof obligations

The wire checks are regression tests. Full request and result proofs still
need a generic treatment of shared borrows through handles, slice lengths
and ordering, generic optional row data, and delegated operations including
default construction, serialization and typed reads. The option contracts
also leave serial consistency, timeout updates and policy objects outside
their preservation guarantees. Panic-free exits and conditional progress
alone cannot certify any of these functional obligations.
