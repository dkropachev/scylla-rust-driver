# Prepared statements, bindings and recovery

[Issue 172](https://github.com/dkropachev/cpp-contracts/issues/172) concerns
which preparation and serialized row may reach an execution attempt.
The contract applies to a session on a single cluster. A handle obtained
from another session requires the same server identity and schema contract.

## Successful preparation

The server must associate each successful PREPARE with the exact CQL text
and its effective keyspace. For a fixed schema, targets agree on the statement
ID and the meaning of its ordered markers, including table, name, CQL type
and each partition key index and sequence number. IDs are opaque. A target
either executes the identified statement or reports its absence before
applying any effect. UNPREPARED must identify the missing statement. This
includes a batch in which no member has taken effect.

The session first joins preparations on one working connection per node.
A round with no success can fall back to all working shards. A successful
round keeps the first successful handle, collects the other successful
tracing IDs and derives the partitioner from the cluster snapshot. A failed
target can recover later. An ID discrepancy produces
`PreparedStatementIdsMismatch`. A marker or partition layout discrepancy
produces `PreparedMetadataMismatch`. Neither triggers the fallback round.
These checks do not certify agreement of nodes that failed, the correctness
of a server's schema, or agreement about extension flags.

## Cache and lifetime

The cache belongs to one session. The map compares full query strings
using its configured hasher. A hit also requires pointer identity of the
saved and current keyspace generations. The worker installs a fresh Arc
after each USE fanout and before acknowledging it, even after partial failure
or caller cancellation. A miss carries the generation read before awaiting
PREPARE, so late publication can cause another miss but cannot establish
a hit in a newer generation. Even a fully qualified statement misses on the
first lookup after a switch. It still names its explicit table.

Requests overlapping a switch may use either keyspace. A failed USE can
leave different connections in different keyspaces during failure and pool
recovery. Wait for a successful switch before relying on unqualified names.
Recreate handles when switching their intended keyspace. The generation
only controls cache lookup. An already returned handle retains its original
ID. If recovery prepares its text under a different default, the server must
distinguish incompatible meanings by ID or reject the query.

The late-publication regression observes a PREPARED response naming the
old keyspace on each of the three targets. It then switches keyspaces
before polling the cache miss again. The delayed handle must name the old
keyspace and a new lookup must read the new table on both coordinators.
Assigning the generation at publication instead of lookup breaks this test.

[Ordering on each connection](KEYSPACE.md) covers a different race.
Overlapping PREPARE and USE on Cassandra 5.0.9 produced conflicting marker
metadata in one run and a stale binding in another. A cache generation
cannot repair a binding the peer already got wrong. On one connection a
driver-issued USE now excludes PREPARE through the matching response,
even if the first caller stops waiting. The peer must finish the operation
before replying. Fanout across the session can still span keyspaces and
the first round trip of a raw USE bypasses this ordering.

Hits clone shared immutable data and the partitioner. The caller supplies
the configuration and page size, and the cache sets the result reuse option.
A hit does not repeat the preparation tracing IDs. A miss can occur on
multiple tasks. Every task prepares independently. Successful writers
serialize the capacity check, optional victim removal and insertion under
one mutex. At positive capacity a full map has a victim. Replacing the same
text removes no unrelated entry. The first iterable victim need not be the
oldest. Readers can see a temporary miss. No shard reference crosses a
network wait. Eviction does not revoke an owned handle. Assume normal,
nonreentrant hashing, equality, iterator, mutex, DashMap, Arc and ArcSwap
semantics. [Completion](COMPLETION.md) needs lock and worker service.

## Markers and columns

A prepared row serializer receives the ordered bind specifications.
Tuple, slice and vector serializers check arity and walk marker order.
An empty row requires zero markers. Maps resolve names in marker order,
allow repeated names and reject missing and unused names. A cell writer
receives the matching declared type. Use the [CQL codec contract](CQL.md)
for accepted encodings, null and unset. A custom or derived serializer
must satisfy the same row and type contract. A failed row cannot create
a bound statement. A successful bind owns the statement and serialized
row together. Every batch member needs its own correctly paired row.
Batch serialization on subsequent sends assumes repeatable value providers.

Each EXECUTE loads one result snapshot, forms its skip flag and optional
ID from it, and retains it through response parsing. Fresh columns in a
response override that snapshot. Another execution may update the shared
cache while this request is in flight. No monotonicity of updates is
required. A versioned server must supply new columns if the request ID
does not describe this result. The empty placeholder cannot authorize
omission of an unknown layout. Empty cached columns always force a request
for metadata. A versioned reprepare preserves useful columns if PREPARED
returns none. Without the extension a reprepare replaces even with empty
metadata. The next attempt then requests columns. On legacy peers the
default requests full metadata. Opting into reuse requires stable columns.

**Schema changes can be invisible.** Another client can prepare the same
ID with a different marker type first. The next EXECUTE may then succeed
without UNPREPARED. A result metadata ID does not validate bind metadata.
Discard handles, bound rows and caches on incompatible schema changes.
A v4 peer omitting changed result columns under opt-in reuse can likewise
cause silent misinterpretation. Neither case is covered by the server
premise. An observed mismatch stops the current operation. It does not
automatically evict every copy of the stale statement.

## UNPREPARED and retries

* A single EXECUTE can reprepare once per connection attempt, only for its
  own ID. An unrelated error, a second invalidation or denied credit returns
  the server error. Recovery uses the same connection, query, bound bytes
  and request settings. A failed reprepare propagates its error. A different
  returned ID gives `RepreparedIdChanged`. A changed marker or key layout gives
  `RepreparedMetadataChanged`. Both prevent resending.
* A BATCH locates a prepared member by the reported ID. A missing member
  gives `RepreparedIdMissingInBatch` after admission. Duplicate IDs require
  equivalent live preparations. A second invalidation can name another
  member or the same one. Without a finite allowance or a serviced deadline,
  an unlimited sequence of recoverable errors can prevent return.
* The [shared attempt budget](EXECUTION_LIMITS.md) spends before each
  reprepare, even on failure or cancellation. For a limit of N retries,
  fiber admissions plus both types of recovery total at most N + 1 per
  request or page. Initial prepares are separate. The [built-in policies](CONSISTENCY.md)
  stop on returned UNPREPARED, ID or metadata disagreement. Speculation
  may still select another result for UNPREPARED. The selector treats
  metadata disagreement as terminal. Custom policies and failures during
  preparation use their own [retry bounds](RETRY.md).

## Evidence

The ordinary source job writes three separate records under
`build/check/prepared`. [The source adapter](https://github.com/dkropachev/cpp-contracts/blob/41ef4f5d83b1a04c7452207bf217bd48d70bc2f4/cpp_contracts/scylla/prepared_evidence.py) matches
reviewed rust-dev definitions in three crates and checks normal compiler
paths, operand origins, capacity guards, tuple and collection serializers,
recovery errors and shared credit. It evaluates all zero/nonzero, negotiated,
opted-in and version-present combinations of the metadata decision.
[Compiler controls](https://github.com/dkropachev/cpp-contracts/blob/41ef4f5d83b1a04c7452207bf217bd48d70bc2f4/cpp_contracts/scylla/test_prepared.py) modify graphs after selection.
The two pinned AnTT kernels check [safety](Prepared.antt) and
[conditional progress](Reprepare.antt) independently. Each report retains
its counterexamples and kernel logs. Identifiers in the model are exact
codes for finite values. `History` projects interleavings to one key.
`Size` projects the same publications to cardinality. `binding` and
`rebound` use an arbitrary accepted cell round trip. The temporal proof
needs finite remaining resends and service of every live attempt.

These results depend on the compiler, extractor, adapter, reviewed opaque
bodies, [framing and matching response](FRAMING.md), library operations and
the stated peer and codec premises. They leave full Rust refinement,
executable preservation and unexamined configurations open.

Run the stable tests and the focused integration tests against the
[three-node cluster](README.md#unmodified-baseline).

```sh
cargo +stable test --locked -p scylla --lib client::caching_session
cargo +stable test --locked -p scylla --test integration session::caching_session
cargo +stable test --locked -p scylla --test integration session_limits_cover_preparation_and_repeated_unprepared_batches
```
