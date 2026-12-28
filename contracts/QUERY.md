# Query execution and caller results

These contracts start with the arguments of `Session::query_unpaged`,
`query_single_page`, `execute_unpaged`, `execute_single_page`,
`execute_bound_unpaged`, `execute_bound_single_page` and `batch`.
They end with a result, a local or remote error, or a dropped future.
Automatic paging shares the response filter and wire builders. Its
continuation loop and row delivery have a separate [paging proof](PAGING.md).

## What reaches a connection

| Operation | Message for each admitted attempt |
| --- | --- |
| Query with no values | QUERY (7) carries the original text, no values and no metadata skip. |
| Query with values | PREPARE (9) uses that text on this connection. Successful binding against its markers supplies the ID and values of EXECUTE (10). |
| Prepared execution | Bind before dispatch. Use the prepared ID and the resulting row. A bound statement already owns this pair. |
| Batch | BATCH (13) carries its kind, unsigned short count and the ordered sequence of statement and value-list pairs. |

[Preparation](PREPARED.md) covers the target, marker layout, cache,
metadata snapshot and authorized UNPREPARED replay. For a batch, collect
the texts of unprepared members with nonempty values. Preparation may
happen in any order. Rebuild the batch by walking the **original**
statements, substituting IDs by exact text. A duplicate text can therefore
also be replaced. A prepared member keeps its ID. A remaining literal uses
tag 0 and a long string. An ID uses tag 1 and short bytes. Each member
takes its own value count and row in marker order. A row serialized for
routing replaces and consumes exactly the first value list.

The driver permits counts 0 through 65535 inclusive. Exceeding that
limit gives `BadQuery::TooManyQueriesInBatchStatement` before dispatch.
Too many or too few lists, an excessive cell count or a serializer failure
can abort an attempt after auxiliary prepares. Discard any partial body.
The count bounds alone do not ensure that a batch fits a frame or that
the peer accepts it.

[Consistency](CONSISTENCY.md) supplies the effective attempt level and
serial phase. A statement or batch timestamp takes precedence over the
generator. A new attempt may sample the generator again. An EXECUTE
recovery within that attempt reuses its timestamp. Members of a batch use
the batch options. Tracing requests the header flag. QUERY and EXECUTE
carry the chosen page size and opaque continuation, when present. Their
parameter bits are 1 for values, 2 for skipped metadata, 4 for page size,
8 for state, 16 for serial consistency and 32 for a timestamp. BATCH uses
the last two bits. The negotiated metadata extension controls the result
ID. Tablet routing V2 controls the EXECUTE block byte and BATCH routing
index and block. See [framing](FRAMING.md) for compression, header layout
and stream isolation.

## What reaches the caller

The runner selects one terminal outcome. Each cancelled or superseded
attempt can still have consumed a stream and reached the server.

| Selected outcome | Public observation and assumptions |
| --- | --- |
| ROWS | Keep the winning coordinator, tracing ID and warnings in order. Pair raw row bytes with this response's metadata, or its corresponding cached snapshot when safely omitted. Manual calls also expose the continuation. A continuation on an unpaged result gives `NonfinishedPagingState`. |
| VOID | Return a non-row result with the same coordinator and extensions. Even an empty ROWS result is distinct. |
| SET_KEYSPACE or SCHEMA_CHANGE | First run the enabled local side effects. A fanout, schema agreement or refresh error can replace success. No rollback follows. |
| PREPARED during execution | Return `UnexpectedResponse(Result)` from the shared attempt converter. Only the preparation path may consume that result kind. Other unexpected opcodes can also give `UnexpectedResponse`. |
| Terminal ERROR | Preserve the database error and reason in `LastAttemptError(DbError(...))`. Retry or authorized reprepare may have handled an earlier error. A policy decision to ignore a write produces an empty result with its coordinator and no trace or warnings. |
| Malformed frame, prefix, ERROR or RESULT | Propagate the appropriate connection or parser failure. Malformed columns can fail during response decoding. Type checking and cell decoding can fail later during row access. |
| Local failure | Admission, binding, key extraction, an empty plan, pool failure, exhaustion and expiry can end the request. Preserve the selected error. Admission failure sends no statement. |
| Disconnect after writing | A broken connection can be the last attempt error. Identical observations permit either application history. A subsequent successful attempt still cannot establish the first write's fate. |
| Caller drop | No public result. A late response can release the old stream without supplying another caller's result. |

These effects assume the server associates each stream generation with
its own request and reports the actual result, columns, continuation,
warnings, tracing identifier and error. Skipped metadata must describe
the same layout as the retained snapshot. Without a cached snapshot the
driver uses empty metadata for NO_METADATA. This requires a peer with no
columns to describe in that case. Syntactically valid lies can escape all
of these checks. Assume stable schema and keyspace as required by the
[prepared contract](PREPARED.md), truthful repeatable serializer and
iterator implementations, the [cell codecs](CQL.md), sufficient resources
and normal Rust and library execution. Wire order does not prescribe
server execution order. Database atomicity, durability and exactly-once
effects require additional server guarantees. See
[ambiguous writes](limits/ambiguous-writes.md).

## Evidence and replay

[Query.antt](Query.antt) models message fields with injective names for
text, metadata, encoded values, reasons, extensions and row buffers.
The model abstracts successful primitive encodings. It proves ordered
reconstruction by induction over arbitrary batch lengths, checks the
two-iterator length test and composes those facts with the packet header.
The outcome argument removes any finite prefix of failed attempts or
discarded siblings before interpreting the selected decision. It assumes
the runner's winner and authorized policy decisions. [Completion](COMPLETION.md)
separately supplies the six conditional progress transfers, including
the required service and the local cancellation boundary.

[The source adapter](https://github.com/dkropachev/cpp-contracts/blob/41ef4f5d83b1a04c7452207bf217bd48d70bc2f4/cpp_contracts/scylla/query_paths.py) checks promoted arguments,
serialization, return values and error paths against ordinary rust-dev
inventories. [The wire checks](https://github.com/dkropachev/cpp-contracts/blob/41ef4f5d83b1a04c7452207bf217bd48d70bc2f4/cpp_contracts/scylla/query_wire.py) follow all 2304 structural
query parameter paths, including infeasible combinations from repeated
reads of immutable fields. They check a batch loop step and the exhaustion
and mismatch exits. The prepared checks establish the EXECUTE ID, values, metadata snapshot
and handling of UNPREPARED. The query checks separately require one
serialization failure path with no submission and 124 paths with exactly
one submission of that serialized buffer. Those paths end in a pending
poll, a transport failure or one of 122 paths reaching the parser with
that poll's reply. Substituting the sender or buffer must fail.

The code generator takes batch tags and RESULT codes
from compiler paths and request opcodes from Rust constants. The reviewed
[body selection](query_sources.tsv) supplements the shared preparation
and completion selections for opaque constants, closures, logging and
calls across library boundaries. Spans guard against changes. Neither
those fingerprints nor the kernels mechanically establish full Rust
refinement. The transport and value suites are separate CI gates.

Run the normal pinned [source job](../.github/workflows/contracts.yml)
on a clean checkout. Under `build/check/query/`, inspect `source.json`,
the generated `Query.antt`, the independent two-kernel receipts under
`model/`, each rejected theorem and diagnostic under `negative/` and the
revision and dependency digests in `binding.json`. The job also requires
[altered compiler graphs](https://github.com/dkropachev/cpp-contracts/blob/41ef4f5d83b1a04c7452207bf217bd48d70bc2f4/cpp_contracts/scylla/test_query.py) to fail independently, including
reverse batch iteration and suppression of ERROR.

The scripted tests use the production router and a duplex peer. The
integration tests require the [three-node cluster](README.md#unmodified-baseline).

```sh
cargo +stable test --locked -p scylla --lib query_tests
cargo +stable test --locked -p scylla --test integration statements::batch
```
