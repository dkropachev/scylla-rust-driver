# Automatic paging

Set the [verifier environment](README.md#individual-proof-adapters) before running the commands below.

[Issue 174](https://github.com/dkropachev/cpp-contracts/issues/174) asks which
rows an automatic pager can expose. This argument covers the public Session
pager after selection of its unprepared or prepared builder. It applies to
a prepared execution with previously bound values as well. The private
single-connection metadata worker uses different fetch logic and stays
outside the continuation proof.

## Server and caller contract

A traversal belongs to one statement, its bound values, effective keyspace
and page settings. The first request uses the start state. Every attempt of
the next logical page carries the opaque state from the previous winning
reply. A retry or speculative attempt cannot advance the pager on its own.
For example, a server can return the same bytes twice or return a zero-length
token. Both ask for another page. Neither identifies a duplicate result.

The server must interpret continuations consistently for that operation
on every chosen target. Assume stable statement meaning across keyspace and
schema changes, compatible prepared IDs, metadata and result formats, and a
valid sequence of complete rows. [Query execution](QUERY.md) supplies the
wire and result boundaries. [Prepared statements](PREPARED.md) and
[attempt consistency](CONSISTENCY.md) describe reprepare and policy
premises. [The codec contract](CQL.md) supplies framed cell consumption.
The order promised here is concatenation of the accepted pages. SQL or CQL
ordering, snapshot isolation across pages, and uniqueness of the server's
rows are separate server properties. In particular, concurrent writes can
affect what the server returns.

The manual single-page methods accept caller-supplied bytes. A caller
resuming manually must supply the latest continuation to the same operation
and stop on `NoMorePages`. The driver cannot check which operation produced
an arbitrary token or prevent a caller from replaying one.

## Buffer and row invariant

The first successful rows page becomes the current page. A first-page
failure returns from construction. An empty successful page can carry a
continuation. A live worker can hold one result in the channel and start
one additional logical fetch. Once that fetch completes, publication waits
for an empty slot. In particular, there may be **three** pages of data
including the current page. The bound excludes speculative siblings,
transport buffers and retained tracing and coordinator history.

[Paging.antt](Paging.antt) proves by induction on all finite transition
prefixes that the concatenated observations of winning replies equal

```text
delivered ++ current unread rows ++ channel contents ++ unpublished worker result
```

The histories of requests and replies are separate. At each step the
requests must equal the sequence reconstructed from the replies and the
initial operation. The token associated with a pending fetch follows the
same rule. The induction includes arbitrary waits, handoff with a full
worker result, repeated tokens and every row boundary. A full slot that
holds an empty page still requires a receive. Empty intermediate pages
schedule the consumer again. No receive can replace unread rows.

A terminal fetch error is one observation following the earlier pages.
The worker sends the error then closes. The receiver checks the slot before
reporting closure. Normal exhaustion with every stage empty therefore yields
the complete sequence exactly once, including any final failure. A policy
that explicitly ignores a write error can close the stream without adding
an observation. A local row decoding or type error occupies a row position.
The typed value guarantee assumes successful type checks and decoding.
Malformed rows, panics and worker destruction independent of the consumer
are outside the guarantee.

## Traversal and cancellation

[PageProgress.antt](PageProgress.antt) charges three transfers per remaining
page, two per unpublished worker result, one per occupied channel slot and
one per remaining observation, including unseen observations. Each resolve,
publish, receive or deliver transfer spends exactly one unit. With finite
total work, eventual service of such transfers, worker closure and one
further consumer poll, the stream reaches EOF. Stutters have no uniform time
bound. This needs continued demand, terminating polls and callbacks, fair
task and wake service, and eventual page resolution or serviced deadlines.
A server can issue continuations forever, even for empty pages. There is
no page-count cutoff. Repeated tokens alone cannot establish termination.

Dropping a pending `next()` future allows the same stream to be polled
again. Dropping the stream itself closes the receiver and drops the abort
handle. The delivered prefix remains fixed. The unread suffix can include
an already accepted slot and a racing fetch result. The worker can finish
or be aborted at its next cancellation point. Either requires executor
service and normal terminating destruction. A submitted request can still
reach the server. Its stream ID may remain an orphan until a matching late
response or connection destruction. The [retirement premises](EXECUTION_LIMITS.md)
are separate from release of the session guard.

## Evidence and scope

Both source and full contract jobs run [the checker](https://github.com/dkropachev/cpp-contracts/blob/0030f3ba3d1d36a563bccb6350668dab47be6418/cpp_contracts/scylla/check.py) and write
`build/check/paging/`. The jobs require the same ordinary dev revision and
matching query and attempt evidence.

* [The source adapter](https://github.com/dkropachev/cpp-contracts/blob/0030f3ba3d1d36a563bccb6350668dab47be6418/cpp_contracts/scylla/paging_evidence.py) checks both builders, worker
  captures, statement and serialized row ownership, page size, token,
  winner, send and receive branches, wake calls, cursor updates and typed
  stream paths. It follows the generated suspension and normal destructor
  paths for the worker, the admitted fetch and a blocked send. The receipt
  in `source.json` records the selections, drop traces and control results.
* [The model adapter](https://github.com/dkropachev/cpp-contracts/blob/0030f3ba3d1d36a563bccb6350668dab47be6418/cpp_contracts/scylla/paging.py) inserts the observed token stores and
  cursor constants into the safety proof. The two AnTT kernels check the
  positive laws and counterexamples separately under `model/` and
  `progress/`. The `negative/` directory retains deliberately broken
  statements and projections. Each must fail at its intended theorem.
* Source correspondence is structural for the selected normal MIR paths.
  Reviewed source fingerprints also cover the small projections without
  effect traces, including the exhaustion comparison, remaining count
  and metadata unpacking. The proofs assume the compiler projection,
  byte decoding, mutex, Arc, library iterator, Future, Tokio abort and
  wake contracts. They leave whole-program Rust and executable refinement
  unproved. The temporal service assumptions are independent of this
  source check.

Run the stable checks with the prepared experiment lockfile. The final
command needs the standard three-node integration cluster.

```sh
cargo +stable test --locked -p scylla --lib paging_tests
CARGO_TARGET_DIR="$PWD/build/stable" "$CONTRACTS_SCYLLA" scylla paging
cargo +stable test --locked -p scylla --test integration session::pager::test_pager_basic
```

The dry proxy records the actual QUERY and EXECUTE messages. It returns
empty pages, a one-row page, equal row values, repeated opaque tokens and
a zero-length token. It also fails the third request behind buffered rows
and withholds a third response during drop. Full CI rebuilds four changed
pagers in a private source copy. The stale-token trace sends the old bytes
`[0, 255]` where the peer requires `[98]`. The skipped-row trace exposes
`-9` before the expected `11`. The other controls suppress a terminal error
or detach the worker. The cluster test interleaves two bindings of one
prepared statement, drops one and checks descending order through EOF
for the other.
