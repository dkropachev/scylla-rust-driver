# From first poll to public return

For an established session, consider one call that stays live after its
first poll. Under the service conditions below the caller eventually sees
a normal `Result` of the declared type. Dropping that future instead ends
the observation with no public result. A return may leave remote effects,
an unresolved stream or a worker that has already received a message.

## Which theorem applies

Each row is a separate progress transfer. The sets of methods overlap
because, for example, an iterator can start with or without a prepare.
A condition applies only if the call actually invokes that operation.

| Transfer | Scope | What can block outside the timer |
| --- | --- | --- |
| `outer` | The 13 [session methods with a duration guard](EXECUTION_LIMITS.md) and six cache wrappers with that option enabled | Synchronous work, scheduling, drops and cache progress. Each nested session call has its own timer. |
| `inner` | A statement or profile timeout on each dispatched runner, with no preliminary network prepare | Admission, binding, routing, first history callback, subsequent history, conversion, paging checks and response side effects. A cache hit or tracing queries can also use this case. |
| `cold` | As for `inner`, with a prepare **before** the runner in `query_iter` with values, or a cache miss before execution or batch | The preliminary prepares need queue, transport and response or failure service. Only those unguarded operations require this service. |
| `direct` | No outer timer or runner timeout. Includes cache operations, standalone prepares, USE, metadata refresh, a single schema check and tracing | All invoked operations need service. Speculation and tracing can use sleeps. Automatic schema agreement still has its own timer. |
| `agreement` | `Session::await_schema_agreement` | Admission, synchronous work and final processing. The timeout surrounds the complete retry loop, including delays. |
| `cancel` | All 23 public calls, including drop before admission | The caller must execute local destruction. This claim ends before remote resolution or final storage reclamation. |

A statement duration takes precedence over a profile duration, including
zero. [The runner](TIMEOUT.md) starts its timer after plan creation and
request-start history. An unprepared unpaged or manual query **with**
values prepares and serializes inside its attempt. An automatic query with
values prepares across a pool before constructing the first-page runner.
A prepared execution serializes before dispatch. A bound execution reuses
its values. Initial batch routing precedes dispatch. Preparing missing
statements and handling UNPREPARED during an attempt are inside the runner.

The optional session timer starts before admission and includes processing
a successful response. Neither timer interrupts an active poll. A ready
child wins even when the deadline has passed. If the child continues to
yield Pending, eventual timer service suffices for expiry. In particular
no free writer slot, reply, failure detection or eventual retirement is
required for that expiry. The separate agreement timer also permits a
silent peer. Subsequent metadata refresh has no protection from the
agreement timer. The session duration guard does not wrap the standalone
tracing, metadata or schema APIs.

## Results and outstanding work

* The admission check can observe shutdown before acquiring a token or
  immediately afterwards. In the second case it drops the token before
  propagating the shutdown error. A cache hit can return a statement
  without entering a session. A miss awaits a normal session prepare.
* Unpaged and manual query and execute, including bound variants, and
  batch return a result or `ExecutionError`. Manual calls also return the
  paging state on success. Bad input, serialization and partition-key
  failures can precede dispatch. An exhausted plan, pool failure, last
  attempt error or timeout can end dispatch. An ignored write yields an
  empty result. Conversion can still fail. An unfinished unpaged state
  becomes `LastAttemptError(NonfinishedPagingState)`.
* Iterator constructors return `QueryPager` or `PagerExecutionError`.
  The first page can fail preparation, serialization, fetch, decoding
  or response handling. An ignored write gives an empty page. Request
  expiry goes through `NextPageError::RequestFailure`. This observation
  stops when the pager is returned. Further pages and eventual stream
  exhaustion are separate obligations.
* Prepare and prepare-batch use `PrepareError` for shutdown, pool failure,
  failed preparations, inconsistent IDs or bind metadata, or expiry. Cache insertion exposes
  that error and cache batch preparation wraps it in `ExecutionError`.
  Cache execution forwards the corresponding session result or preparation
  error. A finite batch join may stop at the first error.
* A completed SET_KEYSPACE can update local state before validation or
  fanout fails. USE returns `UseKeyspaceError` on failure. Automatic
  agreement can fail or trigger a metadata refresh that itself fails.
  The query or pager propagates these errors. Standalone refresh returns
  `MetadataError` on failure. A schema check returns a version, disagreement
  or `SchemaAgreementError`. Agreement expiry may preserve the last
  transient failure. Tracing joins two queries per try and returns
  `TracingInfo` or `TracingError`, including empty results after finite tries.
* A pending reserve owns no stream. A submitted losing attempt can leave
  an orphan, or consume a published result on drop. Apply the
  [generation invariant](cancellation_refinement.md) per losing attempt.
  The [lifetime proof](EXECUTION_LIMITS.md) separately needs monitor
  service and late delivery or teardown, including release of the final
  owner. No timeout retracts a worker message, a queued frame or server work.

## Conditions and proof boundary

Assume valid Rust execution, normal control flow and sufficient memory.
Library contracts include structural drop, pin identity, finite iteration,
Tokio timeout and channel semantics, tracing, join and task-tracker behavior.
The task gets CPU time, replacement wakes survive registration races,
and [poll work](POLL_WORK.md), synchronous callbacks, codecs, lock
acquisitions and destructors finish. A busy callback or destructor can
delay return past expiry. The cache publication mutex and shard locks must receive service.
Hashing and finite map operations must finish. Unprotected worker requests require
channel service and an answer or closure, including any required fanout.

For an unprotected wire operation, older reservations publish or release.
For [ordered requests](KEYSPACE.md), earlier semaphore waiters must also
be polled or dropped. A granted caller can stall before publishing its
frame. A submitted conflict needs a matching reply or retirement even
if its own caller has already timed out.
The [writer](WRITER.md) gets service, including coalescing, writes and
flushes. The [reader](READER.md) receives positive chunks and a matching
generation after finitely many unrelated frames, or the connection breaks
and the error or guard is observed. Lock service, event sends and wake
delivery progress. Stale or unsolicited generations are excluded.

Unguarded runners require finite [plan, retry and speculative work](RETRY.md)
or a finite attempt allowance. Connection selection, tablet sends,
speculative selection and enabled sleeps must progress. Without a limit
a batch also needs finitely many recoverable UNPREPARED replies. Even a
cooperative retry loop can otherwise continue indefinitely.

[The adapter](https://github.com/dkropachev/cpp-contracts/blob/41ef4f5d83b1a04c7452207bf217bd48d70bc2f4/cpp_contracts/scylla/completion_evidence.py) checks the public selector inventory,
exact compiler return types, admission effects, promoted branches, await
origins, lowered repolls and finite normal drop graphs. It restricts opaque
expressions and closures to reviewed source spans. For a finite join,
progress of every arbitrarily selected member suffices. A tracing round
uses two such siblings. The bounded iteration over tracing attempts,
connection snapshots and joined replies contracts finite repetitions.
On a cache miss the publication section follows successful preparation.
It can remove at most one entry before inserting. Neither the publication
mutex nor a shard guard spans the preparation await.

[The transfers](https://github.com/dkropachev/cpp-contracts/blob/41ef4f5d83b1a04c7452207bf217bd48d70bc2f4/cpp_contracts/scylla/completion.py) use an overapproximation of possible blocking
stages. The adapter joins shared stages and contracts finite prefixes.
A runner can be represented by any still-unresolved wait or indefinitely
repeated decision. For a serviced timeout it suffices to distinguish a
child that completes on some poll from a persistent Pending suffix.
The positive proofs concern eventual typed success or failure. They do
not prove which row values, remote effects or exact error payloads a
particular CQL message produces. Those belong to the operation contracts.
The ordinary rust-dev selection, extractor, reduction and library contracts
are trusted. There is no release, machine-code or elapsed-time theorem here.

## Replay

The normal [source job](../.github/workflows/contracts.yml) runs
[the selected proof adapter](https://github.com/dkropachev/cpp-contracts/blob/41ef4f5d83b1a04c7452207bf217bd48d70bc2f4/cpp_contracts/scylla/check.py) in the pinned image. Under `build/check/completion/`,
`paths.json` gives the MIR observations and expanded routes. The sibling
`binding.json` records the dependencies, selected methods, premises and
omitted-premise cycles for each transfer. Each mode retains the relation,
generated AnTT, report and separate new and proved kernel logs. Kernel
reports alone establish the relation. The enclosing job requires fresh
source correspondence and the lower-level contracts.

[Negative controls](https://github.com/dkropachev/cpp-contracts/blob/41ef4f5d83b1a04c7452207bf217bd48d70bc2f4/cpp_contracts/scylla/test_completion.py) remove Ready returns, substitute
children, bypass admission, stall keyspace processing and introduce a
fair infinite internal loop in each transfer. The job requires failure in
each case. The ordinary tests exercise saturated writer, silent peer,
ready retry and synchronous cleanup across expiry. Run them with
`cargo +stable test --locked -p scylla --lib deadline_tests`.
With the [three-node cluster](README.md#unmodified-baseline), run
`cargo +stable test --locked -p scylla --test integration public_completion_across_admission_reader_failure_and_postprocessing`.
The proxy confirms that an outer expiry after SET_KEYSPACE happens after
the initial reply and during the subsequent fanout.
