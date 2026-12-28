# Optional execution and cleanup limits

See [session configuration](../docs/source/statements/timeouts.md) for
the public example and error types. `SessionConfig::execution_limits`
defaults to three absent options. Builder calls replace the entire
structure. No option changes CQL encoding.

## What the limits cover

For a retry ceiling N there are N + 1 credits. Each request constructs
one counter, including each automatic or manual page. A mutex gives
the debits a total order. A successful debit consumes one credit before
connection selection. All attempts on the same or another target and
all speculative fibers draw from that counter. A speculative fiber may
run history callbacks and take a plan item before being denied its first
credit. It returns `None`, closing further launches. Admitted fibers
can still win. A denied retry returns the fiber's previous failure under
the ordinary [selection rules](RETRY.md).

Each automatic retry of EXECUTE or BATCH after UNPREPARED needs another
credit before repreparation. If denied, the server error survives.
Failure during reprepare cannot refund a debit. Initial preparation,
including preparing statements with values, can issue several frames.
Standalone prepare and prepare_batch, USE, schema checks, metadata and
connection setup have no attempt ceiling. A debit is local permission.
Failed connection selection sends nothing, an abandoned queued frame
can still be written, and remote effects after a timeout are unknown.

One outer timer owns the operation from the first poll before admission
through local result handling. The [statement or profile timer](TIMEOUT.md)
still governs the inner runner. Both timers poll their child first,
including at zero. An already ready result, even an error or inner
timeout, therefore wins over outer expiry. Otherwise the serviced outer
timer can cancel the runner or a later processing step. It can leave
earlier history events, server statements or local keyspace changes in
place. Outer expiry does not increment the inner runner timeout counter.
Automatic page delivery, session setup and time spent in a cache outside
an underlying session call have no such deadline.

The [lifetime monitor](cancellation_refinement.md#individual-orphan-lifetime)
starts counting at each orphan insertion. The first locked observation
of an expired orphan triggers connection failure, unless another terminal
error has already won. Published responses survive. Other unresolved
waiters see a broken connection and their policies may retry if credit
remains. The pool removes the failed transport and schedules ordinary
refill. Successful replacement requires an available peer and pool
service. A late matching response may win before expiry observation.
No unresolved ID is recycled on a live connection. Replacement uses
fresh storage. Reclaiming closed storage still needs the final owner to
let go.

## Proof boundary

The ordinary source job writes two distinct records under
`build/check/execution-limits/`.

* [ExecutionLimits.antt](ExecutionLimits.antt) gives six conditional
  results in `model/report.json`. Both kernels check credit conservation
  across interleaved prefixes, the fixed deadline, child priority,
  conditional return, a delay bound and the two cleanup continuations.
  Negative examples split the counter, bypass a debit, move the deadline,
  reverse poll order, stall a poll and disable retirement.
* [execution_limits.py](https://github.com/dkropachev/cpp-contracts/blob/41ef4f5d83b1a04c7452207bf217bd48d70bc2f4/cpp_contracts/scylla/execution_limits.py) checks normal rust-dev MIR
  and records evidence in `binding.json`. It checks 13 stable session
  entry points, subsequent page fetches, saved timer repolls, configuration
  forwarding, counter construction, locked effects and both tracing
  routes. Cutting the successful debit edge prevents reaching connection
  selection or reaching the next EXECUTE or BATCH send after the first.
  The source job requires matching [poll](POLL_WORK.md), [retry](RETRY.md)
  and orphan receipts. It separately checks the inner deadline and
  generation ownership. [Compiler mutations](https://github.com/dkropachev/cpp-contracts/blob/41ef4f5d83b1a04c7452207bf217bd48d70bc2f4/cpp_contracts/scylla/test_execution_limits.py)
  run after body selection, including resetting the deadline on repoll
  and changing the lifetime forwarded to the router.

These results assume normal execution, finite callback, destructor and
lock service, correct Arc, mutex, timer and executor behavior, and the
matching-response premise of the generation proof. Reviewed body
fingerprints restrict opaque closures, derived operations and builder
code. The compiler, extractor and adapter remain trusted. No executable
or non-default-feature result follows from the dev checks.

For duration D, return by start + D + service + poll + suffix requires
finite bounds on timer precision, wake and scheduling delay, synchronous
poll work and local cancellation or completion. With eventual service
alone the result is eventual return. A silent peer needs no progress for
this timed path. Later orphan retirement has separate service and
storage-release premises. Without a timer, an admitted attempt can wait
forever. An attempt ceiling alone cannot force completion.

## Regression and cost checks

```sh
cargo +stable test --locked -p scylla --lib execution_limits
cargo +stable test --locked -p scylla --lib orphan_expiry
cargo +stable test --locked -p scylla --lib measure_ready_execution_limits -- --ignored --nocapture
```

The last command measures one ready future including counter creation,
clone and admission. On a local stable debug build, medians of seven
50,000-operation samples were 63 ns with both options absent, 109 ns for
the counter, 167 ns for the timer and 215 ns together. These are local
observations without I/O, orphan monitoring or contention. The disabled
counter has no allocation or lock. With a retry ceiling it adds one
shared allocation per request and a short lock per debit.

Against the [three-node test cluster](README.md#unmodified-baseline), run
`cargo +stable test --locked -p scylla --test integration session_limits_cover_preparation_and_repeated_unprepared_batches`.
The proxy checks a default query, repeated UNPREPARED replies and a
silent prepare and query. Paused-clock tests cover a shared speculative
budget, expiry on retry, simultaneous failure and one abandoned stream.
