# Reader dispatch and failure publication

Set the [verifier environment](README.md#individual-proof-adapters) before running the commands below.

Start with one submitted, live waiter. Choose any current ID in 0–32767.
The reader either handles an unrelated frame and starts its next read, or
the waiter observes the winning response or connection error. A complete
matching frame resolves that owner alone if it wins the slot lock. If
shutdown wins, the waiter keeps the first stored connection error. The
failure scan covers every still-waiting owner and preserves Ready results.

## Run

Prepare the experiment lockfile and use a clean checkout in the pinned
proof image. Use a fresh output directory for each proof run.

```sh
python3 "$ADAPTERS/reader_progress.py" build/check/reader --lock /workspace/environment/toolchain.lock.json
python3 "$ADAPTERS/test_reader_progress.py" build/check/reader/target
```

Run the in-memory tests on stable in the driver checkout.

```sh
cargo +stable test --locked -p scylla --lib reader_tests
```

## What the checks establish

* `ReadChunks/report.json` records both kernels' checks of finite read
  progress and induction over any finite prefix of unrelated frames.
  A successful read consumes at least one byte and at most the remaining
  length. A zero read with a nonempty destination means EOF. The rank
  is the remaining length, with zero also marking detected failure. A
  header needs nine bytes. An empty body needs no further byte service.
* `ReadDispatch/report.json` records safety proofs for arbitrary selected
  and observed IDs and any finite scan. A publication changes Waiting to
  Ready once. The winner takes a registered waker if present. A waiter
  without a registered waker can poll and take the result directly.
* `turn/report.json` separates source adapter replay from the temporal
  certificate. The adapter checks promoted compiler paths through the
  first suspension, return or backedge. For each suspension it also
  checks that resume reaches the poll of the saved future and that the
  generated poll restores the same suspension on Pending. This live
  progress check leaves cancellation drop glue to the ownership checks.
  It checks header byte order, length, both body buffers, zero reads,
  event and response arguments, error propagation and loop restarts.
  The stream threshold and result opcode comparisons must use the
  expected promotion in the same coroutine and the exact Rust expression.
  Source spans also bind opaque operands and closures. The external decoder must use the same CQL
  dependency as the request encoder.
* The adapter reuses the [request checks](request_refinement.md) for
  layout, mutex ordering, closure publication, the initialized segment
  scan, router error and guard paths, and the waiter continuations.
  The earlier network and detection waits precede the selected suffixes.
  Both kernels check the composed progress transfer. On each side of
  the projection, every matching dispatch must reach the response, every
  detected error must reach failure, and handling an unrelated frame
  must return to the next read. The check follows the destination of
  each deciding event to its reachable terminal labels.

Relating model predicates to Rust, contracting finite chunks into one
read and interpreting a loop restart as a prefix step rely on the source
adapter. The models alone establish no Rust correspondence. The compiler,
MIR extraction, adapter, kernel toolchain and native arithmetic remain
trusted. This check covers the ordinary dev profile.

## Cases and assumptions

* Stream -1 uses the event path when a sender exists. A malformed or
  unexpected event or a closed sender fails the reader. Without a sender
  it ignores the frame. It also ignores IDs below -1.
* For nonnegative IDs the reader first [retires any keyspace permit](KEYSPACE.md)
  on the same stream. The ordinary reply path can also take the table lock
  when another operation holds access. The lookup, lock and any wake
  callback must finish.
* A dropped waiter is outside the live claim. A late frame can reclaim
  its orphaned slot without waking it. A free, absent or already Ready
  slot gives an unsolicited-frame error. After reuse the protocol has
  no generation tag. Assume the peer sends no stale reply for that ID.
  Dispatch concerns decoded bytes independently of query parsing.
* A silent peer can stall in the header or body. Each pending read needs
  positive byte service, EOF or an error. An endless stream of unrelated
  responses can starve the selected request even when every read
  finishes. The request argument requires a finite prefix ending in its
  response or terminal failure. No time bound follows.
* A full event channel must eventually grant this sender room or close.
  A competing router failure or guard drop can also end the wait.
  Runnable tasks need polls, wakes need delivery and mutex attempts need
  eventual acquisition, including locks earlier in the scan. Atomic
  operations, Tokio IO and channels, futures collection and iterators
  must obey the contracts in the report. Assume terminating parsers,
  tracing, conversions and destructors, adequate memory, no panic or
  process abort and guard cleanup on router cancellation.

Controls show a concrete stall after each service condition is removed.
Countermodels cover silent or unrelated peers, misrouting, skipped
waiters and repeated publication. Compiler controls alter the dispatch
ID, remove the router broadcast and change buffer and event arguments
before any freshness rejection. Additional controls loop each suspension
back to itself and swap outcomes on either or both sides of the projection.
Removing the explicit broadcast still invokes guard cleanup, so the router test checks the original error
along with wake counts.
