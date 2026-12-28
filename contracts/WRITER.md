# Writer service

Set the [verifier environment](README.md#individual-proof-adapters) before running the commands below.

## What the bound counts

Admission is publication through `Permit::send`. The FIFO order is
publication order, even when producers acquire permits in another order.
A blocked sender holds no stream ID. The existing capacity proof in
`nested_request.py` requires queue service, delivery and a fair repoll of
a live reservation. Older reservations must publish or release their
permits. A cancelled reserve loses its place. Rejection, closed channel
and allocation failure can all precede admission.

`WriterQueue.antt` proves that free, reserved and queued slots sum to
1024 under Tokio's single-use permit rules. Count a grant to a waking
sender as reserved. Receiving a frame returns one credit immediately.
A publisher holding a permit has at most 1023 queued predecessors.
One more predecessor can be in `write_all` outside the channel. A
replenishing producer cannot overtake an admitted frame.

A successful `write_all` counts as one write. Its cursor advances on
successful partial writes and stays fixed on Pending. The cursor proof
assumes that each short write accepts precisely the indicated prefix.
A zero-length write on a nonempty suffix yields a write error. The
8192-byte buffered writer can pass data downstream before explicit flush
or retain it until flush. No flush or error establishes server execution.

The writer stops a batch after 64 successful frame writes, before
receiving another frame. It flushes and yields before starting the next
full-load batch. A shorter batch flushes when an immediate receive
fails and coalescing is disabled. With coalescing enabled, each such
miss permits one yield or one configured sleep and one retry. A success
spends another batch credit. A second miss ends the batch. Channel EOF
drains published frames and finishes successfully.

In `Writer.antt`, rank starts at the predecessor count plus 65.
Each older write removes one predecessor. Writing the target leaves
at most 63 additional writes and one flush. This bounds every unfinished
prefix by 1088 successful frame writes from admission, including the
target. The next service opportunity must then flush or report failure.
A preceding flush, coalescing waits and receives can be part of a single
write opportunity. There is no bound here on bytes, polls or elapsed time.

## Conditions and failure

The temporal theorem requires service of each individual opportunity.
The live writer and router must receive their wakes and be polled, timers
must progress, synchronous work including logging must return, and the
transport must eventually accept bytes, finish flushing or return an error.
Connection teardown can instead report failure. This excludes a perpetually
pending socket, process death, panics and a stuck lock or callback.

A write or flush error terminates the writer. The router invokes
`fail_all` before reporting the connection error. Dropping its guard
publishes a fallback failure before closing the receiver. Blocked senders
observe the stored failure and unresolved waiters are notified under
the existing slot and wake premises. Already resolved requests retain
their result. Cancelled callers have no obligation to observe failure.
An error can follow partial transmission and does not roll back bytes.

## Evidence and limits

Run from the clean driver in the pinned proof image with a fresh output path.

```sh
python3 "$ADAPTERS/writer.py" build/check/writer --lock /workspace/environment/toolchain.lock.json
```

The source check follows the ordinary driver build from channel
construction to the router, submission and error paths. It checks
the compiler-selected writer expression, counter operands, all six
Pending/repoll links and 14 normal paths between frame boundaries.
The matching `scylla-cql` inventory binds the stream ID write and the
writer's `get_data` call. Borrowed slices have no effects receipt, so
the source check requires the selected getter to return `&self.data[..]`.
An isolated recompile that skips the first byte must fail this check.
The recorder compares actual bytes to an independent CQL v4 OPTIONS
header. The lowered cancellation drop graph and Tokio implementation
are outside this check. The two kernel reports prove the safety and temporal
models separately. The mapping from these source checks to the model
assumes FIFO and the Tokio I/O rules above. No whole-driver or binary
verdict follows.

Removing the cutoff in a compiled copy admits a cycle from frame access
through successful write and immediate receive back to frame access
without a flush. A one-slot queue replenished at each write realizes this
cycle. The infinite witness uses mathematical batch counts. A debug
counter overflow in the mutant would be a panic, also outside the service
guarantee. In the queue controls a faulty send retains the last permit
and a faulty write restarts after four bytes. Their resulting counts
violate the slot and byte conservation laws respectively. The stalled
write control removes transport service.

## Reproduction and local measurements

```sh
cargo +1.98.1 test --locked -p scylla --lib writer_tests
cargo +1.98.1 test --locked --release -p scylla --lib writer_tests::measure_writer -- --ignored --nocapture
```

Run the same test module with the old and new writer. Each release run
drains 501 prefilled channels of 1024 nine-byte OPTIONS frames through
the buffered writer into an immediately ready in-memory recorder with
coalescing disabled. Setup is excluded. These are the medians of five
alternating runs on a shared host.

| Writer | Million frames/s | Median first flush | p99 first flush |
| --- | ---: | ---: | ---: |
| Drain until empty | 29.10 | 35.14 µs | 41.79 µs |
| Stop at 64 | 23.88 | 2.36 µs | 3.70 µs |

The extra flushes and yields cost about 18% of throughput in this
small-frame recorder. Socket, TLS and server costs are absent.
