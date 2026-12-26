# Stream cancellation and retirement

`verify_cancellation` checks the ordinary scylla request path for an arbitrary
nonnegative stream ID on one connection. It produces two claims.

* **Generation safety** holds without fairness. Until the old reservation
  has reset its slot and cleared its bit, another claim cannot win.
  Final storage destruction ends ownership without making that storage
  available for reuse.
* **Retirement** starts when destruction begins with a stream or a release
  is in progress. With the progress premises below, that reservation reaches
  its clear or storage destruction. Cancellation before allocation owes no
  release. The proof gives no elapsed time bound.

## How the code determines ownership

The adapter reuses the [request path checks](request_refinement.md) for
permit transfer, submission, registration, ID arithmetic, segment lookup,
shutdown visibility and reader dispatch. Its own checks follow the
`StreamSlots::new` result into an `Arc<RouterHandle>`, the cloned Arc into
the router guard and the original Arc into the connection. A request and
reader borrow the same storage. The adapter checks observed callers of
mutating slot operations and rejects a custom destructor on storage or
the response future.

The outer and boxed coroutine certificates separately check saved values,
resumption and generated drop paths. The outer unpolled frame drops its
request. The boxed reservation drops its Tokio waiter and captured request
without a stream. At response suspension, the frame destructor drops the
pinned `ResponseFuture`. The checked submit and poll paths establish that
the stream field holds exactly one `AllocatedStream` until a ready poll
takes it. Rust structural drop then invokes its destructor once. A ready
poll instead consumes the stream, forgets that destructor and releases once.

The slot lock orders publication and destruction. Each row below records
the state visible after the critical section. If an operation blocks inside
it, the reservation stays held. No competing slot operation can observe
a partial tracker update.

| First operation | Slot and tracker | Next step |
| --- | --- | --- |
| Drop while waiting | Orphaned, both indexes contain this ID and one timestamp | Keep the bit set |
| Late response | Take the orphan, remove both index entries using the stored timestamp | Unlock, then release |
| Response or shutdown while waiting | Ready with the response or failure | A ready poll or drop resets the slot and releases |
| Shutdown after orphaning | Orphan and bit unchanged | A matching late response or final storage destruction retires it |

The old callback can still be running while a new generation uses the ID.
The wake follows unlock and has no remaining write to the slot or bitmap.
The relation conservatively permits a late completion even after channel
closure while storage is still alive. A new allocation observing closure
can succeed but starts in `Ready(Err)`. No open waiter is installed there.

The finite graph retains the first generation and a reuse flag. Each new
winning claim renames its fresh generation to current. Earlier generations
have no owning handle or release left. This allows indefinitely many reuse
cycles. Other IDs use distinct slots and bits. Their lock contention, failed
claims and unrelated activity can delay a transition indefinitely.

## Premises and limits

CQL identifies a stream by ID alone. The protocol must deliver only matching
frames on this connection, at most once, with no stale frame after reuse.
A negative witness replays an old packet against the new waiting slot.
The real completion branch would accept it. The request checks separately
bind the serialized header. This claim starts from the ID passed to
`set_stream` and a decoded frame supplied to the reader.

Safety uses normal Rust execution without panic, abort, poison or allocation
failure, exclusive polling and dropping, structural destruction, Arc and
collection semantics, Tokio permits, waker contracts and Rust memory rules.
No step must eventually occur for safety. For progress each of the following
premises has a separate omission cycle.

| Premise | What may otherwise stall |
| --- | --- |
| delivery | No matching late frame, failure or guard cancellation reaches the router |
| locks | The late handler waits indefinitely for slot or tracker access |
| drop-locks | The destructor or finite shutdown scan cannot acquire a lock or finish a library call |
| teardown | After closure the last owner keeps the allocation alive forever |
| schedule | A worker stops after unlock before its atomic clear |

The trusted Python adapter interprets the selected source and MIR with
rustc and the extractor. AnTT checks both frame certificates and the
resulting relation, safety and temporal transfer with both kernels.
This scope excludes compiler preservation, arbitrary unsafe callers,
whole-driver liveness and network implementation verification.

## Replay

Use the matching verifier and freshly extracted ordinary scylla inventory.
Omit both optional flags for the source, graph and mutation checks alone.

```sh
PYTHONPATH="$VERIFIER" python3 contracts/test_cancellation_refinement.py "$INVENTORY" \
  --lock "$VERIFIER/environment/toolchain.lock.json" --kernels build/cancellation-proof
cargo +1.101.0 nextest run --locked --all-features -p scylla --lib stream_slots_cancel
cargo +nightly-2026-08-20 miri test --locked -p scylla --lib stream_slots_cancel
```

The cancellation report includes the frame receipts, selected guarded
effects, four safety witnesses and the five omission cycles. Replay the
cycles using edge IDs in the adjacent `spec.json`. The Rust tests exercise
IDs 63, 64, 127 and 128, reuse during an old wake, late completion after
closure, and final destruction with a remaining orphan.
