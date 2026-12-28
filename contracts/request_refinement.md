# Live request progress

Set the [verifier environment](README.md#individual-proof-adapters) before running the commands below.

`verify_requests` checks one uncancelled invocation of
`RouterHandle::send_request` in the ordinary scylla build. Each row has its
own temporal theorem, source identities, transfer certificate, two AnTT
kernel receipts, named premises and counterexamples. The earlier
`Progress.antt` model checks remain separate.

| Claim | Trigger | Required result | Progress premises |
| --- | --- | --- | --- |
| Capacity | First poll or a live waiter in the reservation queue | This request receives a permit or observes closure | Queue service in order or closure, notification delivery, scheduling |
| Response | The request is sent with a registered stream | The caller returns the matching response or connection error | Matching input on a live connection, detection on a broken one, lock acquisition, delivery, scheduling |
| Repoll | Resolution of the live wait | An active poll consumes Ready, or the pending wait is woken and polled again | Lock acquisition, delivery, scheduling |

The response claim starts after submission. A permanently full channel can
prevent reaching it. The [bounded scan](README.md#bounded-stream-allocation)
after admission can return an allocation error under contention. A slot
claim still needs lock service before the request can be sent.
Repoll has no network or queue premise. A peer that never responds may leave
the waiter unresolved forever.

## Source relation

`request_evidence.py` checks the selected argument origins and control flow
before constructing a relation. The adapter recognizes a narrow fragment.
It rejects unsupported shapes. In particular, closures without separate
effect graphs use the complete selected source body after removing standalone
line comments and folding whitespace. The source slice must match rustc's
fingerprint. The promoted stream comparison uses the call span to check the
constant hidden by promotion.

* Both permit routes pass the same request and the acquired permit to
  `RouterHandle::submit`. The boxed waiter captures the request and router
  before any ID allocation. On closure the selected handler returns the
  stored connection error or ChannelError. On allocation failure both
  request and permit drop and the outer call returns the allocation error.
* A winning atomic operation yields an ID. The allocation, slot lookup,
  outgoing frame argument and returned stream handle use that same ID.
  The separate scylla-cql inventory binds `SerializedRequest::set_stream`.
  Cargo assigns distinct crate identities when compiling a dependency
  and selecting it directly. The adapter checks the workspace dependency,
  same clean revision, selected profiles, external call target, and exact
  selected implementation and MIR. It checks the two header bytes at
  offsets 2 and 3 for all 32,768 possible IDs.
  The layout check covers every nonnegative i16. The two fence orders and
  lock handoffs require registration to see closure or the scan to see
  the installed slot. Each pass of the scan consumes a slot in a finite
  slice, with at most 32,768 entries across all initialized segments.
* The transport boundary is a matching decoded Ready frame from
  `read_response_frame`, an error from the router's `try_collect`, or
  destruction of the associated guard. From these points the checked
  reader path calls `complete` with the frame's ID and payload, and the
  router error and guard paths call `fail_all` on the same streams. The first
  locked publication wins. Duplicates preserve the result. The response
  graph projects competing outcomes onto the winning publication and
  retains its success or failure through poll, release and caller return.
* Before publication, the response graph allows any poll phase at the
  winning lock acquisition. The separate waker theorem checks how those
  phases arise. It tracks registration, replacement, spurious repolls,
  notification before Pending returns and coalescing. Live requests exclude
  cancellation. A poll that already sees Ready needs no new notification.
  Saved fields and resumption use the separate outer and boxed frame
  certificates. The graph retains the selected payload when it forgets
  the concrete identity of a replaced task.

## Limits and replay

The trusted adapter interprets the selected source and MIR. AnTT checks
the resulting transition, fairness and progress obligations. rustc, the
extractor, the adapter and the kernels are part of the trust boundary.
This check does not establish executable preservation or progress of the
entire reader loop, writer, transport, or router task. The reader and router
paths cover the indicated inputs. The caller and boxed reservation are the
two futures checked across repeated suspension. The caller stays live,
finite synchronous sections get CPU time and calls return normally except
at modeled waits. The reports state the Rust library, Tokio, mutex,
atomic, standard byte conversion and generation assumptions. In particular a stale frame
cannot stand in for the response to a later request on a reused ID.

Use freshly extracted ordinary scylla and scylla-cql inventories from the matching verifier checkout.
The first command checks the paths, mutations and premise omissions. The
second also checks both kernels in a fresh output directory.

```sh
export PYTHONPATH="$VERIFIER"
python3 "$ADAPTERS/test_request_refinement.py" "$INVENTORY" --cql "$CQL_INVENTORY"
python3 "$ADAPTERS/test_request_refinement.py" "$INVENTORY" --cql "$CQL_INVENTORY" \
  --lock "$VERIFIER/environment/toolchain.lock.json" --kernels build/request-proof
```

Each `omitted` entry in a claim's `report.json` gives a prefix, trigger,
suffix and repeatable cycle with edge IDs from its adjacent `spec.json`.
Only one fairness set is removed per witness. These finite diagnostics
distinguish a full queue, silent peer, undetected failure, unavailable lock,
lost delivery and starvation from a changed compiler path. The separate
Rust tests include `stream_slots_queued_requests_wake_on_capacity_and_shutdown`
and `stream_slots_hand_over_responses`.
