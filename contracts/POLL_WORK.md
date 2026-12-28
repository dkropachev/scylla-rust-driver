# Work in one request poll

The unit of observation is one normal call to a selected future's
`poll` in the ordinary dev build, including synchronous cleanup. It
starts fresh or at any suspended state. It ends at Ready or Pending.
A deadline cannot interrupt that call. The bound below counts work
and makes no promise about elapsed time, a whole request, or all tasks
on a runtime thread.

[the selected proof adapter](https://github.com/dkropachev/cpp-contracts/blob/ceef2026098a70c9535e8478208e31174ffa00da/cpp_contracts/scylla/check.py) writes two receipts. The kernels check
`PollWork.antt` and the counterexamples in `poll-work/report.json`.
The driver adapter writes `poll-work/binding.json` with the compiler
definitions, loop edges, rank cuts, longest segment lengths and normal
drop lengths. Both gates must pass. The source reduction trusts rustc,
the extractor, the reviewed source fragments and the adapter. It does
not prove executable equivalence in the kernels.

## Counting work

For a frame F, let L be its longest sequence of lowered basic blocks
between cuts, starting anywhere, and let r be the bound on cuts. Its
poll executes at most `(r + 1) L` blocks. This counts a final uncharged
segment and a possible partial iteration on entry. Removing the indicated
edges must leave an acyclic graph. Every normal drop path must itself be
acyclic. The adapter includes both sides of switches, skipping only
unwind cleanup and illegal entry after completion or panic. The Rust
state discriminant and branch tags must be valid.

| Frame | Cut or finite measure |
| --- | --- |
| Request fiber | At most 32 Ready charges across same-target and next-target retries, including failures to acquire a connection. A plan can be infinite if each individual next call returns. |
| Connection batch | At most 32 Ready charges across repeated Unprepared responses, including lookup and reprepare. |
| Session and single-connection paging workers | At most 32 Ready charges per worker poll, even if producer and consumer always keep up. |
| Schema agreement | At most 32 Ready charges per poll of the retry loop. Every disagreement and transient failure goes through the same checkpoint even if the interval is zero. |
| Schema version for one node | At most one backedge per connection in that node's snapshot vector. |
| Prepared execute | At most one backedge. It sets the saved flag. A second traversal requires the flag to be false. |
| Batch preparation | At most the size of the set to prepare plus the number of original statements. Each loop consumes one element of an immutable collection. |
| Speculative selection | At most `2 * retries + active + armed` backedges by the checked selection routes in `awaits.json`, initially at most `2 * max_retry_count + 2`. Only decreases on continuing Ready paths are needed here. |
| Remaining selected frames | Zero cuts. Includes unpaged entry, runner, generated attempts, page fetch, connection selection, wire operations, router and queue reservation. |

Every invocation of a child gets its own bound. In particular, the
outermost poll can do more than 32 attempts. Let B(F, input) bound one
block including its callees. A sufficient cap for one poll is
`(r + 1) L B(F, input)`. Compute B from the leaves upwards, adding to
local statement costs the maximum applicable call cost, child poll cap,
or drop cap at a terminator. A drop cap is the reported drop length
times a bound on its blocks, including child destruction. Inputs include
all finite values, frames, container capacities and callback outputs
encountered during the poll. This is a parameterized cost bound. It
does not assign machine instruction counts to opaque library calls.

* A submission uses at most 33,280 scan steps, even under continued lost
  claims. The same-source [allocation check](README.md#bounded-stream-allocation)
  and layout gate are prerequisites. Add the cost of up to one segment
  initialization, lock operations, publication and permit cleanup per
  submission. An individual response poll or allocated-stream drop has
  an acyclic graph. A pending slot may become an orphan. Late delivery
  and connection teardown are separate operations.
* Serialization of query, prepare and execute frames uses finite strings,
  metadata, paging state and pre-serialized value bytes. Charge copying,
  buffer growth, optional compression, parsing and decompression as
  functions of byte counts and allocated capacity. For N batch statements
  the collection pass visits at most N statements. Serialization rejects
  lengths above 65,535 before iterating. It otherwise visits at most N
  statements and calls the value iterator at most once per statement,
  followed by a mismatch probe and possibly a count. Include the latter's
  full cost, even for malformed inputs. Hash set iteration may inspect its
  entire capacity. The adapter pins the reviewed CQL bodies and collector
  where effects extraction is incomplete.
* Assume a finite maximum R from the speculative policy. One selection
  polls each enabled branch at most once. A FuturesUnordered stream poll
  polls at most its starting length of children, at most R + 1. Include
  queue maintenance and cancellation of up to R + 1 children in library
  costs. A tracing wrapper must forward one child poll per invocation.
  A timeout polls the runner at most once per invocation. No service by
  a peer or timer is required for the poll itself to finish.

## Inline response handling

A successful request can still handle keyspace and schema changes in
the same session poll. These handlers run after the request timer has
finished. The adapter follows the boxed handler, both response branches,
the cluster channel handoffs and the separate agreement timeout. The
timeout takes the checked retry loop as its child. On exhaustion the
loop leaves the most recent completed check available for timeout error
selection. Neither a check nor an interval has to suspend for this to work.

One check maps a finite cluster snapshot to at most N per-node futures,
where N is the number of known nodes. Each node iterates its own vector
of working connections and uses the internal unpaged query path. Charge
snapshot construction, filtering and agreement comparison to the sizes
and capacities of those collections. Assume a finite cost for one
`join_all` poll and drop, including its queues. For example, if each
inner stream poll visits at most N children and each Ready item consumes
a node, at most `N (N + 1)` child polls suffice including a final Pending.
Include cancellation of up to N children. Cluster workers servicing the
handoffs run separately.

## Checkpoints and premises

The adapter checks both effects traces of `Charge::poll`, including
the zero test, checked subtraction, refill, current context, wake call
and return variants. Each loop initializes a single saved counter
outside its recurrence. Its exclusive borrow goes into the pinned
checkpoint. Pending saves that state and immediately returns. Resuming
repolls it without restarting the plan, session, statement, or page.
Dropping the checkpoint requires no wake registration cleanup. In the
fiber, cancellation starts with the target span and has no in-flight
attempt at this suspension.

The wake may happen before Pending is observed. The executor, including
nested task collections, must record a wake of the current task across
this race, coalescing and waker replacement. A live runnable task must
eventually be polled. Cancellation may instead discard the wake.
Continually retrying tasks can remain runnable, but the checkpoint never
spins waiting for work or polls a child to manufacture a wake.

The charged code and all opaque subcalls require normal Rust execution,
CPU service, finite lock and atomic service, and sufficient resources.
Supply finite per-call costs for the allocator, runtime and channels,
iterator methods including filtering and count, serializers, codecs,
routing and connection choice, callbacks including retry decisions,
history and tracing, waker operations and all destructors. A blocking
callback or an iterator that never produces its next item can still
stall the poll. Independent background writer, reader and shutdown
tasks and general user futures are outside this result. Whole-request progress with finite plans and retry
limits has additional [deadline premises](TIMEOUT.md).
