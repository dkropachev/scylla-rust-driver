# Request guarantees across interruption and restart

[Issue #218](https://github.com/dkropachev/cpp-contracts/issues/218)
asks whether every accepted request returns, completes local cleanup and
leaves a recoverable result even if the client or hardware fails. Each
part of that guarantee has a counterexample.

## Where the execution ends

Let the writer flush a complete frame and the peer read it. Stop the
client process before the next poll or destructor. No instruction of
that client remains to return to the caller, release the stream through
Rust code or join a worker. Even if the client first publishes a response
and closes the router, the caller still needs to consume that response.

For recovery, compare a write that the server applied before the stop
with one that never reached the server. Destroy all records of the
operation and the affected data in both histories, including replicas,
backups, logs and client copies. Give a replacement process the same
inputs in both cases. It must produce the same answer although the
right answers about past execution differ. Even a correct algorithm
cannot reconstruct every lost history. Permanently denying a recovery
task CPU or memory can prevent any answer even when the data survive.

## Failure model and remaining obligations

Assume correct Rust execution and hardware up to a single **fail-stop**
event. The client then stops taking steps and loses volatile state.
Earlier observations remain valid. This model excludes silent corruption
before the stop. A corrupted stream ID, for example, could already
invalidate response attribution. A recoverable error instead leaves the
process running with enough memory, stack, CPU, timer service, lock
access and wake delivery to execute its error path.

The [request progress contract](../boundaries.toml) requires a live task.
The [stream-slot ownership contract](../../scylla/src/network/connection/stream_slots.rs) depends on
normal Rust execution, including the required drops. With those premises
up to the stop, the checked safety invariants constrain each executed
prefix. Ending that prefix supplies no evidence of eventual progress.

| Interruption | [#159 exceptional paths](https://github.com/dkropachev/cpp-contracts/issues/159) | [#180 shutdown](https://github.com/dkropachev/cpp-contracts/issues/180) |
| --- | --- | --- |
| All stream IDs occupied | Return `UnableToAllocStreamId`, drop the permit and enqueue no frame for that attempt. | Account for the failed attempt. Existing owners still need their own dispositions. |
| Detected write error with a pending waiter | Publish the connection error, wake the waiter and release its ID on consumption. Preserve an earlier winning result. | Close the failed router and account for waiters. Other workers still need service to stop. |
| Client stops after send | Ownership held through the stop. No later release or caller result follows. | No local drain, cancellation or join can be required after the stop. Remote execution may continue. |
| Client stops after slot publication | The winning value was in memory. Its caller may never observe it. | A wake cannot restart a dead process. No completed shutdown follows from publication. |
| Client stops after router guard cleanup | The channel closed. A published response can still hold the ID until consumption. | Only the completed router cleanup is known. Caller return and session-wide shutdown remain unobserved. |
| Restart after storage failure | A new process has no old stack to unwind. Recover only what surviving evidence establishes. | Create a fresh session. Reconcile outstanding effects and reclaim remote resources independently. |

Stream ID exhaustion is a bounded allocation failure. It says nothing
about successful heap allocation. A fallible reservation can report an
error when its caller has reserved enough resources for rollback.
[Stream storage](../../scylla/src/network/connection/stream_slots.rs)
uses infallible collection interfaces to construct segments and track
orphans. Exhaustion there can abort the process. Budget those allocations
or redesign them before promising recovery from such failures. During
ordinary unwinding, account for initialized values whose destructors run.
A process abort, an aborting panic or termination during cleanup offers
no guarantee that remaining destructors run. Exhaustion that blocks a
task indefinitely instead violates its progress premises.

[Session shutdown](../../scylla/src/client/session.rs) closes admission
and, on the graceful path, waits for in-flight work. Forced shutdown
still needs the runtime to stop tasks. Dropping a session initiates
shutdown without waiting. Neither task cancellation nor a connection
error proves rollback of a server-side effect. Process exit can leave
the OS to reclaim local resources. A peer must eventually detect the
disconnect or expire a lease to reclaim its session state. A lease needs
a serviced clock and enforcement independent of the dead client.

## A bounded recovery contract

With a surviving durable operation journal, a live recovery agent and
available resources, restart can enumerate recorded intents and resume
reconciliation. Persist an ID and intent before sending. To determine
the outcome or safely replay a non-idempotent effect, require an
authoritative server record atomically tied to that effect, deduplication
and retention covering the recovery window. Without that evidence report
an unknown outcome. An intent alone establishes no commit.

Redundancy can tolerate a specified number of failed storage domains if
at least one correct, sufficient copy survives and remains accessible.
Reserved capacity can keep error reporting and recovery runnable within
a stated load bound. No finite replication or reservation covers loss
of every copy or permanent denial of every resource.

## Reproduce the boundaries

Run the [fault tests](../../scylla/src/network/connection/stream_slots/termination.rs)
from a fresh experimental checkout on Linux.

```sh
cp contracts/baseline.lock Cargo.lock
git apply contracts/experiment.patch
cargo +1.98.1 test --locked -p scylla --lib stream_slots::termination
cargo +nightly-2026-08-20 miri test --locked -p scylla --lib termination::write_failure
```

One test occupies all 32,768 stream IDs on a single fixture. A second
breaks the writer's in-memory pipe while leaving the reader pending.
The [router](../../scylla/src/network/connection.rs) publishes the write
error to the waiter. The tests check permit or slot release on the
respective paths. They never exhaust host memory.

The process test runs the same test binary in four isolated children.
Each writes an event log for its parent. The peer reads CQL OPTIONS
and, if allowed to continue, returns SUPPORTED. Three children call
`std::process::exit(77)` after send, publication or router closure.
Only the uninterrupted child observes caller return, a cleared slot
and the final stack destructor marker. This exercises the absence of
stack unwinding. The temporary observation log is not a durable journal.
Miri checks the broken write with tracing disabled because isolated
Miri lacks a wall clock. The subprocess test runs on stable Rust.
These executions supply witnesses for the fault model. They do not
prove whole-session shutdown or implement persistent recovery.
