# PREPARE and USE on a connection

[Issue 283](https://github.com/dkropachev/cpp-contracts/issues/283) concerns
overlap at the peer. [Cache agreement](PREPARED.md) separately requires an
appropriate keyspace generation and a compatible server identity.

## Scope

Direct preparation, cache misses, queries with values, batch preparation
and both UNPREPARED recovery paths reach `Connection::prepare_raw`.
Pool fanout and keyspace setup for newly opened connections use
`Connection::use_keyspace`. On one open connection the driver waits for
all earlier PREPARE replies before issuing a USE. It waits for the
complete USE reply before issuing another USE or PREPARE. PREPAREs can overlap each other. QUERY, EXECUTE,
BATCH and keepalives bypass this admission step. Other connections have
independent permits.

A peer must finish each operation before replying, apply a successful
USE to subsequent requests on that connection, match the outstanding
stream generation exactly once and respect the statement identity and
schema premises in [PREPARED.md](PREPARED.md). A stale reply after ID
reuse can free the wrong permit. A peer returning a previous binding on
every node can defeat cross-node comparison. Raw CQL stays opaque. A user-issued QUERY that
changes the default keyspace can race preparation before the driver
observes SET_KEYSPACE. Use the session keyspace API and await success
before relying on unqualified names. Concurrent calls can still span
different defaults or different stages of fanout across connections.

## Ownership and progress

1. A fair Tokio semaphore grants one permit to PREPARE and all 32,769
   permits to USE. The extra permit lets a caller observe allocation
   failure even when 32,768 submitted PREPAREs occupy every stream.
   A semaphore waiter holds no writer capacity. After the grant, the
   caller reserves writer capacity. Dropping before submission cancels
   any pending wait and returns locally held access.
2. The synchronous handoff installs the permit under the allocated ID
   before sending the frame. A dropped or timed out caller can leave an
   orphan. Its permit stays with that ID. The reader removes the permit
   before publishing the response or reusing the ID. A caller can remain
   unpolled with a Ready slot while the next operation proceeds.
3. On router failure or abort, `fail_all` publishes the error, closes
   admission, drains registered permits and scans the slots. A racing
   registration either precedes the drain or sees closure under the
   table lock. The scan or allocation itself publishes the slot error.
   No access transfers to a replacement connection.

Untimed progress requires service or cancellation of earlier semaphore
waiters, including a waiter granted access but never polled again and a
caller blocked while reserving writer capacity. A submitted conflict
needs a reply or connection retirement. One silent orphan can suffice
to block a switch indefinitely without a serviced timeout or retirement
policy. The pool's switch deadline includes waiting for access. On
expiry the pool removes outstanding connections. Other owners can retain
the old connection. A session deadline or caller drop does not retract
an already dispatched worker request. See [completion](COMPLETION.md),
[deadlines](TIMEOUT.md) and [retirement](cancellation_refinement.md).

## Costs

On x86-64 with Rust 1.101.0, the measured `RouterHandle` grew from 448
to 512 bytes, including `StreamSlots` growing from 400 to 464. Each slot
remained 40 bytes. A separate Arc holds a 40-byte semaphore payload.
The sparse table has at most one entry per occupied ID. Each key and
owned permit pair took 24 bytes before bucket and allocator overhead.
Capacity may remain after a burst. These layout measurements exclude
Arc headers, waiting futures and allocator overhead.

Each nonnegative response checks available capacity. When capacity is
full, the reader skips the table. For a matching ordered response the
earlier acquisition precedes the channel handoff, and one router task
polls both writer and reader. The reply follows the write, so the
permit is still charged under the stated peer and Tokio contracts.
While access is held or capacity is assigned to waiters, even ordinary
replies can take a short table lock and perform one lookup. Table
growth, contention and wake callbacks need service. The reader releases
the mutex before dropping a permit.

## Evidence and limits

[The ordered send adapter](https://github.com/dkropachev/cpp-contracts/blob/41ef4f5d83b1a04c7452207bf217bd48d70bc2f4/cpp_contracts/scylla/keyspace_evidence.py) checks the permit
counts, branch outcomes, table operations and three waits in ordinary
dev MIR. The request and cancellation adapters check stream identity,
handoff order, matching reader dispatch, shutdown and saved owners on
drop. [The safety model](Prepared.antt) proves `exclusive` by conservation
of capacity for each finite prefix on an open connection. Its separate
countermodels admit a shared USE or return access on cancellation while
a PREPARE is still live. The theorem assumes semaphore accounting and
correct retirement of each stream. It does not require a stable cache
generation. The compiler, extractor, source adapters, normal Rust
execution and library semantics remain trusted.

Run the ordinary source job in [README.md](README.md) and
`cargo +stable test --locked -p scylla --lib keyspace`. The scripted
peer checks real CQL frames without contacting a cluster. Full Rust
refinement, executable preservation of the new semaphore and table,
unexamined configurations, peer internals and whole-driver coverage
remain outside these claims. Track gaps under
[#183](https://github.com/dkropachev/cpp-contracts/issues/183) and
[#189](https://github.com/dkropachev/cpp-contracts/issues/189).
