# Connection pool membership and refill

Set the [verifier environment](README.md#individual-proof-adapters) before running the commands below.

A connection can fail while the disconnect callback waits in the refiller's
queue. A second race occurs when an opening reports an older shard layout
after another opening has changed the pool. The pool checks the router's
published failure before selecting a member. Each opening also carries an
identity that changes when the refiller adopts a new layout.

## What a checkout guarantees

A checkout loads an immutable ArcSwap snapshot. Only a nonempty Ready
snapshot supplies candidates. A successful checkout clones a member whose
own stream table still has no published failure at its probe. Failure
publication is monotone, so that connection was also live at the snapshot
load. It can fail or leave the pool before the checkout returns. The driver
cannot see a remote failure before the local router detects it.

The negotiated shard places a connection in its bucket, even if a source
port targeted a different shard. A non-sharded host has one bucket.
For a shard checkout the driver tries the requested bucket first. If all
its members fail the probes, or that bucket is absent, any live bucket can
serve the request. A custom hint too large for a u16 still maps to zero.
The random starting offset is uniform within a healthy bucket. Skipping
failed entries can bias selection toward their live successors. When
every member fails, the pool reports Broken with a recorded router error.
Bulk checkout similarly filters failed members and requires a nonempty
result. An already issued checkout keeps its Arc across resharding or
pool closure.

## Publication and ownership

The refiller alone mutates the active and excess vectors. It accepts
[successful setup](CONNECTION_SETUP.md) only after any required USE
succeeds for the current keyspace and the router passes a failure check.
A later failure can still race publication. Existing active members can
be switching keyspaces. These checks establish the admission condition
and do not serialize queries with a concurrent session keyspace change.

* Each layout has an Arc identity. Both opening modes and the USE
  continuation carry the identity captured before polling. A different
  sharder replaces the vector and identity together in the worker.
  An obsolete completion cannot change the layout, publish a connection
  or start a fallback. Dropping even compatible late results may require
  another fill. A rejected successful open or failed USE releases the
  connection metric. Failed opens never incremented it.
* Each setup still eligible after resharding must fit the current host
  or shard limit. Capacity counts active members. Pending openings and
  excess connections used to influence server shard assignment are
  separate. They never appear in the published snapshot. The host policy
  retains no excess connections. The shard policy clears excess above
  ten times the shard count, and when the pool fills.
* A disconnect stores a Weak reference to the precise allocation used
  for insertion. A successful upgrade can still name an evicted Arc.
  Removal checks identity even in the same shard. Other generations
  retain their own [stream slots](request_refinement.md), including when
  stream IDs coincide. Unpublishing a member cannot reclaim its table
  while a checkout holds it. The router and drop guard fail its waiters.
  Reclamation also needs all snapshots, pending switches, checkouts and
  router owners to release their references.
* Shutdown takes effect at refiller drop, including cancellation before
  first poll or during backoff. Drop publishes Closed and wakes waiters.
  Abort can race a running poll before that point. Session shutdown
  requests abort under the task registry protocol and waits for tracked
  tasks. A stale notification cannot recreate the dropped worker.

## Conditional recovery

On a stable layout and keyspace, assume old events drain, no new active
members fail, no shutdown occurs, and all configured counts and times
fit. The worker retries a nonfull pool when outstanding attempts drain.
A stale last event takes the same scheduling path. Failed ordinary fills
use the error delay. A route notification can reset the policy. An empty
pool starts with one attempt.

Assume runnable tasks and ready select arms get service, policy calls
return finite delays, timers advance without endless rearming, and all
handshakes and keyspace switches settle. For each outstanding deficit,
assume that after finitely many unsuccessful batches a live connection
reaches an eligible vacancy. A reachable peer can still assign only full
shards through the ordinary port forever. Shard-aware requests can also
miss. With these assumptions, induction over missed batches yields one
useful admission. Induction over the finite missing count yields a full
pool. There is no elapsed-time guarantee.

## Evidence and limits

Run in a fresh locked proof checkout after the ordinary inventory step
of [check.py](https://github.com/dkropachev/cpp-contracts/blob/ceef2026098a70c9535e8478208e31174ffa00da/cpp_contracts/scylla/check.py). The second command runs on stable with real
loopback sockets and scripted CQL peers.

```sh
python3 "$ADAPTERS/pool.py" build/check
cargo +stable test --locked -p scylla --lib --features metrics connection_pool::tests::
```

The output directory is `build/check/pool`.

* `source.json` binds ordinary default-feature rust-dev receipts to the
  clean revision. It checks normal MIR argument origins and branches
  for setup, insertion, publication, selection, owner removal and drop.
  It follows queued generation captures through the opening and USE
  futures, checks the refiller's cancellation entries and selected
  callback and scheduling paths, and reuses the setup and stream
  ownership checks. The surrounding tracing-heavy routing and reshard
  code, count functions and worker loop also have reviewed source
  fingerprints in `pool_sources.tsv`. A change requires review of
  that mapping. The hashes alone prove no control flow.
* `safety/report.json` contains both AnTT kernels' receipts. The
  generated `Pool.antt` appends the observed gate outcomes, using one
  representative per equality and order branch. Unreached gates get
  permissive values so an earlier rejection must stand on its own.
  Separate theorems quantify over arbitrary generations, finite probe
  lists and capacity histories. The worker model overapproximates
  possible events after closure.
* `progress/report.json` holds the two-kernel temporal replay.
  `summary.json` records starvation cycles when individual service
  assumptions are omitted. Those small service graphs illustrate the
  premises. They do not extract a complete Tokio scheduler.
* Negative checks change the selected MIR, including owner comparisons,
  early success, capacity, backoff and drop. Six additional altered
  publication traces must each fail elaboration at the generated
  `observed` theorem. The scripted tests control the order of real
  completions and disconnects and also exercise a running worker during
  retry and shutdown.

The source adapter and its abstraction are trusted. So are Arc and Weak
identity and lifetime, ArcSwap snapshots, OnceLock visibility, ordinary
iterator and vector operations, Tokio task and select semantics, reported
shard metadata, and sufficient resources without panic. Host ID
disagreement remains diagnostic. No peer authentication beyond the
selected setup configuration, global freshness of server topology,
exhaustive concurrent interleavings, full Rust refinement or executable
preservation follows from these checks.
