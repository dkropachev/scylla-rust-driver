# Metadata snapshots and schema agreement

Set the [verifier environment](README.md#individual-proof-adapters) before running the commands below.

## What a reader observes

`Session::get_cluster_state` loads one Arc from the session's ArcSwap.
A held Arc keeps its own node map, ring, keyspaces and locator inputs.
A token lookup on that state uses its keyspace strategy and its locator.
A later lookup on the same Arc can still see a removed node. Two separate
loads can legitimately straddle a publication. Take one Arc when both
answers must come from one snapshot.

For each retained peer identity the ring may contain zero or many tokens.
Topology construction sorts peers by address and keeps the first entry for
each host ID, inserting the same node Arc into the map and ring. The driver
can reuse nodes and pools. A partial re-read reuses the previous topology
only if both the node identities and the sorted token and node pairs match.
Rebuilding a locator uses the selected ring, resolved keyspaces and tablet
maintenance with removed and recreated nodes. Tablet feedback is serialized
by the same cluster worker. The proof projects a host's presence in the ring
and map and one keyspace's strategy. Token order, tablet ownership and
[replica selection](PLACEMENT.md) have separate obligations.

Pools, connectivity, listener calls and the client routes subscriber can
change independently of the Arc. The subscriber applies address changes
before pool creation. A DOWN hint probes the current pools. UP hints
request refill on the selected state. Host callbacks can run before
publication. A failed query on a held node and a successful new load that
no longer contains that node are compatible.

## Which updates count

The metadata worker owns the control connection and a plan of outstanding
work. Topology and status events schedule a read of the whole peer list.
Status hints coalesce by address. Schema events accumulate by keyspace
until the periodic tick. A keyspace drop removes the entry. Dropping a
table requires reading the surviving keyspace again. Client routes events
request the affected pairs. Different partial fetch types may finish in
either order. A busy slot defers the next fetch of the same type.

A full refresh replaces running partial futures and subsumes earlier
planned work. Events during the fetch can schedule later work. Requests
received during a full fetch wait in the channel. A concurrent connection
relocation can fetch a second full response. Every completion on the
active connection marks an in-flight relocation outdated. If the delayed
candidate then wins, adoption schedules a fresh full fetch and discards
its metadata. Even a current candidate cannot answer a pending explicit
request with data it might have read before that request.

The single pending update slot keeps the newest full result and all
outstanding response channels. Partial topology replaces the entire
peer list. Partial schema replaces or removes only named keyspaces.
A per-keyspace error can preserve an earlier good entry in the slot or
the published state. Without one, the keyspace is unavailable. The error
schedules another read unless a newer event or full fetch takes precedence.
Consequently a snapshot may contain values fetched at different times.

The cluster worker applies each received update to a single base Arc.
Unchanged partial data may produce no publication. If there is no shared
enabled node, the worker waits for pool initialization. It stores the new
Arc before sending success to the merged full-refresh waiters. A requester
may load an even newer state by the time it resumes.

A failed partial fetch schedules a full refresh. A failed full fetch on the
current connection sends the worker back to establishment with its pending
request. Establishment failure can send that error to the requester.
A closed request or response channel maps to session shutdown. Failed
fetches themselves publish nothing. Other pending successful work can
still advance the view. Initial fallback metadata, server reads across
multiple tables, missed events and stale replicas preclude an unconditional
freshness claim.

## What agreement certifies

Each check pins a new snapshot and visits the known nodes. A node with
no working pool is skipped. If all fail, the first pool error escapes.
For each working pool, try its connections until one returns a single
schema UUID from `system.local` at ONE. If none succeeds, preserve the
first non-broken error or, when all broke, the first broken error.

The driver joins all node jobs. A required host, normally the coordinator
of an automatic schema change wait, must be present and successful. Its
failure or absence takes precedence. Other node errors fail the check,
except for pools with only broken connections. At least one version must
remain. `Ok(Some(v))` requires every reported version to equal the first
one, `v`. A split yields `Ok(None)`. The winning round alone determines
the result. Its observations need not be simultaneous and say nothing
about an excluded host or the freshness of the agreed UUID.

The wait retries disagreement and retryable errors after the configured
interval, yielding at the [poll budget](POLL_WORK.md). A fatal error
returns immediately. When the outer timeout wins, the last completed
transient error wins over Timeout. A last disagreement or no completed
check yields Timeout. A pending check leaves the preceding outcome intact.
The deadline is cooperative. There is no fixed retry count or hard bound
on synchronous poll duration. Automatic metadata refresh, when enabled,
runs after agreement and can separately fail.

## Conditional progress

* For convergence, the live wait gets polls, wakes and interval service.
  Each joined round finishes, and no fatal error or timeout intervenes.
  After finitely many negative rounds a complete round has at least one
  reported version, no disqualifying error, a successful required host if
  any and one UUID across all observations. A sufficiently long stable
  membership and schema interval with reachable participants and timely
  replies suffices. Stability after the deadline cannot guarantee success.
* Eventual return also holds through timeout if time advances, synchronous
  work yields, and the ready deadline gets service. Permanent disagreement
  defeats success even when callers receive a timeout.
* Refresh success needs a live request, successful fresh fetch, service of
  the merge slot, the cluster worker and the response receiver, terminating
  callbacks and eventual pool initialization. Reconnection and periodic
  partial fetching alone give no bound.

## Replay and coverage

Run in the [pinned environment](README.md) after `check.py` has extracted
the ordinary default-feature scylla dev inventory. Use a clean checkout and
a fresh metadata output directory. The stable integration case uses the
three-node fixture.

```sh
python3 "$ADAPTERS/metadata.py" build/check
cargo +stable test --locked -p scylla --lib -- agreement_tests cluster::metadata:: cluster::state::
cargo +stable test --locked -p scylla --test integration metadata_snapshot
```

`metadata/source.json` binds the revision, compiler fingerprints and
reviewed spans for 57 methods. It records the selected normal MIR paths
through the snapshot load, full and partial builds, publication and
response loop, relocation, peer replacement, keyspace retry, schema
query, host reduction, join, comparison, retry and timeout. It checks
saved poll links and the normal targets of the four fetch outcome arms.
The tracer stops at a suspension, first backedge or return. Rustc may emit
infeasible switch arms, including Some on a literal None. The check records
those paths without inferring their feasibility. Both arms for a changed
prepared statement's metadata must occur in the per-node query trace.
Swapping that error for an ID change fails even at the same path count.
Two failure slots with
the same initial None depend on the reviewed Rust storage identities.

`span_and_edges_only` lists methods whose correspondence relies on review
of the selected source and dependency identities. These include topology
construction, per-keyspace fallback, merging, initial and tablet builds,
event planning, the transient classifier and automatic post-DDL actions.
Their hashes detect changes. They do not prove those bodies correct.
ArcSwap, Drop, collection and iterator semantics, mutex visibility,
Tokio selection and timeouts, the query decoder, correct server identities
and normal execution without panic or exhaustion remain assumptions.

The adapter projects relocation decisions and representative agreement
and timeout cases from the checked branches. Both kernels replay the
universal snapshot, publication, agreement and failure rules and those
cases in `safety/report.json`. The separate `progress/report.json` records
the temporal assumptions and countermodels. Neither report proves whole
Rust refinement or machine code preservation.

`source.json` records the rejected compiler-path mutations independently
of freshness checks. `summary.json` and `negative/` preserve rejected
AnTT traces. The summary also retains reachable starvation cycles from
small finite scenarios with each progress premise removed in turn.
These examples complement the unbounded conditional progress proofs.
The rejected traces include reading a removed owner through a mixed view,
accepting a dissenting vote, ignoring a required host, rolling back to a
delayed result, discarding usable schema, acknowledging before publication
and returning the wrong timeout result. Only a type mismatch in the
changed theorem counts as rejection.
