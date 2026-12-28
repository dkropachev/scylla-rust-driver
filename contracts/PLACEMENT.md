# Partition placement and the default plan

A target is a host and a shard hint. The guarantee concerns the supplied
`ClusterState` and routing inputs. A stale snapshot may disagree with the
server about schemas, partitioners, ownership, leaders or shard counts.
Connectivity and latency are sampled from live state. Comparing the whole
plan to a single set of labels assumes those observations are stable.
Connection selection can use a different shard when a hint is invalid or
that shard has no connection.

## From bind order to a token

Use valid prepared metadata with distinct ascending bind indices and
sequence numbers forming a permutation of the key positions. The driver
advances the serialized value iterator by the index minus the consumed
count and scatters the result into its sequence slot. `recover` proves
that writes to other slots preserve the value there. `framing` proves
that visiting the slots in order gives the concatenation of the framed
components for arbitrary composite keys. Each component contributes its
unsigned two-byte big-endian length, bytes and a zero terminator.
Lengths above 65535 fail. A single present component uses its bytes
directly. The explicit `ClusterState` API expects key order already.

These claims require successful serialization and present, non-null key
values. A missing indexed value reports an extraction error. Null or unset
values are skipped. The prepared path counts the surviving components
when choosing framing, whereas the explicit-key path uses the input
arity. No server placement claim applies to incomplete keys. Without
partition-key indices, prepared token calculation returns `Ok(None)`
after successful serialization.

[Placement.antt](Placement.antt) computes Murmur3 over little-endian
blocks with wrapping 64-bit operations and signed extension of individual
tail bytes. The `Feed` relation admits fragmented input, consumption of
exactly 16 prefix bytes per full block and finalization on 0 through 15
remaining bytes. `streaming` proves that any such completed trace has
the same word as one whole-input computation. `key_token` composes this
with ordered framing for any composite arity. The total length must fit
`usize`. The argument assumes a completed trace of these operations.
Rust's buffer and slice implementation and equivalence to the server's
hash implementation remain trusted. CDC uses the first eight bytes as a
big-endian signed token. Appending a suffix preserves it. Both partitioners
normalize a complete minimum word to the signed maximum. A short CDC
input returns the minimum sentinel directly.

## Replicas and fallback order

* Stable sort and a strict less-than partition point start the lap at
  the first equal or greater endpoint. Equal endpoints keep snapshot
  order. A search past the last endpoint wraps. `rotation` and `inverse`
  bound the two pieces of the lap and cover every original index.
* SimpleStrategy takes the first distinct hosts up to RF in the global
  lap, then applies any DC restriction. LocalStrategy and unknown
  strategies use simple RF one. NTS considers each DC's distinct hosts,
  caps its count by the available hosts and permits at most
  `max(RF - rack_count, 0)` rack repeats. The absent rack counts as one
  rack. `selection` and `capacity` prove eligibility, uniqueness and
  the budgets for each scan. A zero or missing factor supplies no primary.
  Ordered NTS merges selected hosts in global ring order. Precomputation
  uses simple prefixes and NTS prefixes up to the rack count, then
  separate lists for larger factors.
* Ring owners use the [sharder contracts](README.md#routing-arithmetic) or shard
  zero if no sharder is known. Tablet tables use their cached host/shard
  pairs and DC masks. An unknown tablet yields an empty replica set.
  The proof assumes coherent, correctly indexed caches and valid tablet
  metadata. Construction and freshness of tablet masks remain open.
* The policy inherits session locality unless it has its own preference.
  Missing token, table or keyspace, or disabled token awareness, skips
  replica selection. Missing preferred DC yields no local nodes.
  With a DC preference, only configured failover permits remote targets.
  With no preference all nodes are local.
* A known, eligible tablet leader goes first in a globally consistent
  keyspace except at ONE and LOCAL_ONE. Connected replicas follow in
  preferred rack, preferred DC and allowed global order. Next come
  connected nodes in those groups, then enabled local and allowed global
  nodes, even if down. Connected implies enabled. A disabled node never
  qualifies. Without eligible nodes the plan returns `None`.
* A confirmed LWT or SERIAL / LOCAL_SERIAL request uses deterministic
  replica order. If the global primary fails the pick predicate the
  expensive search can defer to fallback. Other requests can sample
  replicas and shuffle the replica groups. Node groups rotate before
  filtering. Latency awareness also filters the early pick and stably
  moves penalized fallback entries behind others. This can supersede
  ordinary locality or LWT ordering. No uniform host distribution,
  independence across requests or fairness claim follows. A fixed seed
  can repeat choices and a filtered rotation can favor some survivors.

Fallback keeps a set of exact host/shard pairs. Explicit replicas precede
unknown-shard nodes. Each explicit pair reserves its host against those
later nodes. `reserved` and `distinct_hint` show that a recorded pair
and host stay blocked while other explicit shards remain available.
`Plan` resolves and remembers the first actual hint, including a random
one. For this same host it skips an unknown shard or that exact shard.
`suppress` covers both cases, including a first target taken from fallback.
This can skip a random retry on the same host. Arbitrary custom policies
can still duplicate later entries or supply an infinite iterator.

## Evidence and limits

The [exhaustion model](PlanProgress.antt) gives a conservative bound of
**2 + 3R + 5N** advances. R bounds candidates per replica group and N
bounds nodes per node group. Include pick and a possible leader. Filtering
and deduplication may reduce the result. This supplies P in the
[retry bound](RETRY.md). Exhaustion needs continued demand and normal
completion of iterator operations, allocations, locks, callbacks and RNG
calls. There is no elapsed-time bound.

The contracts job writes three independent results under `placement/`.

* `safety/report.json` and `progress/report.json` contain named theorems
  and countermodels replayed through both AnTT kernels without axioms.
  These are conditional models. The complete numerical example uses
  `(-17_i32, [129_u8; 8])` on a seven-host, two-DC snapshot. The token
  is -4364077770776998647, the seven-shard hint with one ignored bit is
  3, and RF two per DC gives A, E, F, G. All four rotations keep A then G
  first for the local LWT. Reversing the key selects B first. A separate
  nine-component vector checks every tail length after five or six full
  blocks. These concrete results supplement the general invariants.
* `binding.json` records the [rust-dev adapter](https://github.com/dkropachev/cpp-contracts/blob/41ef4f5d83b1a04c7452207bf217bd48d70bc2f4/cpp_contracts/scylla/placement_evidence.py),
  [reviewed definition fingerprints](placement_sources.tsv), dependency
  identities and [mutation controls](https://github.com/dkropachev/cpp-contracts/blob/41ef4f5d83b1a04c7452207bf217bd48d70bc2f4/cpp_contracts/scylla/test_placement.py). It checks normal
  MIR paths for key framing, CDC completion, lower-bound search, shard
  inputs, NTS rack accounting, ordered primary selection and the returned
  fallback iterator tree. The final write of each composite component uses
  the encoder's promoted constant. The checker matches its owner and index
  in MIR and its literal zero byte at the Rust call site.
  Correlating immutable reads and pure failover
  checks leaves 60 configurations including absent routing inputs.
  Unsupported effects, including the full Murmur3 body, early pick and
  `Plan::next`, rely on reviewed source and selected syntax checks.
  Compilation, library semantics, dynamic dispatch and the mapping of
  those bodies into the models remain trusted. Full Rust refinement,
  optimized code and arbitrary user policies are unproved.

Run `cargo +stable test --locked -p scylla --lib` for the synthetic ring,
tablet gaps, mixed shards and framing cases. The integration test
`composite_token_and_shard_match_partitioning_vector` works offline.
`reordered_composite_key_routes_to_the_server_token` additionally checks
the prepared bytes and both public token paths against a live server.
