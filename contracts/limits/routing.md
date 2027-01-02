# Routing against one metadata snapshot

These candidate requirements for [#111](https://github.com/dkropachev/scylla-rust-driver/issues/111)
describe the mapping a caller can derive from a `ClusterState`. A driver
snapshot can lag the server. Each lookup uses that snapshot's schema,
partitioner, host IDs, racks, shard counts and tablet feedback. The caller
must supply a complete non-null key in schema order. Independently reviewing
these requirements and proving the full mapping remain open.

## From key to vnode replicas

- Feed a single component's bytes directly to the partitioner. For a
  composite key, prefix each component with its unsigned 16-bit big-endian
  byte length and append a zero byte. Reject oversized components.
  [Murmur3](../../scylla/src/routing/partitioner.rs) uses the low signed
  64-bit word. CDC uses the first eight bytes as a signed big-endian word
  and returns the invalid minimum sentinel for a shorter input.
  `Token::new` maps the minimum signed word to the maximum.
- Start at the first endpoint greater than or equal to the token. Walk
  in ascending order, preserving ties, wrapping once and stopping after
  one ring. SimpleStrategy takes distinct hosts up to the replication
  factor. NetworkTopologyStrategy applies each datacenter's factor to
  distinct hosts there. Repeated racks consume the excess of the factor
  over the rack count, if positive.
- For a node with `n > 0` shards and `0 <= k < 64` ignored high bits,
  let `b = ((token + 2^63) * 2^k) mod 2^64`. The vnode shard is
  `floor(b * n / 2^64)`. A shard-aware connection's source port selects
  `port mod n`. Tablet feedback supplies shard IDs directly.

The [placement tests](../../scylla/src/routing/locator/test/placement.rs)
use the [two-datacenter ring](../../scylla/src/routing/locator/test.rs).
For two replicas per datacenter, 900 starts at B and yields B,E,F,G.
901 wraps to A and yields A,E,F,G. At 650, SimpleStrategy with factor
two skips C's second vnode at 700 to yield C,E. The separate composite
key test places A at the exact token of `(-17i32, [0x81; 8])`,
`-4364077770776998647`. Reversing the components gives
`8115108661632856378` and B as the first owner on that ring.

## Tablet feedback and freshness

A [wire range](../../scylla/src/routing/locator/tablets.rs) `(lo, hi]`
requires `lo < hi` and becomes the inclusive interval `[lo+1, hi]`.
Apply feedback in arrival order within the batch. Each update removes
every intersecting interval in full, keeps disjoint intervals and
publishes a new snapshot if anything changed. Existing readers retain
their old mapping. A tablet version is opaque and carries no ordering
guarantee. Its sampled block has an index in the high nibble and the
corresponding version digit, counted from the least significant end,
in the low nibble. A matching sample cannot establish freshness.

The placement test replaces two adjacent mappings with the single
interval `[199,200]`. Each entry below gives host and shard.

| Token | Before | After |
| --- | --- | --- |
| 198 | A, 1 | unknown |
| 199 | A, 1 | G, 4 |
| 200 | E, 2 | G, 4 |
| 201 | E, 2 | unknown |
| 300 | B, 3 | B, 3 |

For a known tablet table a gap yields no replicas or version. The local
policy in this test falls back to A, B, C and G with shard zero because
the nodes report no shard counts. Datacenter masks preserve every selected
replica's position and shard. Each mask has at least one 64-bit word.
For a nonempty list, the last replica must fit in the final word.

[Metadata refresh](../../scylla/src/cluster/state.rs) may reuse a
keyspace's previous schema on a fetch error. Without either schema,
`try_get_token_endpoints` reports `UnknownTable`. A tablet omits unresolved
replicas until refresh, which retries resolution, drops mappings still
missing a replica or referring to a removed host and updates recreated
nodes. A missing leader must never promote a follower.

Only [V2 feedback](../../docs/source/load-balancing/tablets.md) identifies
a leader. On the original code, a V1 update with identical replicas
F (US, shard 3) and A (EU, shard 2) keeps F preferred for a global
keyspace's QUORUM request, even with EU preferred. The follow-up fix
requires a versioned mapping before promoting F. Version zero qualifies.
Without a version the query must prefer A when both are available.

## Checks and limits

Use the [pinned environment](../README.md) and repeat the source check
with `rust-release`. Start with an empty proof cache and repeat with
the same cache. Run the tests under both Cargo profiles.

```sh
contracts --root /driver --container never verify \
  --package scylla --manifest-path /driver/Cargo.toml \
  --cargo-check --check-error-sources --profile rust-dev \
  --driver-bin "$CPP_CONTRACTS_DRIVER_BIN" --json
RUSTFLAGS='--cfg scylla_unstable' cargo test --locked --lib -p scylla \
  --all-features -- routing:: v1_feedback_clears
```

Make each change separately, restoring the source after each check.

| Change | Expected test failure |
| --- | --- |
| Exclude the last tablet token | 199 loses A in the original snapshot |
| Remove SimpleStrategy host deduplication | 650 yields C,C |
| Reverse the composite-key iterator | The first token changes to the reversed vector |
| Skip replacement of the first overlapping tablet | 199 keeps A in the new snapshot |
| Shift an odd-index version byte by three | Block 1 of byte 8 has the wrong low digit |
| Divide the full length before adding one mask word | 64 replicas require two words |

Only the scalar postconditions on `pack_tablet_version_block` and
`TabletReplicas::mask_words` are strengthened here. The tests exercise
other production paths without establishing their functional correctness.
Generic ring iterators, record projections, collections, updates, policy
decisions and progress still need source proofs. The feature inventory,
compiled artifact preservation and independent approval remain open.
