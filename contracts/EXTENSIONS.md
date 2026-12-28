# Contracts for downstream driver implementations

Set the [verifier environment](README.md#individual-proof-adapters) before running the commands below.

The [consumer](consumer/src/lib.rs) is a standalone crate using only the
public driver API. Its [integration tests](consumer/tests/mappings.rs)
construct real metadata, writers, frame slices and column iterators. This
lets a downstream implementer reproduce the field and policy checks without
a server. The fixture is outside the workspace and adds no driver dependency.

## Provider obligations

Use these as assumptions at each open call. Rust's trait bounds establish
type compatibility. A provider still owes the semantic law for **every**
reachable implementation and substitution. If the target set is unknown,
keep the provider, preconditions, effects and law in the caller's assumptions.
Do not discharge the obligation with a tested example, a default method or
a proof about another target.

The inventory covers public trait declarations in the three driver libraries,
including sealed, hidden and gated ones. The checker enumerates methods and
records declaration hashes. The laws below are the interface expected of
providers. Only the instances identified under Evidence have proof credit.

Unless stated otherwise, callbacks in this model return normally, respect
borrowed lifetimes, avoid blocking and reentry, and change only private
state and designated outputs. Async callbacks may suspend. Their completion,
cancellation safety and resource cleanup are separate premises. Shared
provider state needs synchronization and isolation from unrelated requests.
Hidden reporting methods supply accurate identifiers without changing
decisions or revealing private state.

| Extension | Inputs, law and permitted effects |
|---|---|
| `SerializeValue`, `DeserializeValue`, `Emptiable` | Follow the [CQL cell contract](CQL.md) for the selected tag, nullability, framing, size and canonical observation. Finish one cell on success. Discard a partially written cell on error. Decode only after checking the same metadata. A special empty payload requires an admissible tag and representation distinct from ordinary data. |
| `SerializeRow`, `DeserializeRow` | Honor the supplied bind order and selected result schema. Report emptiness consistently with the active fields. Validate all result columns before decoding. Only consume this row and preserve the first failure. |
| `SerializeRowByName`, `PartialSerializeRowByName`, `SerializeRowInOrder` | Hidden derive helpers. A fresh partial view borrows its own fields. Each matching marker writes one cell and first use changes the visited set. An unused marker leaves the writer untouched. Check missing fields at completion. Ordered traversal consumes the next matching spec exactly once. |
| `BatchValues`, `BatchValuesIterator`, `RawBatchValues`, `RawBatchValuesIterator` | Supply consistent fresh finite traversals in statement order. Each serialize, empty check or skip advances one row. Count the remaining rows exactly. Raw batches need prevalidated encodings. Preserve serialization errors and mutate only the iterator and writer. |
| `SerializableRequest`, `DeserializableRequest` | Select the matching opcode and protocol features. Append the encoded request within the size hint or fail. Decode the corresponding prefix, advancing only the input cursor. The decoder is a low-level test utility. |
| `RetryPolicy`, `RetrySession` | Create independent sessions. Decide using the failed attempt's error, actual consistency and truthful idempotence declaration. Spend finite retry credit, honor permitted consistency changes, surface terminal errors and reset only at the agreed boundary. See [retry accounting](RETRY.md). |
| `SpeculativeExecutionPolicy` | Given the execution context, return a finite extra-attempt limit and representable delay. Only eligible idempotent calls may speculate. Timing and availability remain environmental assumptions. |
| `LoadBalancingPolicy` | Given one routing snapshot, select eligible nodes and valid shards or exhaust a finite plan. Preserve advertised locality and uniqueness if the caller relies on them. Observe attempt outcomes through private metrics. See [placement](PLACEMENT.md). |
| `HostFilter`, `AddressTranslator` | Decide admissibility from the supplied peer. Map a translatable address to an endpoint representing that peer or return an error. Translation can perform declared external lookups. |
| `TimestampGenerator` | Return a representable CQL timestamp in microseconds according to the chosen clock contract. A monotonicity assumption must identify the shared generator instance. Clock reads and synchronized private updates are allowed. |
| `AuthenticatorProvider`, `AuthenticatorSession` | Start independent exchanges for the requested mechanism, preserve optional tokens, process challenges in order and validate success or report failure. Restrict secret-dependent effects to the exchange and declared provider operations. |
| `HistoryListener`, `HostListener` | Use the supplied request, fiber, attempt or host identity. Preserve event associations and retain only owned observations. Listener side effects are limited to declared reporting. Host events are gated by the unstable API. |
| `ReconnectPolicy`, `ReconnectPolicySession` | Gated API. Provide a fresh session per pool, a representable delay, one transition for the fill outcome and reset on success where promised. Keep jitter and history local. |
| `Partitioner`, `PartitionerHasher`, `SessionBuilderKind`, `SessionBuilderKindSupportsKnownNodes`, `SessionBuilderKindSupportsAddressTranslation`, `SessionBuilderKindSupportsTls` | Sealed by the partitioner or builder kind. Downstream types cannot introduce a new kind. Hashers preserve the partitioner's streaming semantics. Builder markers only restrict available operations. |

## Derives and checked instances

All four derives require named fields. Bounds concern each participating
field type, including wrappers over generic parameters. The checker reconciles
the actual attribute parsers and the following inventory.

| Attribute | Meaning |
|---|---|
| `crate` | Choose the driver path used by the generated implementation. |
| `flavor = "match_by_name"` | Default. Resolve active wire names, allowing a different metadata order. |
| `flavor = "enforce_order"` | Match in declaration order, checking names unless explicitly disabled. |
| `skip_name_checks` | Ordered flavor only. Preserve position and type checks. Incompatible with renaming active fields. |
| `rename`, `skip` | Override the wire name or omit a field. Reading a skipped field uses its default. Duplicate active names are invalid. |
| `default_when_null` | Default a null field when reading. Writers accept and ignore this option. |
| `allow_missing` | Value derives only. Omit a field missing from UDT metadata and supply its default on read. With skipped name checks only a suffix may be optional this way. |
| `forbid_excess_udt_fields` | Value derives only. Reject extra schema fields. Otherwise by-name writers fill interior gaps with null and omit a trailing gap. Ordered writers can omit a suffix. |
| `flatten` | Row writer only. Delegate matching to the inner row of the same flavor. Require unambiguous names across participating rows. |

The proof covers these expansions and instantiations.

* `Record<i32>` and `Record<String>` bind `key` as `k`, `other` and nullable
  `details`. The skipped `scratch` flag defaults to false. A nullable column
  is still required. All six schema orders preserve the three normalized
  observations and the next cell. Bind markers may repeat. A second
  matching result column fails before checking its type.
* `Details<T>` uses the same two substitutions. Field `value` maps to
  `v`. An absent `revision` is omitted, an absent or null revision decodes
  to zero, and an unknown field fails. Reordering two present fields
  preserves their individual values. Non-UDT tags and incompatible fields
  fail. An unfinished child can leave a partial write after the successful
  prefix. The enclosing builder's reserve follows [CQL.md](CQL.md).
* `Ordered` requires two named integer columns. A null second column
  defaults to zero. `Position` needs two compatible UDT fields, ignores
  names and permits a suffix. `Empty` binds no values. `Flat` delegates
  nonlocal markers to the integer record and also requires `extra`.
  The runtime tests check the writer against independent bytes so matching
  mistakes in both directions cannot hide a swap.
* `Once` grants a single same-target retry without a consistency override
  only for idempotent requests, then propagates the attempt error. Credit
  is local to each session between resets. A fresh session starts unspent.
  The open `delegated` call is **conditional** on the provider in
  `source.json`. A provider that always retries cannot inherit this proof.

## Evidence and reproduction

In the pinned proof image with a clean driver checkout, the experiment
lockfile and writable build mount, run the following from `/driver`.

```sh
export CPP_CONTRACTS_DRIVER_TARGET_DIR=/driver/build/proof-driver
python3 "$ADAPTERS/extensions.py" build/check/extensions
```

For a normal standalone test outside the image, copy the driver lock into
`contracts/consumer` and run `cargo +stable test --manifest-path contracts/consumer/Cargo.toml`.
Cargo trims the unused workspace dependencies. The proof job additionally
checks the package versions and checksums against the driver lockfile.

The job retains both expanded crates, the source inventory and the
compiler dispatch plan. It compares the named field arms, flags, child
calls, defaults, terminal checks and positional accesses to the declared
layout, and rejects unreviewed changes elsewhere in each expansion.
It checks substitutions and trait origins for 43 methods per profile.
The two-kernel dispatch replay independently proves the Boolean guard
and the nonempty result of each concrete record call from fresh specialized
MIR, then rebuilds the evidence.

`Expanded.antt` combines [the model](Extensions.antt) with selectors from
the checked expansions. The model compares each selector to the independent
declaration and lifts equality to arbitrary metadata sequences. Child
outcomes represent the corresponding codec checks, with a distinct error
or normalized payload. Separate laws check cell recovery, suffix preservation,
permutations, defaults, error precedence, caller decisions and the retry
bound. Each named theorem requires a receipt from both kernels and its own
semantic mutation rejected at that theorem. The job also alters expansion
and compiler records, drops provider assumptions and compiles a private
copy with swapped writer names and a policy violating its credit law.

Source correspondence outside the two scalar obligations is structural.
The model assumes the checked operations implement their specified library
effects and child codecs obey their contracts. General Rust refinement,
other consumers, every attribute combination, diagnostics, panic and
resource exhaustion, execution timing, network progress and database
semantics remain outside these proofs.
