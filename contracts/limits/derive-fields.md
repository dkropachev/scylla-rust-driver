# Derived field selection

These candidate requirements for [#110](https://github.com/dkropachev/scylla-rust-driver/issues/110)
follow the [public derive attributes](../../scylla-macros/src/lib.rs).
Independent review is pending.

## Fields and bounds

A skipped field reserves no CQL name, consumes no column and emits no
bytes. The deserializer initializes it with `Default`. A live field may
use the skipped field's Rust name as its CQL name. Two live fields may
never claim the same CQL name.

For an active field, `rename` replaces the Rust name. With name checks
enabled, `enforce_order` compares the active fields in declaration order.
With `skip_name_checks`, active fields must omit `rename` and optional UDT
fields must form a suffix of the active fields. Skipped fields do not
participate in either check.

| Field | Needs a deserializer | Needs a default | Must exist in metadata |
| --- | --- | --- | --- |
| Skipped | No | Yes | No |
| Ordinary | Yes | No | Yes |
| `default_when_null` | Yes | Yes | Yes |
| `allow_missing` (UDT only) | Yes | Yes | No |

An optional UDT field can also specify `default_when_null`. Absence from
metadata and an encoded null then both select the default. Only the latter
consumes a field.

## Checks and limits

The [row](../../scylla-macros/src/deserialize/row.rs) and
[UDT](../../scylla-macros/src/deserialize/value.rs) predicates specify
which fields require a deserializer, a default or a metadata entry.
The [UDT serializer](../../scylla-macros/src/serialize/value.rs) also
specifies which fields must be present. Run the following commands in
the [pinned proof environment](../README.md). Repeat the source check
with `rust-release` and with each profile's existing cache.

```sh
contracts --container never --root /driver verify \
  --manifest-path /driver/Cargo.toml --package scylla-macros \
  --cargo-check --check-error-sources --profile rust-dev \
  --target-dir /driver/build/cargo-target --cache-dir /driver/build/cache/rust-dev \
  --driver-bin "$CPP_CONTRACTS_DRIVER_BIN" --json
RUSTUP_TOOLCHAIN=stable contracts --container never --root /driver verify-macros \
  --target-dir /driver/build/probe-target --verify-expanded-mir \
  --driver-bin "$CPP_CONTRACTS_DRIVER_BIN" --out /driver/build/verify/macros.json
```

The [attribute matrix](../../contracts.toml) tests four row and five UDT
field configurations under each ordering policy for both directions.
The collision case renames the skipped first field to `b`, the second
field's name. On the original implementation 22 of 24 groups passed.
Both deserializers rejected the struct in `attr_combinations` for each
ordering policy because the skipped field reserved `b`. Both serializers
accepted it.

The seven predicates remain conditional on the
[macro expansion boundary](../boundaries.toml). Inverting the skip test
or removing the skip case from the default rule must produce a concrete
counterexample. Proving those predicates and checking the 24 probe
groups leaves open the mapping from every downstream invocation to its
expanded methods, exact byte semantics, and the completeness of generated
diagnostics. Counts alone cannot establish those properties.
