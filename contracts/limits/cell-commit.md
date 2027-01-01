# Committing CQL cells

These candidate requirements for [#109](https://github.com/dkropachev/scylla-rust-driver/issues/109)
distinguish a complete cell that the requested Rust type cannot decode from
a cell whose next boundary is unknown. The count of remaining logical items
and the position in the byte slice are separate observations.

## Reads

| Operation | When bytes advance | What a caller sees after an error |
| --- | --- | --- |
| [FrameSlice](../../scylla-cql-core/src/deserialize/frame_slice.rs) fixed-size or CQL bytes | A full header, if applicable, and the whole payload are available. A null uses only its header. | Keep the original subslice. Retrying the same read fails again. |
| [List or set](../../scylla-cql-core/src/deserialize/value.rs) | Read one complete cell before calling its typed decoder. | Each attempt uses one declared item. A raw failure leaves the same bytes for the next attempt. A typed failure leaves the following cell. |
| Map | Attempt two raw cells per pair before decoding either. | A valid key stays consumed if the value is truncated. A raw error takes priority over a key type error. One fewer pair remains. |
| Variable-width vector | Consume the unsigned VInt length and complete payload together before typed decoding. | One fewer item remains. Keep the original slice for incomplete lengths, size conversion errors or short payloads. A typed error still consumes the complete element. |
| UDT | Read one CQL cell for each available field in schema order. | An empty remainder omits the field. A null header explicitly supplies null. A malformed cell reports one error and ends the raw sequence. Later fields are absent. |

The vector rule is stronger than the standalone [VInt decoder](vint.md)
rule. A truncated VInt may consume its first byte locally. The caller
must keep the entire incomplete element out of the committed prefix.
For a two-element text vector, `03 01 78` has no complete first element.
The suffix `01 78` cannot become a second element containing `x`.

## Writes

[SerializedValues::add_value](../../scylla-cql-core/src/serialize/row.rs)
commits one validated cell and increments the count once. On a returned
error the original count and serialized bytes must remain intact, including
when a nested serializer has already emitted several fields. The next
append starts at the original end. A [low-level cell builder](../../scylla-cql-core/src/serialize/writers.rs)
can leave a partial cell in its caller's buffer. The enclosing row guard
provides the rollback boundary.

## Validation and limits

The initial contract on `FrameSlice::read_unsigned_vint` requires the
subslice to stay unchanged on error. The pinned verifier rejects this
contract in both profiles on the original implementation. The decoder
receives a mutable reference to the live cursor and consumes a header
before it discovers a truncated suffix. The correction replaces this
private length reader with `FrameSlice::read_vint_bytes`. The length
and payload are read through a local copy. Only a complete read commits
the new cursor. The rollback contract stays on that operation.

With the original reader, `nth(1)` on `03 01 78` returned `Ok("x")`.
The regression tests compare `nth` and successive `next` calls on
truncated headers and every incomplete prefix of a 128-byte text
element. They check the remaining count and slice after errors. A
separate complete element with invalid UTF-8 leaves its neighbor
readable.

The contract on `SerializedValues::add_value` requires an unchanged count
on error. The compiler checks paths that can write that field. Callees
remain conditional. A separate byte test checks a failed list inside a
tuple, then compares the whole request after a successful retry with
independent protocol bytes. The list reader test cuts the payload at
every byte and checks the exact remaining slice after each attempt.

Use the [pinned proof environment](../README.md). Run the following with
each of `rust-dev` and `rust-release`, starting with an empty cache and
then repeating with the same cache.

```sh
contracts --container never --root /driver verify --manifest-path /driver/Cargo.toml \
  --package scylla-cql-core --cargo-check --check-error-sources --profile "$profile" \
  --cache-dir "/driver/build/cache/$profile" --target-dir /driver/build/cargo-target \
  --driver-bin "$CPP_CONTRACTS_DRIVER_BIN" --json
cargo test --locked -p scylla-cql-core --lib
```

To check each obligation, repeat the tests and verification with one
change at a time. Restore the original implementation between changes.
All four changes fail the byte or cursor tests. The two error-path
contracts detect the changes that violate their respective field rules.

| Change | Observable failure | Source check |
| --- | --- | --- |
| Store `rest` in `self.frame_subslice` immediately after reading the VInt | A short payload loses its header | Cursor preservation violated |
| Remove the final cursor update | A complete element is read again | Conditional |
| Increment `element_count` before calling the serializer | The failed tuple counts as another cell | Count preservation violated |
| Keep one extra byte when `PendingCell` truncates a failed append | The next cell starts at the wrong offset | Conditional |

The field checks do not establish exact payload bytes, arbitrary
serializer behavior, cleanup on unwind, feature equivalence, progress
or executable preservation. Independent review is pending. Repeated
raw-row failures, fixed-width vector skips and tuple exhaustion remain
separate work in [#105](https://github.com/dkropachev/scylla-rust-driver/pull/105).
