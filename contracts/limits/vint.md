# CQL variable-length integers

These candidate requirements cover the four production functions in
[`frame::types`](../../scylla-cql-core/src/frame/types.rs). Independent
review and a full proof are pending under [#125](https://github.com/dkropachev/scylla-rust-driver/issues/125).

[Apache Cassandra native protocol v5, section 3](https://github.com/apache/cassandra/blob/cassandra-5.0.5/doc/native_protocol_v5.spec#L357-L372)
defines the unsigned header, byte order and signed zig-zag mapping.
[ScyllaDB's VInt format](https://github.com/scylladb/scylladb/blob/master/vint-serialization.hh)
uses the same definitions. The driver requirements below also specify
shortest output, acceptance of longer inputs and Rust cursor and error
behavior. All arithmetic here uses mathematical integers, including at
the limits of the machine types.

## Encoding

For `unsigned_vint_encode`, let `u` be the input in `0..=2^64-1`.
For `vint_encode`, map any signed 64-bit input `s` to `u = 2s` when
`s >= 0`, and to `u = -2s - 1` otherwise. Thus `i64::MIN` maps to
`2^64-1` and `i64::MAX` maps to `2^64-2`.

Choose the first row that fits `u`. The first byte starts at the hex
value `H` and can carry the high bits of `u`. The exact output is the
big-endian representation of `H * 256^(w-1) + u` in exactly `w` bytes.

| Width `w` | Upper bound on `u` (exclusive) | `H` | First byte range |
| --- | --- | --- | --- |
| 1 | 2^7  | 00 | 00–7f |
| 2 | 2^14 | 80 | 80–bf |
| 3 | 2^21 | c0 | c0–df |
| 4 | 2^28 | e0 | e0–ef |
| 5 | 2^35 | f0 | f0–f7 |
| 6 | 2^42 | f8 | f8–fb |
| 7 | 2^49 | fc | fc–fd |
| 8 | 2^56 | fe | fe |
| 9 | 2^64 | ff | ff |

For each transition after width `w` from 1 through 8, the widest signed
interval that still fits is `[-2^(7w-1), 2^(7w-1)-1]`. For example, `-64`
uses `7f`, `-65` uses `80 81`, `63` uses `7e` and `64` uses `80 80`.
The protocol's unsigned example `256000` uses `c3 e8 00`. Signed `128000`
has those same bytes.

Both encoders must terminate without panicking, append only these bytes
and advance the output cursor by exactly `w`. Preserve the earlier bytes
and any trailing storage outside the write. This requires a conforming
[`BufMut`](https://docs.rs/bytes/1.12.2/bytes/buf/trait.BufMut.html)
with capacity for `w` bytes and terminating, successful writes. A caller
must establish these conditions. An undersized slice can panic, including
after writing the `ff` header, and has no rollback guarantee.

The [duration serializer](../../scylla-cql-core/src/serialize/value.rs)
reserves 27 bytes for three signed values. The [cell writers](../../scylla-cql-core/src/serialize/writers.rs)
use nine bytes for a deferred unsigned size prefix or append directly to
a vector. Successful vector growth is a separate premise.

## Decoding

Both decoders must terminate without panicking for every byte slice.
The first byte selects a row by range, even for a value that would fit
in fewer bytes. For a complete input let `B` be the big-endian integer in
the first `w` bytes and `u = B - H * 256^(w-1)`. Thus `ff` contributes
no payload, and `80 00` and `00` both represent zero.

| Initial slice `b` | `unsigned_vint_decode` | `vint_decode` | Exact remaining slice |
| --- | --- | --- | --- |
| Empty | `UnexpectedEof` | `UnexpectedEof` | `b` |
| `0 < len(b) < w` | `UnexpectedEof` | `UnexpectedEof` | `b[1..]` |
| `len(b) >= w` | `Ok(u)` | `Ok(u/2)` for even `u`, `Ok(-(u+1)/2)` for odd `u` | `b[w..]` |

Both errors are `std::io::ErrorKind::UnexpectedEof`. The remaining slice
must retain the original storage and contents. A partial suffix stays
entirely unread. For instance, `c3 e8` leaves `e8`, while `c3 e8 00 01`
leaves `01` for the next read.

## What is checked

The [wire tests](../../scylla-cql-core/src/frame/vint_tests.rs) compare
each encoder and decoder separately against explicit bytes. Run them with
`cargo test -p scylla-cql-core --lib frame::types::vint_tests`.

At [verifier revision 5d33ddc0](https://github.com/dkropachev/cpp-contracts/commit/5d33ddc02520c6da2dd820b7547851ea7cbb9896),
both profiles with default and all features reported the six scalar VInt
helpers, `read_raw_bytes` and the unsigned decoder's loop rank as proved.
The four codec entry points still have `ensures(true)`. Their results are
conditional on other calls, and the checks do not establish the byte or
cursor requirements above.

To reproduce the controls, start with the original codec, make one change
per row and run the wire tests. In the [offline proof environment](../README.md),
check the default features in `rust-dev` and repeat with `rust-release`.
Restore the original source between rows.

```sh
contracts --root /driver --container never verify \
  --package scylla-cql-core --manifest-path /driver/Cargo.toml \
  --cargo-check --check-error-sources --target scylla_cql_core::frame::types:: \
  --profile rust-dev --driver-bin "$CPP_CONTRACTS_DRIVER_BIN" --json
```

| Independent change | Example caught by the wire tests | Source verifier |
| --- | --- | --- |
| Shift the sign by 62 bits instead of 63 | `i64::MAX` ends in `ff` instead of `fe` | Counterexample at `i64::MAX` |
| Include 128 in the one-byte branch | `80` instead of `80 80` | Conditional |
| Flip bit 8 of the nine-byte payload | `2^56` ends in `01 00` instead of `00 00` | Conditional |
| Limit the requested suffix length to the available bytes | `80` succeeds as signed 64 | Conditional |
| Discard the partial suffix on a short `read_raw_bytes` | `c0 40` loses `40` | Unsupported MIR projection |
| Flip bit 0 after the zig-zag map and before its inverse | Zero encodes as `01` and `00` reads as −1 | Conditional |

The last change still passes the original round-trip tests. A conditional
result leaves the error undetected. An unsupported result stops the check
without identifying a behavioral counterexample.

The generic verifier still needs to connect the buffer writes, fallible
reads and suffix loop to these requirements, including safety and
termination. Both kernels must check the result without axioms or holes
across profiles and feature configurations. Preservation through optimized
MIR, LLVM, machine code and the linked artifact, along with rejection of
faulty implementations and substituted binaries, remains open.
