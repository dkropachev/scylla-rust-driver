# Fixed-width integers and byte fields

These candidate requirements for [#108](https://github.com/dkropachev/scylla-rust-driver/issues/108)
follow the CQL v4 [byte order](https://github.com/apache/cassandra/blob/cassandra-4.1.5/doc/native_protocol_v4.spec#L74)
and [field formats](https://github.com/apache/cassandra/blob/cassandra-4.1.5/doc/native_protocol_v4.spec#L198-L217).
The error types, cursor positions and choice of a canonical null header
are driver requirements. Independent review is pending.

## Field inventory

The [frame writers and readers](../../scylla-cql/src/frame/types.rs) use
the following formats. Several readers are
[re-exported from core](../../scylla-cql-core/src/frame/types.rs).

| Field | Writer | Reader | Wire representation |
| --- | --- | --- | --- |
| `[short]` | `write_short` | `read_short` | Two-byte unsigned integer |
| `[int]` | `write_int` | `read_int` | Four bytes, signed two's complement |
| `[long]` | `write_long` | `read_long` | Eight bytes, signed two's complement |
| `[short bytes]` | `write_short_bytes` | `read_short_bytes` | `[short]` length followed by the payload |
| Non-null `[bytes]` | `write_bytes` | `read_bytes` | Nonnegative `[int]` length followed by the payload |
| Nullable `[bytes]` | `write_bytes_opt` | `read_bytes_opt` | `[int]` length or null marker |
| `[value]` | See [value serialization](../../scylla-cql-core/src/serialize/writers.rs) | `read_value` | `[int]` length, null marker or unset marker |

For a width of `w` bytes the byte at position `i` from the start is
`floor(value / 256^(w-1-i)) mod 256`, for `0 <= i < w`. Decode by summing
each byte times its corresponding power of 256. For signed fields with
the top bit set, subtract `256^w`. Use mathematical integers in these rules.

A writer appends exactly one field to the existing buffer. This assumes
a conforming `BufMut` with enough capacity and successful writes. The
length writers must reject a byte count above 65,535 for a short or
2,147,483,647 for an int before appending anything. The byte count and
payload must come from the same borrowed slice.

| Signed length | `read_bytes` | `read_bytes_opt` | `read_value` |
| --- | --- | --- | --- |
| `n >= 0` | Borrow `n` bytes | `Some` of those bytes | `Value` of those bytes |
| `-1` | `TryFromIntError` | `None` | `Null` |
| `-2` | `TryFromIntError` | `None` | `Unset` |
| `n < -2` | `TryFromIntError` | `None` | `InvalidValueLength(n)` |

The canonical optional null is `ff ff ff ff`. An empty payload has a zero
length. A negative length consumes only the header.

The original `write_bytes_opt` borrowed an `AsRef<[u8]>` twice. When the
first view was `01` and the second was `01 02`, it wrote `00 00 00 01 01 02`.
The extra byte became part of the next field. The regression
`optional_bytes_use_one_view_for_the_length_and_payload` fails on that
implementation. Passing a single view to `write_bytes` restores the expected
`00 00 00 01 01` without changing the API.

## Exit conditions

- A complete integer consumes exactly its width. A truncated integer
  returns `UnexpectedEof` and consumes nothing. Byte-field readers wrap
  this error in `IoError` for a truncated header.
- After a complete length, a short payload returns
  `TooFewBytesReceived { expected: n, received: remaining }`. The reader
  leaves the entire payload unread.
- A complete payload borrows the next `n` bytes from the input, leaving
  the exact suffix in place. This also applies when `n` is zero.

## Checks and remaining obligations

Run the [wire tests](../../scylla-cql/src/frame/wire_tests.rs) with
`cargo test -p scylla-cql --lib frame::types::wire_tests`. The tests compare
each direction directly with protocol bytes. They also exercise the
`AuthResponse` caller with a null, empty and nonempty response.

The inline contract on `scylla_cql::frame::types::read_raw_bytes` requires
success exactly when `count` fits. It checks the remaining length on
both exits. The pinned compiler adapter follows the prefix and suffix
from the actual slice split. To replay inside the [proof environment](../README.md),
run this command for both `rust-dev` and `rust-release`. Compare each full
JSON report with a second run using the same cache.

```sh
contracts --container never --root /driver verify --manifest-path /driver/Cargo.toml \
  --package scylla-cql --cargo-check --check-error-sources --profile "$profile" \
  --cache-dir "/driver/build/cache/$profile" --target-dir /driver/build/cargo-target \
  --driver-bin "$CPP_CONTRACTS_DRIVER_BIN" --json
```

Recheck each mutation separately. Replacing `<` by `<=` in the split guard
rejects an exact fit. Omitting the cursor assignment leaves the whole
input unread after success. The wire tests also detect little-endian
`write_int`, encoding null as zero length, and returning zero for a short
`read_long`. The split proof does not establish these other operations,
the error payload, termination or executable preservation. Complete
proofs of the fixed arrays, length conversions, delegated reads, caller
buffers and all feature configurations remain open.
