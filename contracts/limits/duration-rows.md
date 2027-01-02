# Nullable durations in a compiled row consumer

These candidate requirements for [#120](https://github.com/dkropachev/scylla-rust-driver/issues/120)
combine the [field rules](derive-fields.md), [cell framing](primitive-frames.md)
and [signed VInts](vint.md). Independent review is pending.

## Observable behavior

The [integration test](../../scylla-cql/tests/duration_rows.rs) consumes a
`RESULT` body with two rows and no cached metadata. The columns are
`delta`, `drift` and `id`, in that order. The Rust struct declares the two
nullable durations in reverse order. The generated methods must match
the names even though the two fields have the same type.

| Row | `delta` in months, days, ns | `drift` in months, days, ns | `id` |
| --- | --- | --- | --- |
| 1 | Null | `(63, 64, 128_000)` | `0x0102_0304` |
| 2 | `(-64, -65, i64::MIN)` | Null | −2 |

The [response parser](../../scylla-cql/src/frame/response/result.rs) must
expose the original row bytes. The [typed iterator](../../scylla-cql-core/src/deserialize/result.rs)
must yield the two values above and then stop. Serializing them with the
same metadata must reproduce all six cells byte for byte, including their
four-byte lengths and null markers. Checking both the values and the bytes
catches a pair of inverse mistakes that a round trip alone could miss.

The following changes to the input are independent. Indices start at zero.

| Change | Required error | Remaining iteration |
| --- | --- | --- |
| End the first `drift` after five payload bytes | Column 1, `drift`, unexpected EOF in nanoseconds | Row 2, then end |
| Append a seventh byte to the first `drift` | Column 1, `drift`, expected six bytes, got seven | Row 2, then end |
| Drop the last byte of the response | Raw column 2, `id`, expected four bytes, got three | End after the error on row 2 |

## Replay and limits

With the [workspace lockfile](../README.md) in place, run both profiles.
Repeat with `--all-features`.

```sh
export RUSTFLAGS='--cfg scylla_unstable'
cargo test --locked --target x86_64-unknown-linux-gnu --profile dev \
  -p scylla-cql --test duration_rows
cargo test --locked --target x86_64-unknown-linux-gnu --profile release \
  -p scylla-cql --test duration_rows
```

For a local replay on glibc, set `CARGO_INCREMENTAL=1`, start with an
empty target directory and add `--no-run --message-format=json -v`.
Set `LD_DEBUG=files` for the build and give `LD_DEBUG_OUTPUT` an absolute
file prefix. Compare the host `scylla-macros` proc-macro artifact path from
Cargo with the path rustc loaded. Run the exact `executable` Cargo reported
for the target test. Record SHA-256 digests of both files. Touch the test
source and repeat in the same directory to force a consumer rebuild.

These observations give no preservation credit. The verifier still needs
to connect the loaded macro to the expansion and each emitted method to
the linked image across the full feature matrix. It must reject substitution
of the host artifact, a changed field offset in lowered code and an omitted
inlined decoder. Each requires its own correspondence check. The malformed
input tests exercise only the consumer's error handling.
