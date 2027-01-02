# Auxiliary workspace targets

[Issue #115](https://github.com/dkropachev/scylla-rust-driver/issues/115)
remains open. The [workspace requirements](workspace-requirements.md)
identify the sources of the expected behavior. This inventory distinguishes
the new source obligations from tests that exercise larger operations.

## Cargo inventory

Copy [baseline.lock](../baseline.lock) to `Cargo.lock` at the workspace root.
Run `cargo metadata --locked --no-deps --format-version 1`. The seven packages
have 40 library, example, benchmark and binary targets. Cargo also reports
one build script and four integration tests, including the three utility
tests added here.

| Package | Kind | Cargo targets |
| --- | --- | --- |
| [scylla-proxy](../../scylla-proxy/Cargo.toml) | lib | `scylla_proxy` |
| scylla-proxy | example | `cmdline`, `identity_proxy`, `identity_shard_aware_proxy`, `response_delayer` |
| scylla-proxy | test | `frame_header` |
| [scylla-ccm-bridge](../../scylla-ccm-bridge/Cargo.toml) | lib | `scylla_ccm_bridge` |
| [benchmarks](../../benchmarks/Cargo.toml) | lib | `benchmarks` |
| benchmarks | bench | `deserialization`, `requests`, `serialization` |
| [examples](../../examples/Cargo.toml) | example | `auth`, `basic`, `batch`, `bound_statement`, `client_routes`, `compare_tokens`, `cql_time_types`, `cqlsh_rs`, `custom_deserialization`, `custom_load_balancing_policy`, `custom_serialization`, `enforce_coordinator`, `execution_profile`, `get_by_name`, `logging_via_log`, `logging_via_tracing`, `metrics`, `parallel`, `query_history`, `schema_agreement`, `select_paging`, `speculative_execution`, `tls_openssl`, `tls_rustls`, `tower`, `tracing`, `user_defined_type` |
| [analyze-errors-size](../../utils/analyze-errors-size/Cargo.toml) | bin, custom-build, test | `analyze-errors-size`, `build-script-build`, `output` |
| [find-stale-test-keyspaces](../../utils/find-stale-test-keyspaces/Cargo.toml) | bin, test | `find-stale-test-keyspaces`, `output` |
| [generate-book-tests](../../utils/generate-book-tests/Cargo.toml) | bin, test | `generate-book-tests`, `check` |

The [configured extraction kinds](../../contracts.toml) omit tests and
build scripts. In particular, proving the size printer still leaves the
generator of its type list to check. No target declares a required
feature. The proxy declares `defaults`. The bridge declares `default`,
`driver` and `unstable-client-routes`. Default builds alone leave feature
interactions open.

## Source obligations

- [FrameParams](../../scylla-proxy/src/frame.rs) clears the direction bit
  for requests and sets it for responses. Both conversions preserve the
  lower seven version bits, flags and signed stream. Compression depends
  exactly on flag bit zero. This applies to every input bit pattern.
- [CCM options](../../scylla-ccm-bridge/src/cli_wrapper/mod.rs) enable both
  waits and disable `--no-wait` in `NodeStartOptions::default`.
  `NodeStopOptions::new` disables both `--no-wait` and `--not-gently`.
- [ScenarioConfig](../../benchmarks/src/lib.rs) defaults to 100 partitions,
  10 rows per partition, 8 statements, a page size of 20 and tablet warmup.
  The request benchmark overrides these defaults for individual scenarios.

## Behavior checks and external effects

| Test | Observation | Remaining premise or obligation |
| --- | --- | --- |
| [Frame I/O](../../scylla-proxy/src/frame.rs) | Forward uncompressed PREPARE and RESULT frames byte for byte. Leave a trailing byte for the next read. | The in-memory streams exercise framing. Network delivery, scheduling and compression need separate checks. |
| [CCM commands](../../scylla-ccm-bridge/src/cli_wrapper/node.rs) | Preserve both Scylla resource limits in order, and pass the config directory and each key-value pair as a single argument. | The tests inspect the builder. Process invocation, CCM interpretation and exit status remain external. |
| [Subnet cleanup](../../scylla-ccm-bridge/src/ip_allocator.rs) | A checked-out nextest subnet stays unavailable until release. Reject a second release and make the same subnet available again. | Cluster teardown must finish before reuse. The test exercises the allocator alone. |
| [Benchmark decoding](../../benchmarks/src/deserialization.rs) | Store exactly four big-endian bytes, decode twice, then reject truncation on the first attempted decode. Zero iterations skip the error. | This covers a CQL integer. Other types, the measured loop and database operations need separate checks. |
| [TLS examples](../../examples/ci/tls_cluster.rs) | On Unix, preserve the path including spaces and reject a non-UTF-8 path before passing it to CCM. | Both examples use this helper. Certificates, TLS negotiation and cluster startup remain external. |
| [Size printer](../../utils/analyze-errors-size/tests/output.rs) | Print all generated entries by descending byte size in declaration order for ties. | The generated list must be complete for the build. |
| [Stale keyspaces](../../utils/find-stale-test-keyspaces/tests/output.rs) | An invalid port or [rejected event registration](session-linkage.md) fails the command before a successful scan. | A successful scan assumes reachable nodes, fresh metadata and successful schema queries. |
| [Book tests](../../utils/generate-book-tests/tests/check.rs) | Generate a chapter include, accept matching content and reject stale output without rewriting it. | Requires an accessible documentation tree. Compiling the resulting doctests is separate. |

At the [original revision](https://github.com/dkropachev/scylla-rust-driver/commit/4f96aa0ee8841f99a3fddd8ce9c1bd69deadf8be),
running `generate-book-tests --chek` on the disposable book exited with
status 0 and replaced the stale file. Only the no-argument invocation
should authorize a write. Invalid input must fail before opening the
book. The first commit preserves this failure for reproduction.
The generator now rejects a misspelled flag, duplicate flag or extra
argument with status 2 and preserves the stale file in each case.

## Reproduction and limits

Use the [pinned verifier](../verifier.rev), image and Rust toolchains from
the [workspace job](../../.github/workflows/contracts.yml). Run the
generic `contracts verify` with `--manifest-path /driver/Cargo.toml`,
`--package <package>`, `--cargo-check`, `--check-error-sources` and
`--profile rust-dev` or `--profile rust-release`. Inspect the full
compiler verdicts and dual-kernel receipts per profile. Package totals
include existing trivial annotations and conditional results.

Run these tests from the workspace root, repeating with `--release`.

```sh
RUSTFLAGS="--cfg scylla_unstable" cargo test --locked \
  -p scylla-proxy -p scylla-ccm-bridge -p benchmarks -p examples \
  -p analyze-errors-size -p find-stale-test-keyspaces -p generate-book-tests \
  --lib --bins --tests --example tls_rustls --example tls_openssl
```

In isolated copies, changing the forwarded stream to little-endian,
dropping the memory argument and discarding the decoder error each
failed its corresponding test. Setting `autobins = false` for the book
generator left no extractable target for its explicit package check in
either profile. A full workspace check must still detect omissions when a
package has other extractable targets.

The pin rejected whole-field comparisons for the frame constructors,
the generic `Rack::new` input and cleanup when replacing the environment
map. These remain open alongside complete effect and failure-path
proofs, feature coverage, progress, executable preservation and
independent review.
