# Cargo feature coverage

The [feature boundary](../boundaries.toml) leaves unexamined requests
unproved. [Issue #339](https://github.com/dkropachev/cpp-contracts/issues/339)
counted 31 stable features across four packages. At
[driver 4f9e5918](https://github.com/dkropachev/scylla-rust-driver/commit/4f9e59184cde427bcf0651e2fa9dbb67e633220d)
the [configuration](../../contracts.toml) includes all eleven packages
and excludes no features. These measurements use
[verifier 5d33ddc0](https://github.com/dkropachev/cpp-contracts/commit/5d33ddc02520c6da2dd820b7547851ea7cbb9896)
on `x86_64-unknown-linux-gnu` with `--cfg scylla_unstable`.

## Count requests before planning

| Package | Declared features | Of which unstable | Configured Cargo targets |
| --- | ---: | ---: | --- |
| scylla | 22 | 9 | 1 library, 1 benchmark |
| scylla-cql | 10 | 1 | 1 library, 1 benchmark |
| scylla-cql-core | 10 | 1 | 1 library |
| scylla-macros | 0 | 0 | 1 proc macro |
| scylla-ccm-bridge | 3 | 1 | 1 library |
| scylla-proxy | 1 | 0 | 1 library, 4 examples |
| benchmarks | 0 | 0 | 1 library, 3 benchmarks |
| examples | 0 | 0 | 27 examples |
| analyze-errors-size | 0 | 0 | 1 binary |
| find-stale-test-keyspaces | 0 | 0 | 1 binary |
| generate-book-tests | 0 | 0 | 1 binary |

The 46 targets exclude integration tests and build scripts. Count each
package's feature names separately, including `default` and the proxy's
`defaults`. The 46 feature switches plus the separate choice to disable
defaults give 2^47 raw requests per profile and 2^48 across both profiles.
Cargo can enable features transitively, so counting requests alone cannot
establish the number of distinct valid builds.

## Compare the schedules

To reproduce the table, use the [workflow at 4f9e5918](https://github.com/dkropachev/scylla-rust-driver/blob/4f9e59184cde427bcf0651e2fa9dbb67e633220d/.github/workflows/contracts.yml)
and run from the root of a clean checkout of that revision. Only that
historical procedure needs the lockfile patch. On a current checkout
use the [generic verification instructions](../README.md#running-generic-source-linked-verification).
Repeat the three planner commands with `--profile release`.

```sh
cp contracts/baseline.lock Cargo.lock
git apply contracts/experiment.patch
cargo metadata --locked --no-deps --format-version 1
contracts features analyze --profile dev --format json
contracts features plan --profile dev --format json
contracts features plan --profile dev --no-cargo-probe --format json
```

Both profiles produced the same counts. Each row covers one profile.

| Planner at 5d33ddc0 | Components | States planned | Requests planned | Raw requests omitted |
| --- | ---: | ---: | ---: | ---: |
| With Cargo probes | 14 | 56/56 | 45 | 140,737,488,355,283 |
| Without probes | 17 | 46/46 | 32 | 140,737,488,355,296 |

The [pinned `verify --feature-plan` scheduler](https://github.com/dkropachev/cpp-contracts/blob/5d33ddc02520c6da2dd820b7547851ea7cbb9896/rust/crates/contracts-cli/src/features_cmd.rs#L739-L757)
disables probes. For example, only the first row requests exactly
`scylla-cql-core/secrecy-10` and `scylla/rustls-023` together with defaults
disabled. The [target projection](https://github.com/dkropachev/cpp-contracts/blob/5d33ddc02520c6da2dd820b7547851ea7cbb9896/rust/crates/contracts-cli/src/verify_cmd/feature_plan.rs#L22-L58)
selects features by package, adds required features to the final requests
and removes duplicate builds. A joint request alone cannot demonstrate
that Cargo built a particular target with both features.

Both plans report `proof_status = unproved`. Completing the
states within each component leaves combinations across components open.
The [equivalence work](https://github.com/dkropachev/cpp-contracts/issues/778)
requires fresh compiler and proof evidence before transferring a result.

## Check which code actually compiled

In the pinned image, run the CLI from `/driver` with the nightly extractor
at `$CPP_CONTRACTS_DRIVER_BIN` and a writable `build` directory.
Repeat the first verification with each of the three binary packages.
Repeat the second without `--features unstable-testing`. Run both sets
under `rust-dev` and `rust-release`. Repeat the Cargo test with `--release`.

```sh
contracts inventory --driver "$CPP_CONTRACTS_DRIVER_BIN" \
  --workspace-coverage build/coverage.json
contracts verify --manifest-path /driver/Cargo.toml --package examples \
  --profile rust-dev --target main --cargo-check --json \
  --driver-bin "$CPP_CONTRACTS_DRIVER_BIN" --target-dir /driver/build/target
contracts verify --manifest-path /driver/Cargo.toml --package scylla \
  --profile rust-dev --no-default-features --features unstable-testing \
  --target calculate_token --cargo-check --json \
  --driver-bin "$CPP_CONTRACTS_DRIVER_BIN" --target-dir /driver/build/target
RUSTFLAGS='--cfg scylla_unstable' cargo test --locked -p scylla \
  --no-default-features --features unstable-testing --test unstable_testing
```

The inventory captured six libraries and the proc macro per profile.
The focused runs found all 27 example entry points in `examples` and
three binary entry points per profile. These checks sample all eleven
packages. Other targets and feature combinations need their own evidence.

The pinned analysis labels 22 switches active and 25 inactive, including
`scylla/unstable-testing` among the latter. The [benchmark](../../scylla/Cargo.toml)
requires that feature, so its target receives it even in the disabled run.
Only the enabled library produced MIR for
[`scylla::internal_testing::calculate_token_for_partition_key`](../../scylla/src/lib.rs).
Both kernels checked `obligations.exits_panic_free_ok` with zero axioms
and holes in both profiles. This result assumes totality of the delegated
partitioner function. Token correctness and progress remain unproved.

The [consumer test](../../scylla/tests/unstable_testing.rs) checks a CDC
token and an oversized composite key through the ordinary library. In a
disposable checkout, adding `#[cfg(test)]` to `pub mod internal_testing`
made the import fail. Restoring the module made the test pass.
