# Dynamic linkage of a Session consumer

The [stale keyspace utility](../../utils/find-stale-test-keyspaces/src/main.rs)
runs a Tokio runtime and awaits `SessionBuilder::build` before refreshing
metadata. Two checks cover different parts of
[cpp-contracts#341](https://github.com/dkropachev/cpp-contracts/issues/341).
The first inspects a fresh executable. The second exercises an error path
in an ordinary Cargo build of the same program.

## Inspect the linked image

Use the [optional configuration](../session-linkage.toml) with the
[generic verifier at 5228c43a](https://github.com/dkropachev/cpp-contracts/blob/5228c43ad2ce4835ff09b12369e9f5a02c9b2f9a/docs/rust-linkage.md)
from [PR #812](https://github.com/dkropachev/cpp-contracts/pull/812).
Keep the [workspace policy](../../contracts.toml) and its verifier pin
for the regular checks. This experiment selects one consumer and leaves
workspace coverage unchanged.

Prepare the driver lockfile, Cargo cache and Rust toolchains as in the
[contracts job](../../.github/workflows/contracts.yml). Build both tools
from the linked verifier revision.

```sh
cargo +1.101.0 build --locked --manifest-path rust/Cargo.toml -p contracts-cli
cargo +nightly-2026-08-20 build --locked --manifest-path rust/driver/Cargo.toml
```

Mount that checkout at `/verifier` and the driver at `/driver` read-only
in the configured proof image. Use the job's offline Cargo and rustup
mounts, disable networking and allow writes to `/tmp`. Run from `/driver`.

```sh
export CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_RELEASE_DEBUG=0
export ANTT_REQUIRE_REAL_TOOLS=1 RUSTC_DRIVER_REQUIRE_LIVE=1
export CPP_CONTRACTS_DRIVER_BIN=/verifier/rust/driver/target/debug/cpp-contracts-rustc-driver
export RUSTC_RECEIPT_DRIVER="$CPP_CONTRACTS_DRIVER_BIN"
/verifier/rust/target/debug/contracts --root /driver \
  --config /driver/contracts/session-linkage.toml --container never exec rust \
  --manifest-path /driver/Cargo.toml --package scylla \
  --profiles rust-dev,rust-release --json > /tmp/session.json
```

The utility enables Tokio's multi-thread runtime. Cargo unifies this
feature across the graph when building the executable. To check the same
`scylla` archive in isolation, both profiles request `tokio/rt-multi-thread`.
As a control, set `features = []` in a copy of the configuration and rerun
with `--profiles rust-dev`. The verifier exited with status 2 because
the exact checked archive was absent from the link inputs.

## Read the result

With the [driver sources at 4f9e5918](https://github.com/dkropachev/scylla-rust-driver/commit/4f9e59184cde427bcf0651e2fa9dbb67e633220d)
and this configuration, each profile and its `linked_images` recorded these
observations. Counts depend on the build. Check the archive, executable
and provider digests on every replay.

| Profile | Binary codegen items | Open library instances | Conditional placements | Unproved executable obligations |
| --- | ---: | ---: | ---: | ---: |
| rust-dev | 4,762 | 20,243 | 1 | 1,990 of 1,990 |
| rust-release | 23,353 | 20,828 | 0 | 1,990 of 1,990 |

Both kernels checked the receipt without axioms or holes. The single dev
placement binds the object bytes of [`positive_timeout`](../../scylla/src/client/driver_config.rs)
to a section in the executable. Reachability from `main` remains open.
All 3,980 executable obligations remain unproved across the two profiles.
`progress_discharged_by_safety` remains false.

Each trace used `/usr/lib64/ld-linux-x86-64.so.2` and recorded 95 eager
bindings across the image and providers. Both library lists contained
`libc.so.6`, `libgcc_s.so.1` and `libm.so.6`. Neither trace included
`libssl` or `libcrypto`. The unresolved global `__tls_get_addr` concerns
thread-local storage. Three weak symbols also remain unresolved,
`_ITM_deregisterTMCloneTable`, `_ITM_registerTMCloneTable` and `__gmon_start__`.
Tracing inspects file-backed bytes and stops before application startup.
Using this evidence assumes unchanged mappings and no later rebinding.
Other features or deployments can select different providers.

## Exercise Session startup

Run the [utility tests](../../utils/find-stale-test-keyspaces/tests/output.rs)
from the driver root with loopback available.

```sh
export RUSTFLAGS="--cfg scylla_unstable"
cargo +1.101.0 test --locked --offline -p find-stale-test-keyspaces --test output
cargo +1.101.0 test --locked --offline -p find-stale-test-keyspaces --test output --release
```

A local CQL peer accepts OPTIONS and STARTUP, then rejects REGISTER.
The process must exit with status 1, identify the failed operation and
protocol error, withhold the peer's message and print only the connection
attempt on stdout. Mislabeling the failure as STARTUP or returning success
from `main` failed the test in separate dev builds.

Cargo tests can enable extra dependency features. The observation gives
no proof about execution of the traced bytes. Compiler lowering, inlined
copies, indirect calls, provider behavior, scheduling, cancellation and
progress still require independent evidence under
[driver #121](https://github.com/dkropachev/scylla-rust-driver/issues/121).
Its Seastar prerequisites and independent approval requirements remain
in force.
