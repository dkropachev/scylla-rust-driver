# Paging during graceful shutdown

The [Session test](../../scylla/tests/paging_shutdown.rs) exercises a
candidate requirement for [#121](https://github.com/dkropachev/scylla-rust-driver/issues/121).
Cancelling a page worker must release its request without losing another
caller's admitted page. Graceful shutdown must reject new work, wait for
both admissions to end and close the pool.

## What the caller and peer observe

The test links the ordinary driver and [proxy](../../scylla-proxy/src/proxy.rs).
It opens a single data connection on loopback. The proxy supplies CQL
responses by request number so a wrong continuation cannot choose its
own expected result. Both callers use the same query and page size one.

| Request | Continuation bytes | Peer response |
| --- | --- | --- |
| Automatic first page | Absent | Row −7 and `00 ff` |
| Prefetch | `00 ff` | No reply |
| Manual first page | Absent | Row 20 and `ff 00` |
| Manual second page | `ff 00` | Row 21 and end of results |

Both manual requests must avoid the outstanding prefetch stream ID.
After the proxy sees the fourth request, the test stops polling its
caller and starts [shutdown](../../scylla/src/client/session.rs). A new
page request must fail locally with `SessionShutDown`. The test drops
the [automatic stream](../../scylla/src/client/pager.rs) before and after
resuming the manual caller in separate runs. In each order, shutdown
must still be pending after the first action. After both actions, the
pool must close and the caller must still decode row 21.

This assumes a working loopback transport, eventual task and wake
delivery, a responsive proxy except for the silent request and a caller
that resumes or drops each future. A ten-second test watchdog catches a
stall. The request timers are disabled so they cannot rescue an abandoned
worker. See [silent peers](silent-peer.md) and the
[stream ownership requirements](request-lifecycle.md).

## Replay

Prepare the lockfile as in the [contracts job](../../.github/workflows/contracts.yml).
Use the workspace root with loopback available.

```sh
export RUSTFLAGS="--cfg scylla_unstable" CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0
cargo +1.101.0 test --locked --offline -p scylla --test paging_shutdown
cargo +1.101.0 test --locked --offline -p scylla --test paging_shutdown --release
```

With [driver sources at 4f9e5918](https://github.com/dkropachev/scylla-rust-driver/commit/4f9e59184cde427bcf0651e2fa9dbb67e633220d)
and this test on `x86_64-unknown-linux-gnu`, the ELF build IDs from
`readelf -n` were `16604705b9d05c106816a7c7a57dc98f1056258e` in dev and
`e9a74ef80a19c8449dc5af5e199854bcf04ac97b` in release. Running each
test executable with `LD_BIND_NOW=1 LD_DEBUG=libs` showed initialization
of `ld-linux-x86-64.so.2`, `libc.so.6`, `libm.so.6` and `libgcc_s.so.1`.
These observations identify one host build. Recheck each deployment.

In separate disposable dev builds, change one operation at a time.

| Change | Observed failure |
| --- | --- |
| Reset the state in `PagingExecutor::process_first_page` to `PagingState::start()` | Missing `00 ff` on request two |
| Reset the state passed to `query_raw_with_consistency` in `Session::query` | Missing `ff 00` on request four |
| Skip closing admission in `Session::shutdown` | `is_shutdown()` remains false |
| Return immediately after closing admission | Shutdown completes with requests outstanding |
| Skip `wait_idle` and stop background tasks immediately | Manual continuation receives `BrokenConnectionError` |
| Skip stopping background tasks | Coordinator remains connected |
| Detach the worker in `TaskHandle::untracked` | Graceful shutdown stalls |

## Compiler evidence and open obligations

For a separate measurement, use the [generic verifier at 5228c43a](https://github.com/dkropachev/cpp-contracts/commit/5228c43ad2ce4835ff09b12369e9f5a02c9b2f9a)
with the workflow image and nightly extractor. Run inside the image
from `/driver` with writable `build` storage. Repeat the source check
with `--profile rust-release`. Save separate reports for an empty cache,
a warm run, the first mutation and the restored source.

```sh
contracts --root /driver --container never verify --manifest-path /driver/Cargo.toml \
  --package scylla --profile rust-dev --target process_first_page --cargo-check \
  --driver-bin "$CPP_CONTRACTS_DRIVER_BIN" --target-dir /driver/build/target \
  --cache-dir /driver/build/cache --cache-trace /driver/build/trace.json \
  --budget-report /driver/build/budget.json --json
contracts --root /driver --container never exec rust --manifest-path /driver/Cargo.toml \
  --package scylla-proxy --profiles rust-dev,rust-release --json
```

In both profiles, the only theorem for `process_first_page` was
`obligations.exits_panic_free_ok`. This depends on four delegated callees
and leaves progress unproved. Resetting the automatic continuation
increased the MIR from 31 to 33 blocks and the delegated calls from four
to five. Both kernels still accepted the conditional exit proof without
axioms or holes. The test detected the missing bytes on request two.

The initial, warm and restored reports matched byte for byte within each profile.
The initial checks and the mutated checks each required a fresh proof for
the only selected function. They missed both incremental cache thresholds.
On one CPU, the initial builds also exceeded 60 seconds. Both the warm and
restored checks passed their budgets. These measurements concern a single
function.

Repeat the source check with `--target query_remaining_pages --require-progress`
in place of `--target process_first_page`. Each profile exited with status 1.
Both kernels checked the frame safety receipt with zero axioms and holes.
The extractor reported 103 poll blocks, 12 saved locals and no lock
guards held across suspension. Progress remained unproved. In particular,
the silent request in the test cannot rely on an eventual reply. The
caller must be able to cancel it.

Both kernels checked the proxy archive accounting with zero axioms and
holes. All 259 executable obligations in each profile remained open.
All 2,025 LLVM instances in dev and 1,713 in release lacked machine proofs.
The report linked no images and found no eligible coroutine frames.
The [linked binary check](https://github.com/dkropachev/cpp-contracts/blob/5228c43ad2ce4835ff09b12369e9f5a02c9b2f9a/docs/rust-linkage.md)
selects Cargo binary targets. It cannot establish correspondence for
this integration test. The [utility consumer](https://github.com/dkropachev/cpp-contracts/issues/341)
requires a separate check of its own executable and providers.

The source changes above exercise observable behavior. Redirecting a
compiled resume edge, substituting a runtime provider and omitting an
[auxiliary entry point](auxiliary-targets.md) still require separate
checks against actual linked programs. Dispatch, progress, feature
coverage, provider review and independent approval remain open. The
[Seastar milestone](https://github.com/dkropachev/cpp-contracts/issues/685)
and its [dependent work](https://github.com/dkropachev/cpp-contracts/issues/687)
remain prerequisites.
