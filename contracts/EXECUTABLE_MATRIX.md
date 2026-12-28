# Executable coverage of driver entry points

Set the [verifier environment](README.md#individual-proof-adapters) before running the commands below.

Run from the experiment root with a clean checkout of the verifier at
`contracts/verifier.rev`. Use the pinned proof tools and Rust components
from [the experiment](README.md), both Git directories, the locked Cargo
dependencies and local loopback. The client uses Linux x86-64 procfs,
the dynamic loader and the OpenSSL development libraries. No database
cluster is needed. Choose a new directory under `build/` on each run.

```sh
export PYTHONPATH="$VERIFIER" CARGO_BUILD_JOBS=2
export CPP_CONTRACTS_DRIVER_TARGET_DIR="$PWD/build/proof-driver"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_RELEASE_DEBUG=0
"$CONTRACTS_SCYLLA" scylla loaded build/matrix --verifier "$VERIFIER"
python3 "$ADAPTERS/test_executable_matrix.py" build/matrix
```

The Rust CLI selects the requests and checks each retained file and
the agreement between fresh and primed builds. Its compiler adapter
builds each client and checks the selected predicate in both kernels.
Pass `--require-whole` to also require a complete verdict. This must fail
while any cell, source law, emitted copy, dependency or runtime step is open.
The second command checks the retained results and rejects substitutions.
A report alone cannot replace a new compiler and dual-kernel replay.

The default receipt lists 852 files. The gate checks the complete list
for each request, build and profile, including supporting kernel logs and
negative controls. It rejects a missing or unexpected path even if someone
recomputes the summary checksum. The worker checks the actual files.

## Scope and results

The default selection contains two requests with Cargo defaults enabled.
One requests no extra flags. The other requests all stable flags across
the four production packages. Pass `--requests FILE` to add selections,
for example a file containing
`[{"defaults": false, "features": ["scylla/metrics"]}]`.
Use sorted, distinct, qualified flags from `space.axes` in the default report.
A request excludes unstable features and targets other than Linux x86-64.
The default switch and 31 stable axes give 2³² requests in **each** profile.
No decoder, dependency graph or spelling equivalence transfers a loaded
entry claim. The usual four cells leave 8,589,934,588 unexamined.
The number of public operations in the omitted cells is unknown.

Use `matrix.json` to look up each request digest. Under that key, `empty`
and `primed` each hold the fresh dev and release compiler inventories
and public specifications. Both enable incremental compilation, with an
independent warmup in the second pass. Follow the IDs in each profile's
JSONL ledger through the shared edges to every known helper, instance and
boundary. Unresolved dispatch keeps definitions without a known public path
open too. Each `entries.json` maps the public roots to the profile's program
and emitted copies. A missing text symbol may indicate inlining, elimination
or a host-only item. A match alone gives no proof. `link.json` records the
actual static and dynamic inputs, link map, startup and provider checks.
The executable, LLD reproduction archive, observations and logs stay in
`image/`. Each replay checks its own image. The comparison records whether
the whole images matched, separately from agreement of the checked entry.

## What is proved

The `proof/` project checks the public `Consistency::is_serial` contract at
the invoked function pointer in this exact Session client. All eleven valid
tags must agree across the source match, checked MIR and bytes in the loaded
RX mapping. It uses a direct semantic comparison across code generation.
See `docs/rust-executable-matrix.md` at the verifier pin for the instruction
semantics. The assumptions include compiler extraction, typed representation,
register and stack conventions, no interference, the observation harness,
OS mappings and both AnTT kernels. Contracts for startup, FFI, allocation,
Tokio, external services and callers remain open. No whole-client or
whole-driver result follows.

The [Session client](session.rs) observes cancellation after peer receipt,
success, a server error and shutdown. A metrics build also checks the count
of unpaged requests. With OpenSSL, Rustls and chrono enabled, the probe
constructs both TLS configurations and serializes a date. It does not run
a TLS handshake or establish the behavior of the other codecs. These
checks supply execution observations. Only the selected public predicate
has a loaded entry proof.

Each profile pair records elapsed replay time and maximum single-process
RSS so far in KiB. Each cell compares two plain and two loader-traced runs
of the same binary in opposite orders, measuring whole process time in
seconds including startup, the local peer and shutdown. The signed difference
of means estimates the cost of loader tracing. The proof runs separately.
These samples do not measure production throughput or annotation overhead.
