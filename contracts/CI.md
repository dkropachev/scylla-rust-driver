# Driver contract coverage

[Issue 189](https://github.com/dkropachev/cpp-contracts/issues/189) asks
whether the checked source behavior covers the whole Rust driver.
**Whole-driver verification remains unproved.** Passing CI means that the
selected proofs and required controls completed. The
[fork workflow](../.github/workflows/contracts.yml) pins a single driver
revision for all jobs, reads the verifier revision from `verifier.rev`
and uses a distinct workflow run and attempt ID. Pull requests use the
merge commit for `experiments/cpp-contracts`. The weekly schedule selects
that branch once. Manual runs must select that branch as well.

Both the schedule and `workflow_dispatch` depend on the workflow being
present on the fork's default branch. An experiment branch alone cannot
enable them. Use the local commands below independently of GitHub.

## What each job checks

| Job | Selection | Inner / outer minutes |
|---|---|---:|
| source | PRs only. Dev source kernels, controls, stable regressions, default dev and release operation inventories, selected LLVM and x86-64 object checks and handoffs | 60 / 80 |
| full | Scheduled and manual. Also run Rattle, clean async replay, default and all-feature clean inventory replay and paging mutations | 270 / 300 |
| matrix | Scheduled and manual. Resolve stable Cargo selections, replay decoder certificates and dev request progress, compare fresh and primed builds and run dependency and wake controls | 215 / 245 |
| loaded | Scheduled and manual. Replay [loaded client entries](EXECUTABLE_MATRIX.md) in default and all-stable dev and release builds. Keep each unexamined configuration visible. | 90 / 115 |
| benchmark | Scheduled and manual. Cold, warm, helper edit and fresh comparison, compilation and routing samples | 275 / 305 |
| runtime | Scheduled and manual. Stable all-feature nextest suite, targeted Miri, doctests and three-node integration, excluding CCM | 95 / 115 |

The inner deadline includes every scripted stage, including public checks
and validation. The outer limit leaves time for compiler setup and artifact
upload. GNU timeout allows up to 30 seconds to stop a stage. A failed or
skipped job, a missing profile, altered proof input or stale success blocks
the selection. Repeat the entire workflow attempt after a failure. Mixing
receipts across retries is rejected.

The workflow uses two Cargo jobs per runner, limits the proof container to
four CPUs and schedules at most two contract jobs at a time. Bazel scratch
is private to each package or benchmark phase. Use a fresh Linux x86-64
runner with room for the compiler, proof image, Cargo targets and scratch.
A local full run used about 9 GiB for one temporary Bazel directory
alone. Leave additional room for the retained proofs and operation
listings. The disk measurements start after the image and tools are ready.
The full jobs can use the fork's optional `CPP_CONTRACTS_SCHEDULED_RUNNER`
setting. The default is `ubuntu-24.04`. Compiler targets, temporary copies,
Bazel workspaces and proof caches are excluded from the artifacts.

## Reading the results

The **Driver contract coverage** job publishes `coverage.json` and
`coverage.md`. Each `jobs` entry retains its stage descriptions, exit codes,
wall time, largest single process RSS in KiB per command and minimum free
bytes sampled four times per second on the build filesystem. RSS does not sum
concurrent processes. Times and memory include both profiles where the
verifier checks a pair. They exclude runner preparation and upload.
The benchmark lists cache hits and misses, compiler observations and
routing samples. Small timing differences can be noise.

Open `contracts-<job>-<run>-<attempt>` within 14 days for stage logs
and the full evidence under `check/`. Keep the pinned source trees and
restore the ignored lockfile to repeat a run. The verifier and adapters
check fresh inputs and both AnTT kernels in each worker. The final join
trusts the current workflow's artifact transfer and reads only its small
JSON receipts. A downloaded summary alone cannot recheck a theorem.

The worker and the final gate both compare the receipts with the
[required contracts](https://github.com/dkropachev/cpp-contracts/blob/41ef4f5d83b1a04c7452207bf217bd48d70bc2f4/rust/crates/contracts-scylla/src/selection.rs) in the checked-out revision.
The checksum detects changes to the selection data. Recomputing it cannot
replace a missing law, control or assumption. Receipts from older workers
that omitted the progress controls must be regenerated.

* For `source` or `full`, follow each build's `operations` path to the
  [operation ledger](HANDOFF.md). It covers definitions, emitted instances,
  public reexports, unsafe impls and boundary obligations. Follow the
  recorded dependencies and issue numbers. Read `annotations` separately
  from `outcomes`. Pending counts include definitions outside the scalar
  frontend. The all-feature inventory includes unstable extensions.
* Read `scalar.cases` by role. `violated` is expected for negative controls.
  Bounded positive cases keep `unproved` until MIR correspondence runs.
  The six outcomes are `proved`, `conditional`, `violated`, `unsupported`,
  `unproved` and `tool-error`. `projects` records the proof kind, claims and
  receipts. `progress` and `handoff` keep each transfer's assumptions.
  The [scalar plan](https://github.com/dkropachev/cpp-contracts/blob/41ef4f5d83b1a04c7452207bf217bd48d70bc2f4/cpp_contracts/scylla/scalars.py) selects 31 production functions, three
  composition theorems and 39 mutations. Each case must identify its
  function, role, witness and expected proof stages exactly once.
* The [progress plan](https://github.com/dkropachev/cpp-contracts/blob/41ef4f5d83b1a04c7452207bf217bd48d70bc2f4/cpp_contracts/scylla/progress_plan.py) specifies six async and six
  completion claims. The gate compares each project, theorem, entry set
  or supporting lemma list, and every premise's owner and statement.
  For each service in `progress.<claim>.omitted`, the worker replays the
  counterexample without that service. The gate checks the cycle and
  remaining services. The `progress_controls` section retains the async
  rejections, completion mutations and stall cycles, and the separate
  premises and cycles for an untimed await.
* The [handoff plan](https://github.com/dkropachev/cpp-contracts/blob/41ef4f5d83b1a04c7452207bf217bd48d70bc2f4/cpp_contracts/scylla/handoff_plan.py) binds all four conditional laws to
  their conclusions and assumptions. Missing dependencies or negative
  checks also fail the selection. A safety proof cannot discharge a
  liveness premise.
* For `matrix`, [build_matrix.py](https://github.com/dkropachev/cpp-contracts/blob/41ef4f5d83b1a04c7452207bf217bd48d70bc2f4/cpp_contracts/scylla/build_matrix.py) enumerates the stable
  domain of four crates. Each profile currently has 4,294,967,296 raw
  requests and 1,205,184 candidate root feature sets. The partition
  resolves all 1,024 dependency selections and local probes twice.
  [Eight requests](DECODER_MATRIX.md) receive clean decoder proofs in
  each profile. They cover three spellings of the default build, each
  TLS provider separately, metrics, chrono and all stable flags together.
  Only the three default spellings share a class. Each has its own proof.
  The other 4,294,967,288 requests per profile lack these certificates.
* `empty/` and `primed/` compare unchanged default builds with the same
  incremental compiler flags. They must agree on the graph, coverage,
  laws, premises and kernel conclusions. The separately rebuilt clean
  feature certificates disable incremental compilation. Compare each
  like-for-like. The release instance graph can change with compiler
  flags. The verifier's `coverage-gate.json` records the missing general
  replay bundles. The scalar edit check measures helper and caller
  invalidation separately.
* `selection.request_replay` in the matrix receipt records the default dev
  [live request](README.md#replay-against-the-default-compiler-builds).
  Both runs must agree on its compiler inputs, nested transfer, 24 premises
  and nine cycles. Each cycle shows a possible stall if one service is
  removed and the other eight remain. Release and other feature builds
  still need their own progress proof.
* The [stream event transfer](STREAM_MACHINE.md) joins the selected dev
  object certificate to its conditional progress proof. Follow both digests
  in `stream.certificates` and the delivery and scheduler assumptions in
  `stream.fairness`. Other stream IDs and release code remain open.
* The [static exchange](LINKAGE.md) proves the selected loaded entry under
  its runtime and peer assumptions. The dynamic Session inventory must refer
  to both stream certificates and keep all five runtime obligations open.
* [Trust controls](https://github.com/dkropachev/cpp-contracts/blob/41ef4f5d83b1a04c7452207bf217bd48d70bc2f4/cpp_contracts/scylla/test_trust.py) swap a same-version codec and suppress
  a wake. [The boundary](limits/trust.md) retains compiler, kernel,
  dependency, executor and hardware assumptions. Tests against a cluster
  and Miri supply regression evidence. They grant no source or executable
  proof credit.
* The runtime table separates passing cases from skips and libtest
  filters. Each suite must report positive counts matching its pass list.
  Stable and Miri must exercise concurrent stream allocation and failure.
  Miri must also pass all three stale-response cases. The doctest suite
  must include the unpaged query example and the cluster suite must check
  the public query observations. CCM remains outside this selection.

## Local replay

Use Bash on Linux x86-64, a clean experiment checkout at `$PWD` and
an adjacent verifier checkout at `../cpp-contracts` on the exact pin.
Install Docker, Rustup, Git, GNU coreutils and Python 3.12 or later.
The runtime job additionally needs cargo-nextest, Docker Compose and
the normal three-node cluster prerequisites. Choose a fresh run ID.
The following creates disposable sibling checkouts under a new directory.

```bash
set -euo pipefail
root=$PWD
verifier=$(cd ../cpp-contracts && pwd)
test "$(git -C "$verifier" rev-parse HEAD)" = "$(cat contracts/verifier.rev)"
export CARGO_BUILD_JOBS=2 CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_RELEASE_DEBUG=0
rustup toolchain install stable --profile minimal
rustup toolchain install nightly-2026-08-20 --profile minimal \
  --component rustc-dev --component llvm-tools-preview --component rust-src --component miri
cargo +stable build --locked --release --manifest-path "$verifier/rust/Cargo.toml" -p contracts-cli
runner="$verifier/rust/target/release/contracts"
"$runner" boundaries validate
cargo +nightly-2026-08-20 build --locked --manifest-path "$verifier/rust/driver/Cargo.toml"
image=$(awk '/PROOF_IMAGE:/{print $2}' .github/workflows/contracts.yml)
docker pull "$image"
mkdir -p "$HOME/.cargo/git"
runs=$(mktemp -d)
id=$(basename "$runs")
prepare_driver() {
  git clone --quiet --local "$root" "$runs/$1"
  cd "$runs/$1"
  mkdir build
  cp contracts/baseline.lock Cargo.lock
  git apply contracts/experiment.patch
  cargo +stable fetch --locked --target x86_64-unknown-linux-gnu
}
proof_job() (
  prepare_driver "$1"
  opts=()
  if [[ "$1" == source || "$1" == matrix || "$1" == loaded ]]; then opts+=(--network none); fi
  docker run --rm --init --cpus 4 --user "$(id -u):$(id -g)" "${opts[@]}" \
    -v "$verifier:/workspace:ro" -w /workspace -v "$PWD:/driver:ro" -v "$PWD/build:/driver/build" \
    -v "$HOME/.rustup:/host-rustup:ro" -v "$HOME/.cargo/bin:/host-cargo/bin:ro" \
    -v "$HOME/.cargo/registry:/host-cargo/registry:ro" -v "$HOME/.cargo/git:/host-cargo/git:ro" \
    -e RUSTUP_HOME=/host-rustup -e CARGO_HOME=/host-cargo -e CARGO_NET_OFFLINE=true \
    -e PATH=/host-cargo/bin:/usr/local/bin:/usr/bin:/bin -e CARGO_BUILD_JOBS \
    -e CARGO_PROFILE_DEV_DEBUG -e CARGO_PROFILE_RELEASE_DEBUG -e GIT_OPTIONAL_LOCKS=0 \
    -e CPP_CONTRACTS_DRIVER_TARGET_DIR=/driver/build/proof-driver \
    -e CPP_CONTRACTS_ROOT=/workspace -e CPP_CONTRACTS_PROOF_IMAGE="$image" \
    "$image" /workspace/rust/target/release/contracts scylla run "$1" \
      --root /driver --verifier /workspace --run-id "$id"
)
```

For the bounded PR selection run these commands in the same shell.

```bash
proof_job source
(cd "$runs/source" && "$runner" scylla gate source --verifier "$verifier" --run-id "$id")
```

Replay the scheduled checks on a disposable host. The runtime commands
create and remove the local test cluster and its volumes. Use an isolated
Compose project and avoid running other tests on the same cluster ports.

```bash
proof_job full
proof_job matrix
proof_job loaded
proof_job benchmark
(
  prepare_driver runtime
  export COMPOSE_PROJECT_NAME="driver-ci-$RANDOM"
  trap 'make down' EXIT
  "$runner" scylla run runtime --verifier "$verifier" --run-id "$id"
)
(
  cd "$runs/full"
  cp "$runs"/{matrix,loaded,benchmark,runtime}/build/receipts/*.json build/receipts/
  "$runner" scylla gate full --verifier "$verifier" --run-id "$id"
  # The strict check exits nonzero while coverage gaps remain.
  "$runner" scylla gate full --verifier "$verifier" --run-id "$id" --require-whole
)
```

For just the Rust gate regressions, run the workspace tests.

```sh
cargo +stable test --locked --manifest-path "$verifier/rust/Cargo.toml" -p contracts-scylla
```

The [proof engine](README.md#individual-proof-adapters) separately runs
the complete coverage evaluator controls in the verifier checkout.
