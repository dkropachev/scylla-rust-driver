# Driver behavior and compiler targets

This is a review inventory for [#107](https://github.com/dkropachev/scylla-rust-driver/issues/107).
It selects at least one behavior from each of the 11 workspace packages.
At [driver revision 42c7b85e][manifest], only write-timeout eligibility
had a manifest binding. No independent approval was available. The other
rows identify work for the generic verifier. This document confers no
proof credit and does not reduce the set of targets to check.

## Write timeouts

A driver can classify every write timeout correctly and still retry too
often. Check the following decisions separately.

| Decision | Trigger | Required observation |
| --- | --- | --- |
| Eligibility | A write timeout with a known idempotence flag and write type | Admit a candidate exactly when the statement is idempotent and the type is `BATCH_LOG`. The ordinary `BATCH` type fails this test. |
| Allowance | A request handled by the default policy | Each new retry session starts with one write-timeout allowance. An ineligible or serial attempt returns `DontRetry` and leaves the allowance unchanged. Otherwise grant one retry if the allowance remains, consuming it. Further eligible attempts return `DontRetry`. |
| Destination | The policy grants the retry | Return `RetrySameTarget(None)`. Keep the previous consistency level. |
| Isolation | Interleaved requests or reuse after `reset` | Spending or resetting one session leaves the other sessions unchanged. Reset restores the allowance for a new request. Read timeouts and unavailable errors have separate allowances. |

The [reference retry policy][java] supplies the idempotence, batch log,
attempt limit and same-node conditions. The [pre-existing session API][session]
defines one request per session and the reset boundary. The
[driver policy][policy] describes the serial guard and separate allowances.
Its matrix was derived from the implementation. Reviewers still need to
confirm those Rust-specific decisions independently. In particular, a
shared attempt limit and a separate allowance per error class differ on a
request with both a read timeout and a write timeout.

The [new session test](../../scylla/src/policies/retry/mod.rs) observes
two live sessions through the policy interface. The first rejects a
non-idempotent and a serial attempt, then accepts one eligible retry and
refuses the next. The second can still retry. Resetting the first restores
only its allowance. The [existing decision test][decision-test] exercises
the other allowances. Neither test establishes which coordinator the
executor contacts, whether it terminates or whether the database applies
a write exactly once.

The [eligibility note](write-timeout-policy.md) and its four Boolean
rows concern only the first decision. The Rust expectation checker at [5d33ddc0][cli]
can bind that predicate. It cannot express the mutable session, enum
dispatch or lifetime of an allowance. Leaving the remaining decisions
open avoids assigning them the predicate's result.

## Other candidate requirements

The citations below identify the source of each requirement separately
from the production definitions in the compiler table. Unless specified
otherwise, an input must satisfy the public API's type and ownership
requirements. The listed external services must return successfully for
the corresponding successful path. Error paths, termination and effects
outside each observation need their own checks.

| Package | Trigger and observation | Authority and scope |
| --- | --- | --- |
| `scylla` | On a read timeout, admit a retry candidate exactly when replies meet the threshold and data is absent. For the downgrading policy, a shortfall means fewer replies than required. An acknowledgement requires a positive count. | [Reference policy][java] and [downgrading policy][downgrade]. Review treatment of malformed negative counts separately. These tests alone cannot select a consistency level. |
| `scylla` | For unsigned shard ID `s` and shard count `n`, accept exactly `s < n`. Zero shards admit no ID. | [ScyllaDB sharding extension][shard]. A valid server must advertise a positive count. This excludes routing and port selection. |
| `scylla-cql-core` | For a decoded consistency level, classify exactly `SERIAL` and `LOCAL_SERIAL` as serial. | [Protocol v4 consistency levels][consistency]. This leaves byte decoding separate. [VInt requirements](vint.md) cover signed and unsigned variable-length integers independently. |
| `scylla-cql` | Given an uncompressed, untraced OPTIONS request and a client stream ID, emit the nine-byte v4 header with opcode `05` and zero body length. Reassignment replaces only bytes 2 and 3 in network order. | [Protocol v4 header][header] and [OPTIONS][options]. IDs range from 0 to 32,767. Socket delivery and server responses are outside this observation. |
| `scylla-proxy` | For v4 frame parameters, setting request or response direction changes only bit 7 of the version. Preserve the flag byte and stream. Compression depends only on flag bit 0. | [Protocol v4 header][header]. This checks field transformations, excluding decompression and the validity of arbitrary flag combinations. |
| `scylla-macros` | Given a plain named struct and distinct matching bind names, the default `SerializeRow` expansion must emit values in marker order even when field declaration order differs. | [Serialization migration guide][derive]. Assume each field encoder succeeds. Flattening, renames and explicit positional mode need separate checks. |
| `scylla-ccm-bridge` | For a finite list of positive node counts within the cluster limit, build datacenters in input order, one node per rack, restarting rack names in each datacenter. | [Topology API][topology] and [multi-rack requirement][racks]. This excludes launching the cluster or assigning addresses. |
| `benchmarks` | For the documented batch scenario, prepare unlogged batches of 64 statements outside measurement. Each successful measured iteration executes a batch. | [Benchmark contract][bench]. Assume a responsive database and working measurement harness. Exact performance and server-side application are separate questions. |
| `examples` | In `compare_tokens`, check each sampled partition's calculated token against the server's token and report its replicas. A mismatch must prevent success. | [Example description][example]. Assume a compatible partitioner, current metadata and a unique row for each query. This does not cover every partition. |
| `analyze-errors-size` | For a successful build, report the byte size of each public error type defined in `scylla::errors` for that build. | [Tool rationale][sizes]. Assume a complete generated type list and writable stdout. Another target may have different sizes. |
| `find-stale-test-keyspaces` | Given complete metadata after tests, fail if any test keyspace remains. A clean cluster must pass when all operations succeed. | [CI check][stale] and [test naming convention][names]. Assume the `test_rust_` namespace belongs to tests. Metadata freshness and database availability are external. |
| `generate-book-tests` | Given a readable documentation tree, `--check` must reject an unlisted chapter or stale generated file and preserve the existing file. | [Contributor instructions][book] and [missing chapters incident][chapters]. This does not establish that the resulting doctests pass. |

[Header tests](../../scylla-proxy/tests/frame_header.rs) exercise every
client stream ID, both directions and all 256 flag values. The three
additional retry predicates and the shard check belong to the
[generic migration](https://github.com/dkropachev/scylla-rust-driver/issues/124).
Keep one active binding per requirement and profile. A change to the
macro dependency can change compiler IDs, even for unmodified functions.

## Reproducing the historical evidence

For a current checkout use the [generic verification instructions](../README.md#running-generic-source-linked-verification).
The steps below apply to the recorded revision.

The recorded production source and dependencies match [42c7b85e][manifest].
The test additions leave runtime behavior unchanged. The historical citations at
`8d283441` precede the first driver contracts. They establish where the
claims came from, without attesting to independent review.

Use the [offline build instructions][workflow] at the recorded revision.
Reconstruct `Cargo.lock` from `contracts/baseline.lock` and
`contracts/experiment.patch`. Use [verifier 5d33ddc0][cli], nightly
`2026-08-20` on Linux x86-64 and the pinned offline image. Set
`CPP_CONTRACTS_DRIVER_BIN` to the matching compiler wrapper. Start in
`/driver` with a fresh writable `build/final` directory.

```sh
contracts --root /driver --container never inventory \
  --driver "$CPP_CONTRACTS_DRIVER_BIN" \
  --workspace-coverage /driver/build/final/coverage.json
contracts --root /driver --container never expectations mutate --all-profiles \
  --rust-coverage build/final/coverage.json > build/final/expectations.json
```

The joint library inventory covered seven packages. Dev contained 8,787
definitions in seven compiler units. Release contained 9,102 definitions
in eight units, including two builds of `scylla-macros`. These counts
include compiler-generated definitions. The inventory fingerprint was
`8c92b0ccd9cfcb3f229a9824a8e4cd4cfbb55f213c89ede575ba185070d6f20c`.
The fingerprint depends on the exact compiler wrapper binary. Use the same wrapper for
inventory and replay. Rebuild the inventory after any input change.

The examples and all three utility packages need a separate source run.
Set `mode=dev`, then repeat with `mode=release`. Compare each fresh proof
cache with a second invocation using the same cache and target directory.
For the second invocation, add `-warm` before the `.json` suffix in the
output and budget filenames. Compare the two workspace files using `cmp`.

```sh
contracts --root /driver --container never \
  --output "/driver/build/final/workspace-$mode.json" \
  verify --manifest-path /driver/Cargo.toml --all-targets --cargo-check \
  --check-error-sources --profile "rust-$mode" \
  --target-dir "/driver/build/final/target-$mode" \
  --cache-dir "/driver/build/final/cache-$mode" \
  --budget-report "/driver/build/final/budget-$mode.json" \
  --driver-bin "$CPP_CONTRACTS_DRIVER_BIN" --json
```

The two runs have different purposes. Only the joint library build can
supply identities for the pinned expectation checker. The source runs
cover the selected library, proc-macro, binary, example and benchmark
targets. No counts from one run can fill gaps in the other. These
measurements exclude untested feature combinations and do not establish
linked executable behavior.

### Source results

Each profile selected 46 builds and 4,268 source targets. The source
verifier returned 972 proved and 3,296 conditional results. Progress had
1,079 proved, 297 conditional and 2,892 unproved results. Each profile
contained 5,201 passing AnTT receipts across both kernels, with zero
axioms and holes.

| Profile | All-target receipt |
| --- | --- |
| Dev | `a96dc07a39d5158c1e7a87ce4beaaf5103ef4ab674fef70c058b475da9d89b13` |
| Release | `147b5a91973f267e8f65a43d66adae60d444d3876bda0c381c73746943579b11` |

The fresh and cached workspace reports matched byte for byte in each
profile. With four logical CPUs per container on a shared host, the
empty-cache runs took 409.2 s and 455.8 s. Reusing the caches took
87.8 s and 108.2 s respectively. **Both incremental runs exceeded the
60 s budget.** The pinned CLI classified even the empty-cache runs as
incremental because a cache directory was supplied.

The joint library build separately matched the two eligibility IDs in
[the manifest][manifest]. The checker found a satisfiable, non-vacuous
requirement and proved the implication under the recorded premises. It
detected all four opposite outputs per profile. The report remained
conditional and recorded zero approvals. The SHA-256 of the resulting
`expectations.json` report was
`3a4bba6db85bd1206710da302612a46c796f3ebddf70c648f9ade939ad6b417b`.

### Candidate targets

The links identify the relevant files and the full IDs distinguish the
compiler targets. These 25 rows are a sample from the two all-target
receipts. **Source and progress describe the existing annotations.**
They do not establish the stronger behavior above. For example, the
proxy's direction methods have `ensures(true)`. Their source checks can
pass without proving preservation of the stream and flags. The write
predicate and allowance also depend on the callback and open-generic
[boundary](../boundaries.toml).

<details>
<summary>Compiler IDs and observed results for both profiles</summary>

| Observation | Definition | Source | Progress | Dev ID | Release ID |
| --- | --- | --- | --- | --- | --- |
| [Write eligibility](../../scylla/src/policies/retry/default.rs) | `retry_write` | conditional | unproved | `rustc:637a8e3b6d06e6f665dd8335a6c17e5cff1c11eb09f2df555eff6e6979f1784e` | `rustc:89d6b5c45a91851df29fc7d2882b98a5536447a7e6a4509fbe88e2f5b9a16c77` |
| [Request scope](../../scylla/src/policies/retry/default.rs) | `new_session` | conditional | unproved | `rustc:70fd3f69b616bb0238c9d97237bcebdc6a710b82826bd05fea47b156d9da18c2` | `rustc:6985ebeee578f57ce00a38cc5cd42051fbe18bc69b738b485bae398537435247` |
| [Session initialization](../../scylla/src/policies/retry/default.rs) | `DefaultRetrySession::new` | conditional | unproved | `rustc:f71ac0b8f57559a5239de6c156aab78e9926c35e9369eb3dc64f2572d5cba64b` | `rustc:356551a23ab9a7f445f6099538a1e901aa9f5ad2a4e379e3583750aa6ebe163a` |
| [Retry allowance](../../scylla/src/policies/retry/default.rs) | `take_retry` | conditional | unproved | `rustc:88ef592b5f2dd659b1deb42aaef7053e478e37a7720d6f6bc108cac8d6b0de11` | `rustc:6f124d31aabd325c509cb07e2287a12b70fc7918f0b3cdab3dd826c395892e80` |
| [Destination](../../scylla/src/policies/retry/default.rs) | `decide_should_retry` | conditional | unproved | `rustc:5f09274e40e32ac4e812954710e79a3a0faf9bd0f37999c7ed9869a89796a70c` | `rustc:4ff524f6f1c89e8b1e2c5c8e28142ff4b22541bf8c697bdec74716dfe167481a` |
| [Reset](../../scylla/src/policies/retry/default.rs) | `reset` | proved | proved | `rustc:98188b7092b6a32763dfa45523f48581fbcf86045dbe318212a7b6427256d6e0` | `rustc:399b0d83e49456bb13e76426589a43fcc5bdb867c325367554f33aece46dc3f0` |
| [Read eligibility](../../scylla/src/policies/retry/default.rs) | `retry_read` | conditional | unproved | `rustc:830acb1fedeae733d773f2a0dbea0c2ec014548bfdef2a961b5f09f0b0f8f432` | `rustc:781c2ccc765c5838d514d543cf6ae447dc5b7e500e6917478e370f8b4caeae33` |
| [Reply shortfall](../../scylla/src/policies/retry/downgrading_consistency.rs) | `insufficient` | conditional | unproved | `rustc:3199aea74d694a16a578a7653250c977f1ab2160d272751a279118b47c790634` | `rustc:cb630a3244f3b04bbd8581f79061363c91d7e2692921204c1a48e901b4792b0c` |
| [Acknowledgement](../../scylla/src/policies/retry/downgrading_consistency.rs) | `acknowledged` | conditional | unproved | `rustc:e06b58bb52e321c9d9ae8714d7acbcdd0727c4160bc9a70234ef1421604f7941` | `rustc:857078467ccc873fb6e904d5655893bb457adcad46edd7ed3b784d4627e318c0` |
| [Shard bounds](../../scylla/src/routing/sharding.rs) | `is_valid_shard_id` | proved | proved | `rustc:927923faaa90053090597941a379ac4a73e2ac6e6800f3a221f2928eda59e912` | `rustc:610e4dfe1d14309b8f18e76fcd8ceead7ce088c4847edd46f4662d102a43653b` |
| [Serial level](../../scylla-cql-core/src/frame/types.rs) | `is_serial` | proved | proved | `rustc:19872ce784a5a96ed41ae5204da3fd9b40cd5f116075dbab9d9118b7f4b6c76d` | `rustc:34e29073f5d7a5a5d3334fe4203d1aa229dbd79b70223c6f80aa583519fff181` |
| [Options body](../../scylla-cql/src/frame/request/options.rs) | `serialize` | proved | proved | `rustc:20a326550d4e34b8641bf7b80e87e29f19f8aaff81bb4e8f7af3d9afad352027` | `rustc:1b9422aae23ac16b7f43ad5e87fc8e11981e11d37390ecdb591d57162827ae38` |
| [Request frame](../../scylla-cql/src/frame/mod.rs) | `make` | conditional | unproved | `rustc:1367f58762be19668880fd7e9282e6d3f9c0173f9c1eff18d8209c0d2ad6505a` | `rustc:363893b9af1360a41b9c0b56eb8167317f7c21dee37efcc1f37a36bd7ac81f57` |
| [Client stream](../../scylla-cql/src/frame/mod.rs) | `set_stream` | conditional | unproved | `rustc:e702352494cbc199b9dbd228f5b07cfbc42c4a9f328a8b22aee2f0f408598ee1` | `rustc:7a745a22b2ed886e1052e3faca3f38dc20f916cc72a436b6e954d7e270f59b3b` |
| [Request direction](../../scylla-proxy/src/frame.rs) | `for_request` | proved | proved | `rustc:89b749a4262a75944c703fea14655f3a2bbfac185d8eb8ef0d324f96388ae365` | `rustc:af987e03b0a6e45ca805d6f747bdd7519f5bc79482f5c0406c44bd9e5c2c49c8` |
| [Response direction](../../scylla-proxy/src/frame.rs) | `for_response` | proved | proved | `rustc:53b8f7423bb3187a69190e977e9efee5bfe20e6776f118f8ce4cf3abf3928094` | `rustc:d1df2345d63edf9d2acf54a2761727c760cfa62593824f16236167d9d9411e23` |
| [Compression](../../scylla-proxy/src/frame.rs) | `is_compressed` | proved | proved | `rustc:8ecf81f42384e9183e2564059a6fa36579c0db23c8e134903728a772473ce670` | `rustc:baba3f6878cde2fe410e423d632e1d94f30e37e48fc72981844f452618be8e6f` |
| [Marker names](../../scylla-macros/src/lib.rs) | `serialize_row_derive` | conditional | unproved | `rustc:515313d0158ccb36a64581883564aa0a612f27128acf6e4325d4ba490c59871b` | `rustc:1eb3197e09de6cdd9ea5cba4a8dd113b792bd887f03794e4cd6a8bed8164a3cb` |
| [Rack placement](../../scylla-ccm-bridge/src/topology.rs) | `simple` | conditional | unproved | `rustc:426883d77e53a4b70764179f406d9884a54dc05c2d9d97bf5b134791320009ee` | `rustc:0f2b8f72d21244efc931945e723272ce4532952c645132cd972b0ac305e3ea19` |
| [Batch setup](../../benchmarks/benches/requests.rs) | `setup_batch` | conditional | unproved | `rustc:59c94237ef3606c0f68dd9001ef63111190cbf81113d34aa36fe1336a178d723` | `rustc:95920a270e47e25874cbf56647b4a86d95ee3509b5e690d11630ba3da3f7545e` |
| [Batch execution](../../benchmarks/src/lib.rs) | `run_batches` | conditional | conditional | `rustc:89f866ead030714fee8a9ebe0e6fb257caa7bac6b0852a44af1a207c385045cb` | `rustc:87c513a292a692ebb9f7ee3567b0d60e92fe5fa4db245c0d300570025975c020` |
| [Token comparison](../../examples/compare_tokens.rs) | `run` | conditional | conditional | `rustc:906d44f2fd8cc3255909e575db0664ad0b3a0f2210d27ba0d93e95af85ff42a0` | `rustc:64082c3b5b5c2c1fda657a9a4382f3544d201fbfd6edf5c2f8599301684798cd` |
| [Error sizes](../../utils/analyze-errors-size/src/main.rs) | `main` | conditional | unproved | `rustc:da652d4ff65eda712660b6c75634f7d355a6266c725b7659e77269e83604b347` | `rustc:e8e0c84d5672909579504d9628b65c252553778ea10557a3d001ecd8337fbffe` |
| [Stale keyspaces](../../utils/find-stale-test-keyspaces/src/main.rs) | `run` | conditional | conditional | `rustc:93bd73683c3849d66f30663a48afe8892a551d3d1c3e4afdab11e3466adc3b83` | `rustc:172418b47844d650abb3984e711a2e885c5295368cda0e8b9dc43169f1a240ee` |
| [Book checks](../../utils/generate-book-tests/src/main.rs) | `main` | conditional | unproved | `rustc:01e169fc0e4c035ba8787d0678099ca4ab5faa79f65d4cace15b45e8891f19bc` | `rustc:08bb5067cb85223a660f79f39389bd5ab3881d5f6f80a22ec1f03c1acde49e7e` |

</details>

## Checks and remaining decisions

Run `cargo test --locked -p scylla --lib --all-features policies::retry`
with `RUSTFLAGS="--cfg scylla_unstable"` and
`cargo test --locked -p scylla-proxy --test frame_header`. Repeat both
with `--release`. The tests exercise behavior directly. The controls below
were applied one at a time in isolated copies.

| Change | Observation |
| --- | --- |
| Spend the write allowance while rejecting a serial attempt | The next eligible attempt incorrectly returned `DontRetry`. |
| Set the stream in little-endian order | Stream 32,767 produced `ff 7f` instead of `7f ff`. |
| Clear the flags on conversion to a response | The first nonzero flag byte changed from 1 to 0. |
| Remove `scylla-proxy` from the workspace after inventory | Reusing coverage with `expectations prove` failed on changed `Cargo.toml`. |
| Replace the evidence path with the implementation file | `expectations inventory` rejected the eligibility binding. |
| Set the trigger to `idempotent && !idempotent` | `expectations validate` with fresh coverage reported an unreachable eligibility trigger in both profiles. |
| Change the eligibility conjunction to a disjunction | The review digest changed. `expectations inventory --all-profiles --replay <original-report>` rejected the earlier report. |

The review digest is specific to the selected claim, source and evidence.
The original eligibility review digest was
`0ac750ef608a7ce22510658a8e30e9534297261f45b26242cf672ad9b7884164`.
The disjunction produced
`263fda2a7eae2101846aa208573848f126695280e11965e307d3bc5d24136ca3`.
With no trusted baseline, `expectations approvals --all-profiles` rejected
the original requirement. Testing reuse of a real, formerly valid approval
requires an independently approved revision.

Before acceptance, an authorized human other than the author must review
the behavior, its sources, assumptions, exclusions and binding. Trusted
integration must record the reviewed commit, approval and merge outside
the candidate checkout. Any change to the reviewed inputs requires a
fresh assessment and approval. The generic verifier still needs to check
complete discovery, profile and feature coverage, implication, non-vacuity
and executable preservation for these requirements. A compiler ID alone
establishes none of these.

[java]: https://docs.datastax.com/en/developer/java-driver/4.11/manual/core/retries/index.html
[session]: https://github.com/dkropachev/scylla-rust-driver/blob/8d283441463eb23e7ca3ff34cabe94eca52e2808/scylla/src/policies/retry/retry_policy.rs#L97-L105
[policy]: https://github.com/dkropachev/scylla-rust-driver/blob/8d283441463eb23e7ca3ff34cabe94eca52e2808/docs/source/retry-policy/default.md#L7-L38
[decision-test]: https://github.com/dkropachev/scylla-rust-driver/blob/42c7b85e61707a3ae7cd418e66635d1fa56f886e/scylla/src/policies/retry/default.rs#L526-L615
[downgrade]: https://github.com/dkropachev/scylla-rust-driver/blob/8d283441463eb23e7ca3ff34cabe94eca52e2808/docs/source/retry-policy/downgrading-consistency.md#L11-L21
[shard]: https://github.com/scylladb/scylladb/blob/scylla-2026.1.0/docs/dev/protocol-extensions.md#L36-L52
[consistency]: https://github.com/apache/cassandra/blob/cassandra-5.0.5/doc/native_protocol_v4.spec#L229-L242
[header]: https://github.com/apache/cassandra/blob/cassandra-5.0.5/doc/native_protocol_v4.spec#L61-L192
[options]: https://github.com/apache/cassandra/blob/cassandra-5.0.5/doc/native_protocol_v4.spec#L305-L310
[derive]: https://github.com/dkropachev/scylla-rust-driver/blob/8d283441463eb23e7ca3ff34cabe94eca52e2808/docs/source/migration-guides/0.11-serialization.md#L41-L45
[topology]: https://github.com/dkropachev/scylla-rust-driver/blob/8d283441463eb23e7ca3ff34cabe94eca52e2808/scylla-ccm-bridge/src/topology.rs#L31-L43
[racks]: https://github.com/scylladb/scylla-rust-driver/issues/2117
[bench]: https://github.com/dkropachev/scylla-rust-driver/blob/8d283441463eb23e7ca3ff34cabe94eca52e2808/benchmarks/README.md#L15-L29
[example]: https://github.com/dkropachev/scylla-rust-driver/blob/8d283441463eb23e7ca3ff34cabe94eca52e2808/examples/README.md#L41
[sizes]: https://github.com/scylladb/scylla-rust-driver/pull/1597
[stale]: https://github.com/dkropachev/scylla-rust-driver/blob/8d283441463eb23e7ca3ff34cabe94eca52e2808/.github/workflows/rust.yml#L163-L168
[names]: https://github.com/dkropachev/scylla-rust-driver/blob/8d283441463eb23e7ca3ff34cabe94eca52e2808/scylla/tests/integration/utils.rs#L172-L177
[book]: https://github.com/dkropachev/scylla-rust-driver/blob/8d283441463eb23e7ca3ff34cabe94eca52e2808/CONTRIBUTING.md#L204-L218
[chapters]: https://github.com/scylladb/scylla-rust-driver/pull/1948
[manifest]: https://github.com/dkropachev/scylla-rust-driver/blob/42c7b85e61707a3ae7cd418e66635d1fa56f886e/contracts/expectations.json
[cli]: https://github.com/dkropachev/cpp-contracts/blob/5d33ddc02520c6da2dd820b7547851ea7cbb9896/docs/expectations.md
[workflow]: https://github.com/dkropachev/scylla-rust-driver/blob/42c7b85e61707a3ae7cd418e66635d1fa56f886e/.github/workflows/contracts.yml#L125-L199
