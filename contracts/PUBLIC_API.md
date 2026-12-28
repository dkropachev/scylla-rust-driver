# Public driver contracts

Set the [verifier environment](README.md#individual-proof-adapters) before running the commands below.

A caller observes the Rust value or error, the order of stream items, writes
to supplied objects, state visible through handles, callback and telemetry
events, and the messages observed by a peer. The contract follows the
operation from invocation through ownership transfer or drop. Outstanding
wire work can survive the caller.

## Finding a contract

Start with a fully qualified callable in [public_selectors.tsv](public_selectors.tsv).
Each line gives a law family, a complete rustc owner including trait and
implementor, the members covered by this family and their reviewed return
type. The last column includes the full async output and success payload
for each concrete operation. A dash marks a constant or constructor.
A changed success type requires review even if the error enum remains
unchanged. An exclamation mark
marks a fallible signature. A following enum path fixes the expected compiler
error type. The corresponding [law](https://github.com/dkropachev/cpp-contracts/blob/41ef4f5d83b1a04c7452207bf217bd48d70bc2f4/rust/crates/contracts-scylla/src/public/laws.json) gives the precondition,
successful result, permitted writes and failure restrictions. A group of
related accessors uses the selected member as a parameter. Concrete policies
can have separate families for a particular method. A new owner or method
requires an explicit selection, even when a short type name matches.

For example, `Session::query_unpaged` uses the text and values in order. On
a completed response it returns one result without a continuation.
When the retry policy ignores a write error, success is synthesized as
Void with the coordinator, no tracing ID and no warnings. The caller has
no confirmation of server application. An admitted keyspace switch stores
the name before validation, including one requested by a SET_KEYSPACE
reply. The name stays visible through `get_keyspace` after failure. The execution error
guards include `SessionShutDown` on failed admission, `RequestTimeout` on
client expiry and `LastAttemptError` carrying the selected attempt failure.
An implicit preparation can fail before execution. The caller cannot infer
that the server discarded a write from a timeout, lost response or drop.
When a successful request starts a pager, the caller receives the pager and
a later page error belongs to the stream. The stream can yield a row error
without any error from the original constructor.

[Error conditions](public_errors.json) are necessary conditions for each
concrete arm. They apply only to stages reached by this operation and are
intersected with its failure clause. Preserve the failing stage's payload.
The arm list is an upper bound, with no claim that each member is reachable
for each caller. Rust's non-exhaustive markers still apply. Errors such as
user conversion errors, serializer errors and boxed callback failures keep
their Rust result type. Iterator item failures and the typed page stream
carry their own errors. New concrete arms require review.

The [indexer](https://github.com/dkropachev/cpp-contracts/blob/41ef4f5d83b1a04c7452207bf217bd48d70bc2f4/cpp_contracts/scylla/public_api.py) expands these clauses into `specification.json`.
Find an entry and its compiler evidence with the same profile and root key.

```sh
cd build/check/public
jq '.profiles[] | .profile as $profile | .roots | to_entries[] |
    select(.value.name == "scylla::client::session::Session::query_unpaged") |
    {profile: $profile, root: .key, contract: .value}' specification.json
```

Each key identifies one definition in one build. Its unit identifies the
crate, target and activated features. The inventory also retains the edges,
signature, documentation, source positions and re-exports. Multiple aliases
of one operation share one contract. Non-callable aliases preserve identity.
A closure reachable behind an opaque result inherits its creating call's
obligations on every path. The stored `public_path` supplies one witness to
the dependency, without excluding other paths. Constructors preserve the
moved fields. Destructors have separate rules for each owned handle.

## How to interpret the guarantees

* Preconditions include Rust ownership, validity and declared lifetimes.
  Documented invalid inputs with defined outcomes remain in scope. The
  checks make no general panic-freedom claim.
* Safety applies to every finite observation, independently of progress.
  Each write set is a frame. Other observable state must be preserved.
  The state projections constrain the allowed changes, including effects
  already committed on an error. Each callback must honor its own contract.
  Concurrent operations can make their own independently allowed changes.
* Synchronous operations have no caller cancellation point inside the call.
  An unpolled future can lose its captured arguments through drop. A first
  poll can complete immediately. After suspension, cancellation releases
  caller ownership and yields no result. Admission closure is monotone,
  including across cancellation of shutdown. Polling a stream can suspend,
  deliver one item, or end. Drop abandons future delivery.
* Releasing an admission or queue permit and retiring a dispatched stream
  generation are separate obligations. A generation stays reserved until
  matching retirement or connection destruction. A worker stop signal
  can precede its join. A returned pager or connection transfers its own
  obligations to the new owner. The pager fetches its first page on the
  caller task. A continuation starts a worker whose abort handle moves
  into the receiver. Dropping the receiver aborts this worker without
  waiting for its exit. Shutdown still gates admission for each page.
* Connection setup draws a random session UUID after configuration
  validation and uses the configured timers. Random selection can also
  occur when choosing pooled connections, routing hints or policy seeds.
  Where exercised, these choices require an available random source and
  timer-based operations depend on clock and timer service.
* `progress_if` names sufficient environmental conditions for normal return
  or completion with an error. A serviced timeout can replace peer progress
  only within its timed region. No admission fairness, bounded orphan age,
  unconditional eventual polling, callback termination, finite retry budget
  or response deadline is inferred from a safety result.

## Reproduction

Use a clean driver commit, the verifier checkout at `contracts/verifier.rev`,
the pinned nightly and compiler components described in the
[experiment instructions](README.md). Prepare the lockfile once in a fresh
checkout. Use an unused output directory for each capture.

```sh
cp contracts/baseline.lock Cargo.lock
git apply contracts/experiment.patch
export CARGO_BUILD_JOBS=3 PYTHONPATH="$VERIFIER"
python3 "$ADAPTERS/test_public_api.py"
python3 "$ADAPTERS/public_api.py" capture build/check/public
python3 "$ADAPTERS/public_api.py" replay build/check/public
python3 "$ADAPTERS/public_api.py" capture --all-features build/check/public-all
```

Use repeated `--feature crate/name` and optional `--no-default-features` to
instantiate any other selected build. Each capture covers dev and release
for all four libraries. Unselected features, targets and profiles remain
explicit in `outside_selection`. Testing both extremes does not establish
equivalence across feature combinations.

Capture obtains fresh compiler records. Replay repeats the builds and
compares the complete inventory. The audit checks the binding, exposed error
arms, state frame, conditional progress and cross-field constraints. A
separate check follows local calls, function items and nested bodies
to a fixed point, including cycles. Recognized timer, clock, random,
task spawning, wake and DNS primitives must appear in the effect frame.
This conservative check cannot discover every effect behind external
or dynamic dispatch. A final comparison checks each instantiated clause
against its selected law. These checks establish catalogue coverage and detect inconsistent
instantiations. They do not decide arbitrary logical consistency of the
English clauses or prove implementation refinement.

In the pinned proof image with the mounts from
[contracts.yml](../.github/workflows/contracts.yml), run
`python3 "$ADAPTERS/public_api.py" prove /driver/build/check/public`
after capture. The workflow also runs this check on pull requests. Full
runs include clean replays and the all-feature capture. Inspect
`model/report.json` and the per-theorem logs.

[PublicApi.antt](PublicApi.antt) projects the operation to active work,
terminal caller outcome and count of outstanding attempts. Success and
failure payloads are opaque. Each `send` adds a reservation. Resolution or
retirement removes one. The positive results checked by both kernels cover
outcome stability over arbitrary finite suffixes, cancellation with
outstanding work, immediate failure with its original payload, and the
existence of a path retiring a finite remainder. The last theorem assumes
each needed retirement can be taken. It supplies no fairness or liveness
proof. Four mutations change outcome preservation, drop accounting, error
payload or retirement. Each must produce a type error in the intended
theorem. Model evidence remains separate from the driver result, which
stays `unproved`.

## Observable regression controls

```sh
cargo +1.98.1 test --locked -p scylla --test integration session::public_contracts
python3 "$ADAPTERS/public_mutations.py" build/check/public-mutations
```

The dry proxy exercises public operations over real local sockets without
a live database. The test compares an immediate invalid contact list, an
unpolled drop, a pending query dropped after peer receipt, a successful
write, a server failure and immediate rejection after shutdown. The mutation
runner builds a temporary copy and first requires the unmodified tests to
pass. It reverses the observed shutdown result, duplicates the write,
substitutes an incorrect error for an empty contact list, removes the
local keyspace store and injects an unexpected warning on ignored writes
in separate runs.
Each run must reach its expected assertion. A compiler failure or timeout is
insufficient. These traces test the selected observations only.
