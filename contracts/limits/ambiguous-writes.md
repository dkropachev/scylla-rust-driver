# A lost reply leaves the write outcome unknown

[Issue 214](https://github.com/dkropachev/cpp-contracts/issues/214) sets a
boundary for [retry decisions](https://github.com/dkropachev/cpp-contracts/issues/175).
A client using retries alone cannot guarantee exactly one execution of a
non-idempotent write after an ambiguous transport failure.

## Two histories, one observation

Start with a counter at zero. The client submits the same increment in both
histories. Assume the server applies each delivered request once, has no
deduplication key and offers no separate operation-status lookup.

| History | Hidden server events | Client observation | Value if the client stops | Value after one successful retry |
| --- | --- | --- | ---: | ---: |
| A | The connection fails before the server receives the request. | EOF before the response header | 0 | 1 |
| B | The server increments the counter, then the reply is lost. | EOF before the response header | 1 | 2 |

The client can have identical local state, timing and received bytes at the
decision point. Fix any random choices and let all later attempts succeed.
If the client ever retries, B applies at least two increments. If it never
retries, A applies none. Waiting indefinitely also fails to guarantee one
execution in A. Randomizing the decision cannot make it correct in both
histories for every run.

The same pair works if the transport stays silent until the client timer
expires. In B the counter is already one when the caller receives
`RequestTimeout`. A rule that infers rollback from expiry is therefore false.

## What callers can rely on

* Treat a broken connection after submission or client timeout as **outcome
  unknown** unless independent evidence resolves it. The existing errors
  report what the driver observed. Neither error says whether the server
  applied the change. Preserve that uncertainty in any application-level
  retry or reconciliation decision.
* For a broken connection at ordinary non-serial consistency, the
  [default policy](../../scylla/src/policies/retry/default.rs) declines a
  retry unless the caller declares the operation idempotent. With that
  declaration it selects the next target at unchanged consistency.
  The [runner](../../scylla/src/client/execution.rs) can send another
  attempt if the plan and deadline allow. The enclosing client timer can
  instead end the whole request. A server-reported write timeout follows
  separate policy rules.
* Only declare idempotence when replay preserves all relevant effects.
  In the witness, assigning a fixed value of seven twice leaves seven.
  The model observes just that value and assumes no intervening writes,
  expiry or other side effects. It counts applications separately. A
  successful retry can mean one or two applications even in this example.
  Misdeclaring an increment as idempotent produces the duplicate in B.

These statements concern the default policy with speculation disabled
and a correct classification of the failure. Custom policies, overlapping
attempts and caller resubmissions need separate accounting. The
[retry proofs](../README.md#retry-limits-and-timeout-eligibility),
[dispatch checks](https://github.com/dkropachev/cpp-contracts/blob/0030f3ba3d1d36a563bccb6350668dab47be6418/cpp_contracts/scylla/decisions.py) and [deadline argument](../TIMEOUT.md)
establish driver properties within their respective assumptions. Server
execution remains outside their observation boundary.

## A stronger server contract

A client could persist a unique operation ID before sending and reuse it
across retries and restarts. All eligible coordinators would need to agree
on a durable record binding the ID to the request and its outcome. The
server must atomically commit the effect and this record, serialize racing
duplicates, reject conflicting payloads and recover the stored result
after failure. Keep the record for the full retry and delayed-delivery
window, or reject expired IDs safely. Otherwise a late duplicate can
apply again.

Such a protocol can provide at most one committed effect per ID. Exactly
one effect for an accepted, valid operation also needs eventual delivery
and successful processing. Learning the result needs available recovery
and eventual communication. Internal attempts may still execute multiple
times. The current witness assumes no such protocol extension.

## Reproduce the witness

Run from a clean experiment checkout with the pinned dependency resolution.

```sh
cp contracts/baseline.lock Cargo.lock
git apply contracts/experiment.patch
cargo +stable test --locked -p scylla --lib deadline_tests::ambiguous_writes
```

The [three tests](../../scylla/src/network/connection/deadline_tests/ambiguous_writes.rs)
use the [request fixture](../../scylla/src/network/connection/deadline_tests.rs),
two connections and paused Tokio time. A simulated peer reads the CQL
statement from each delivered frame. The fixture injects the same EOF
through `fail_all` or advances the clock to the same deadline. The real
request runner, default retry policy, serialization and response futures
determine the result. Each pair checks equal initial frames and caller
outcomes against independently observed peer state. The test models
delivery and mutation at the queue boundary. It requires no live database
and makes no claim about a particular server implementation.
