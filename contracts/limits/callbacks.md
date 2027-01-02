# What a driver can promise about user code

The [boundary registry](../boundaries.toml) lists required public trait
items that can have downstream implementations. The verifier checks the
actual rustc declaration, signature, visibility and HIR identity and tracks
each local implementation by its compiler identity. A required method has
no default body to verify. Its entry records which local implementations
passed and which downstream behavior the caller has to assume. The same
rule applies to the request opcode supplied by an implementation.

Adding a new public slot requires checking the caller obligations and
listing the exact slot in the callback boundary. A wildcard does not cover
that review. As [issue #340](https://github.com/dkropachev/cpp-contracts/issues/340)
explains, each build sees only a finite set of implementations. A downstream
crate can add a policy, a new row type or a new derive expansion. Their
behavior and the scheduling of user futures remain outside the local proof.

[Issue #217](https://github.com/dkropachev/cpp-contracts/issues/217)
asks whether *every* implementation of a callback or policy returns,
preserves request invariants and permits completion. Safe Rust permits all
three of the following counterexamples.

* A callback can spin forever, wait on an unavailable resource or wait for
  another task on the same single-threaded executor. If the callback
  runs inside a poll, the enclosing timer cannot regain control.
* An observer can reenter the client while holding an application lock,
  forming a wait cycle. A policy can suppress a failure by returning
  `IgnoreWriteError` or grant a replay of a non-idempotent operation.
  Memory safety alone gives no application-level promise about those effects.
* Every call can return promptly while the sequence never ends. Choose
  `RetrySameTarget(None)` on every failure. With a single available target
  and immediately failing attempts, the [fiber loop](../../scylla/src/client/execution.rs)
  can repeat the same choice without advancing the plan. Disable the statement
  and profile timeouts and leave both `max_request_duration` and `max_retries`
  at `None`. The [checkpoint](../../scylla/src/utils/poll_budget.rs) yields
  after each burst of 32 iterations, but the next poll can resume the loop.

A universal positive claim already fails on the first example. A complete
decision procedure for arbitrary implementations is impossible in the usual
unbounded computation model too. A safe callback can simulate a given program
on a given input and return `DontRetry` precisely when that simulation halts.
A total, sound and complete termination checker would decide the halting
problem. This argument assumes unbounded simulated storage. Real exhaustion,
panic and abort give additional ways to lose a normal return. A verifier can
still prove individual cases or explicitly leave a case open.

## Contracts that compose

[Observer isolation and configuration](https://github.com/dkropachev/cpp-contracts/issues/181)
must identify the callback actually selected at each call site. The request
uses a statement retry override or falls back to the profile. The initial
history callback precedes the runner timer, attempt callbacks can run during
it, and final history callbacks can delay return after the timer has resolved.
The optional outer session timeout starts before admission. Neither timer
can interrupt a synchronous callback.

[Extension verification](https://github.com/dkropachev/cpp-contracts/issues/182)
can discharge each obligation for a checked implementation or require an
explicit contract from its provider.

| Obligation | What the caller can use |
| --- | --- |
| Construction, invocation, reset and drop terminate normally under stated resource and lock premises | Finite synchronous work for these steps. Quantitative bounds need separate cost and scheduling guarantees. |
| Effects respect the documented write set, lock order and reentrancy rules | A passive listener may record observations but must preserve request state and avoid wait cycles. State whether failure or panic is permitted and who contains it. |
| Every decision respects the selected consistency, idempotence, replay and error rules | The next attempt or final result has only the authorized effects. A lost reply can still leave server execution uncertain. |
| A finite attempt budget or a finite plan with a decreasing measure for same-target retries, including any reset | A retrying fiber eventually advances or stops if plan selection, callbacks and attempts resolve. |

The [runner guarantee](cooperative-deadlines.md) still needs its other premises.
Untimed completion requires progress of attempts and finite retry work.
Timed return permits unbounded retries across polls if each poll finishes
and timer service, wake delivery and scheduling progress. A checked retry
callback cannot establish these facts for another callback or for the whole
request. An absent contract leaves the corresponding claim open.

## Untimed requests with a retry limit

With [`ExecutionLimits::max_retries = Some(n)`](../../scylla/src/client/limits.rs),
one request admits at most `1 + n` attempts across its fibers. Connection
selection failures and retries after `UNPREPARED` consume this allowance.
Initial preparation is separate. Each page gets a fresh allowance.

When a query fails, the [runner](../../scylla/src/client/execution.rs)
consults the policy before checking whether it can start the next attempt.
A final `RetrySameTarget` still increments the [retry metric](../../scylla/src/observability/metrics.rs)
when enabled. If admission fails, the retrying fiber returns its last error.
Another admitted fiber can still succeed. This limit cannot guarantee that
any one callback or attempt finishes.

The [downstream test](../../scylla/tests/retry_callback.rs) calls
`Session::query_unpaged` without either driver timer. One local peer numbers
each query failure. A statement override always requests the same target and
changes consistency from `One` to `Two`. The test repeats the request with a
fresh retry session, then clears the override to use the profile's fallthrough
policy. It checks the last error against the peer's count on every request,
and checks consistency on the wire and in each invocation of the override.

| `max_retries` | Queries per request | Override calls per request | Cumulative retry metric, when enabled |
| --- | --- | --- | --- |
| `Some(0)` | 1, 1, 1 | 1, 1, 0 | 1, 2, 2 |
| `Some(2)` | 3, 3, 1 | 3, 3, 0 | 3, 6, 6 |

In five separate negative controls this test failed when the driver granted
one extra attempt, skipped the override, discarded the consistency change,
sent the original level despite reporting the change to the callback or
returned `IgnoreWriteError` from the fallthrough policy.

The [runner tests](../../scylla/src/network/connection/callback_tests.rs)
use the real request runner, profile selection, retry session and one target.
The attempt double immediately reports stream allocation failure. Fallthrough
propagates the first error. A blocking callback holds the poll for at least
10 ms despite a zero timeout. The always-retry policy survives 1 and 256
failures. The longer prefix yields every 32 attempts and resumes with the
same policy. Once the harness makes the next attempt pending, advancing
the clock ends the wait. The finite prefixes keep the
suite bounded. The repetition argument explains arbitrary extensions.

Run both checks with the [locked dependencies](../README.md).

```sh
cargo +stable test --locked -p scylla --lib callback_tests
RUSTFLAGS="--cfg scylla_unstable" cargo +stable test --locked --all-features -p scylla --test retry_callback
```

## What the verifier checks

The [fallthrough decision](../../scylla/src/policies/retry/fallthrough.rs)
returns `DontRetry`. A focused [generic verifier](../README.md#running-generic-source-linked-verification)
run at `5d33ddc0` selected the Scylla library with `--target 'fallthrough::'`.
Both dev and release MIR checks proved panic-free exits and separate progress
for `FallthroughRetrySession::decide_should_retry`. Its `ensures(true)` leaves
the result unconstrained. Substituting `IgnoreWriteError` passed the same
proof checks in both profiles. The mutation required rechecking two of seven
targets, above the 25% incremental budget for this small selection.

A stronger `ensures(result.tag == 2)` trial on the original dev build reported
an unsupported MIR rvalue for `RetryDecision::DontRetry`. The enum also has
variants carrying `Option<Consistency>`.

In a separate checkout the [generic verifier and macro at 7ad4e293](https://github.com/dkropachev/cpp-contracts/commit/7ad4e2938e5707d2eb3c08f50e412ab90b590400)
checked `ensures(result == variant(DontRetry))` on the production method.
The compiler supplied both the enum declaration and the actual return
assignment. Both kernels checked the original return in dev and release.
Changing only the implementation to `IgnoreWriteError` produced a
counterexample in block zero in each profile. The observed tag was 3
and the required tag was 2. Repeating the mutation and restoring the
source reproduced the respective reports byte for byte.

The regular check still uses the original annotation. The stronger
check needs updated verifier and macro pins and fresh compiler identities.
It starts after dispatch to this implementation. Behavior of arbitrary
trait objects, third-party code and the executor remains open.

## Proxy notifications

The [proxy workers](../../scylla-proxy/src/proxy.rs) select the first
matching rule under a mutex. A stateful condition must consume a match
exactly once. Snapshot the selected action before releasing the lock.
The snapshot determines what happens to this frame even if a feedback
receiver immediately replaces the rule. Sending feedback or logging a
match can invoke an observer synchronously. Release the rules lock before
either operation. A control connection's event receiver can likewise
wake in the middle of a send. Publish events outside the registration
lock and prune a failed sender only if the same channel is still registered.

The [registry](../boundaries.toml) and [proxy declarations](../../scylla-proxy/src/lib.rs)
record the following candidate premises under
[driver #119](https://github.com/dkropachev/scylla-rust-driver/issues/119).
Versions refer to the [locked inputs](../baseline.lock). Each version
still requires the exact compiler-selected provider and independent review.

| Provider | What the caller needs |
| --- | --- |
| Tokio 1.55.0 | Successful sends transfer ownership to the queue. A failed send returns the item. A receiver can wake immediately. Dropping the receiver releases its queued frames. |
| bytes 1.12.2 | Every frame view retains the body owner. The final release drops it once. The owner's destructor must finish without unwinding. |
| tracing 0.1.45 and tracing-core 0.1.37 | Dispatch can invoke application code synchronously. The subscriber must return without unwinding or waiting for the current operation to finish. |
| futures-util 0.3.34 | Polling and dropping the joined actions must preserve registrations, release captures and observe cancellation. |
| either 1.19.0, rand 0.9.5 and thiserror 2.0.24 | Preserve the selected branch, respect checked random ranges and keep the original error source, respectively. |
| scylla-cql 3.0.0 and scylla-cql-core 1.10.0 | Resolve request decoding, frame encoding and error conversion against the workspace implementations. |

On the original implementation both feedback workers can invoke a wake
under the rules lock. Event injection can do the same under the registration
lock. A reentrant observer can then wait on the very operation that invoked
it. Test this with a nonblocking lock attempt inside the wake. The
[ownership test](../../scylla-proxy/src/proxy/callback_tests.rs) checks
the last body release across delivery, queued cancellation and failed sends.
These observations leave arbitrary callback behavior and external provider
internals open.

To check the declaration coverage, remove just the Tokio declaration from
the proxy in an isolated checkout and repeat the [package checks](trust.md#which-caller-can-use-a-provider-proof).
Each worker must report the undeclared send. Restore the declaration and
remove its registry entry separately. The verifier must reject the missing
boundary. Restore both and replay with a clean and warm proof cache.
