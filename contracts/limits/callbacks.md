# What a driver can promise about user code

Set the [verifier environment](../README.md#running-generic-source-linked-verification) before running the commands below.

The boundary registry lists the public required trait items that can have
downstream implementations. For each compilation the verifier checks the
actual rustc declaration, signature, visibility and HIR identity and tracks
each local implementation by its compiler identity. A required method has
no default body to verify. Its entry records which local implementations
passed and which downstream behavior the caller has to assume. The same
rule applies to the request opcode supplied by an implementation.

Adding a new public slot requires checking the caller obligations and
listing the exact slot in the callback boundary. A wildcard does not cover
that review. The premise leaves downstream code, caller-defined types and
the scheduling of user futures outside the local proof.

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
  can repeat the same choice without advancing the plan. The
  [cooperative checkpoint](../../scylla/src/client/execution.rs) lets the timeout run after a
  bounded burst of decisions. An untimed request can continue indefinitely.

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
history callback precedes the timer, attempt callbacks can run during it,
and final history callbacks can delay return after the timer has resolved.

[Extension verification](https://github.com/dkropachev/cpp-contracts/issues/182)
can discharge each obligation for a checked implementation or require an
explicit contract from its provider.

| Obligation | What the caller can use |
| --- | --- |
| Construction, invocation, reset and drop terminate normally under stated resource and lock premises | Finite synchronous work for these steps. Quantitative bounds need separate cost and scheduling guarantees. |
| Effects respect the documented write set, lock order and reentrancy rules | A passive listener may record observations but must preserve request state and avoid wait cycles. State whether failure or panic is permitted and who contains it. |
| Every decision respects the selected consistency, idempotence, replay and error rules | The next attempt or final result has only the authorized effects. A lost reply can still leave server execution uncertain. |
| A finite plan and a well-founded measure for same-target retries, including any reset | A retrying fiber eventually advances or stops if attempts resolve. For instance, order remaining targets first and remaining retries for the current target second. |

The [runner guarantee](cooperative-deadlines.md) still needs its other premises.
Untimed completion requires progress of attempts and finite retry work.
Timed return permits unbounded retries across polls if each poll finishes
and timer service, wake delivery and scheduling progress. A checked retry
callback cannot establish these facts for another callback or for the whole
request. An absent contract leaves the corresponding claim open.

The driver can independently count attempts, reject decisions outside a
configured policy, or yield between attempts. A budget check before dispatch
cannot interrupt an invocation already in progress. A restricted policy
language with bounded iteration, a proof tied to the loaded implementation,
or an isolated worker with independently serviced cancellation and resource
limits can move this boundary. Isolation can bound the caller's wait under
service assumptions. It still needs a protocol for outstanding effects and
recovery if a worker dies.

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

## Checked callback and negative controls

The production [fallthrough decision](../../scylla/src/policies/retry/fallthrough.rs)
returns `DontRetry` for every `RequestInfo`. The [adapter](https://github.com/dkropachev/cpp-contracts/blob/41ef4f5d83b1a04c7452207bf217bd48d70bc2f4/cpp_contracts/scylla/callbacks.py)
selects that implementation in the ordinary dev build and compares its
source slice with the compiler fingerprint and the complete supported
expression. Its MIR must assign only the fieldless decision to the return
place and immediately return. There are no calls or backedges. The adapter
rejects a substituted `IgnoreWriteError` and a self-loop separately.

Both AnTT kernels check the resulting assignment and return against a
single observable return, with no progress premise for this method. This
result trusts rustc, extraction and the adapter. It starts after dispatch
to this implementation. It excludes session allocation, arbitrary trait
objects, the surrounding runner and executable preservation.

The [runner checks](https://github.com/dkropachev/cpp-contracts/blob/41ef4f5d83b1a04c7452207bf217bd48d70bc2f4/cpp_contracts/scylla/async_evidence.py) replay two separate withdrawals of
assumptions. Dropping `cooperative` permits a repeating `non-yielding-poll`
even with a timer. Dropping `plan` admits `unbounded-retries` without a
timer. In both cases the remaining fairness premises admit a reachable
execution that never returns. These are model counterexamples to stronger
claims. They do not attribute a stall to the fallthrough implementation.

The [Rust tests](../../scylla/src/network/connection/callback_tests.rs)
use the real request runner, profile selection, retry session and one target.
The attempt double immediately reports stream allocation failure. Fallthrough
propagates the first error. A blocking callback holds the poll for at least
10 ms despite a zero timeout. The always-retry policy survives 1 and 256
failures. The longer prefix yields every 32 attempts and resumes with the
same policy. Once the harness makes the next attempt pending, advancing
the clock ends the wait. The finite prefixes keep the
suite bounded. The repetition argument explains arbitrary extensions.

From a clean experiment checkout with the [pinned dependencies and proof
image](../README.md), run the following commands in their respective
environments.

```sh
cargo +stable test --locked -p scylla --lib callback_tests
python3 "$ADAPTERS/check.py" /driver/build/check --verifier /workspace
```

Inspect `summary.json` under `callback` and the source identities, transfer
and kernel logs in `fallthrough/`. The timed and untimed omission traces
are in `async/timeout/{timeout,untimed}/report.json`.
