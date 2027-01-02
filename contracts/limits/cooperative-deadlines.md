# What a request deadline can guarantee

[Issue #212](https://github.com/dkropachev/cpp-contracts/issues/212) asks
whether a request timeout of duration `D` makes the public future return
within `D` of its first poll. **No.** Even a live task on an otherwise idle
executor with a perfect clock can exceed that duration.

## An execution that exceeds any proposed bound

Take an unpaged request with one available connection. The
[runner](../../scylla/src/client/execution.rs) starts its Tokio timeout and
polls the attempt. Inside that poll, a synchronous
[history listener](../../scylla/src/observability/history.rs) can spend
`H` in `log_attempt_start`. Choose any finite `H` larger than both `D` and
the proposed return bound. The caller cannot observe a result during that
callback. The clock can pass the deadline and another thread can wake the
caller, but the same future cannot be polled again while its poll is active.
Making the callback finite preserves eventual cooperation. Letting it loop
forever removes even that premise.

There are delays on both sides of the timer. [Session](../../scylla/src/client/session.rs)
admits the request and constructs a plan before the runner. The runner calls
`log_request_start` before arming the timer. On expiry it drops the pending
attempt and runs the final history callback before returning the error.
On success the session may still need to process a keyspace or schema change.
A bound on one attempt alone leaves all of these intervals open.

## The conditional result

The [timed runner proof](../../scylla/src/client/execution.rs) for
[#145](https://github.com/dkropachev/cpp-contracts/issues/145) covers the
selected unpaged runner. Assume a live caller, normal execution, finite polls and cleanup,
a representable deadline reached by the clock, eventual timer service and
wake delivery through registration races, and fair scheduling including
eventual access to the timer despite cooperative budget limits.

If the child stays pending, each poll eventually gives the timeout a chance
to inspect its timer. Once due, the timer either reports expiry in the
current poll or gets serviced and makes the task runnable. Fair service
then gives the task a poll that observes expiry. The runner returns
`RequestTimeout(D)` after cleanup, even for a silent peer. If the child
becomes ready first, Tokio checks it before the timer on that poll. A
success or request error can therefore win even at or after the deadline.
This argument also requires the initial work to reach the timer. Public
completion additionally requires all subsequent processing to finish.

The [transfer](https://github.com/dkropachev/cpp-contracts/blob/41ef4f5d83b1a04c7452207bf217bd48d70bc2f4/cpp_contracts/scylla/timeout_refinement.py) checks progress with the listed
premises and retains repeating traces when premises are removed. The
[cooperative polling work in #163](https://github.com/dkropachev/cpp-contracts/issues/163)
can bound driver work per poll. Converting work into elapsed time also
requires limits on execution speed, preemption, callbacks and contention.

## How to obtain a numeric bound

For one invocation of this timed runner, suppose the deployment provides
the following upper bounds in elapsed wall time.

| Term | Required bound |
| --- | --- |
| A | Time from the first public poll to timer creation, including admission, serialization, routing and initial callbacks |
| E | Maximum lateness of the deadline relative to `D` from clock drift and timer rounding |
| P | Time in a single active wrapper poll through the child and timer checks, including synchronous work and preemption |
| W | Time from a due timer with a pending wrapper to service and wake delivery, including deferred registration and registration races |
| S | Total delay to start the decisive poll after wake, including scheduling, budget replenishment and any intervening unsuccessful polls |
| C | Time from the decision to public return, including drops, lock acquisition, observers, subsequent awaits and result processing |

A conservative bound is **A + D + E + 2P + W + S + C**. One poll can span
the deadline and take at most P to finish its checks. If the wrapper
is pending then, or was already pending at the deadline, allow W for
service and S for scheduling followed by a final poll of at most P.
Cleanup and postprocessing add C. Earlier completion skips
some terms. Multiple invocations or pages need their own aggregate bounds.
Eventual fairness alone supplies no numeric value for S. For example, a
scheduler may delay a runnable task for any finite interval and still be fair.

A hard public deadline would require a real-time scheduling and resource
contract covering all these terms, bounded admission and cleanup, and
enough budget left for work after timer expiry. Preemption or a watchdog
with an independent clock and reserved capacity can bound a separate
notification under its own service guarantees. That notification cannot
by itself complete the caller's stack, retire a stream or establish
whether the server applied a request.

## Replay the witnesses

Use the [locked dependencies](../README.md#running-generic-source-linked-verification)
and run `cargo +stable test --locked -p scylla --lib deadline_tests`.
The [runner tests](../../scylla/src/network/connection/deadline_tests.rs)
use an in-memory connection. The [additional cases](../../scylla/src/network/connection/deadline_tests/cooperative.rs)
inject attempt work and control polling. They require no server.

| Case | Observation |
| --- | --- |
| Single overlong poll | With a 1 ms timeout, the supplied attempt blocks for at least 10 ms and succeeds in that same poll. |
| Ready response at expiry | The in-memory reader publishes a result at 10 s. The next poll returns success. |
| Delayed repoll | With a pending response and a 10 s timeout, polling at 10 s or 1,010 s returns the same error carrying 10 s. |
| Delayed cleanup | With the Tokio clock paused at expiry, dropping the pending attempt takes at least 10 ms on the real monotonic clock before the timeout error returns. |

The paused clock controls event order. The blocking witnesses assert only
lower bounds. These tests demonstrate specific schedules. The parameterized
callback argument rules out a universal wall-clock bound.

## Additional attempts at the deadline

[Driver issue #113](https://github.com/dkropachev/scylla-rust-driver/issues/113)
distinguishes finishing an existing attempt from admitting another one.
Use the statement timeout when present, otherwise the profile timeout.
Keep the initial poll and allow a ready response to win at expiry. A retry
or speculative attempt needs time remaining at the point of admission.
The [session-wide duration limit](../../docs/source/statements/timeouts.md)
is a separate outer timer.

To reproduce the failure on the contracts commit, run the
[connection fixture](../../scylla/src/network/connection/deadline_tests/consistency.rs)
with a paused clock, one pending idempotent write and a ten-second timeout.
Withhold polling until ten seconds. Either deliver a retryable
`BATCH_LOG` timeout or leave the write pending with speculation due at
five seconds. In both runs the caller observes `RequestTimeout` and the
writer queue contains a second query. The follow-up admission checks must
leave that queue empty. A timeout cannot recall the original query or
establish what the server persisted.

The same fixture overlaps two attempts under the
[downgrading policy](../../docs/source/retry-policy/downgrading-consistency.md).
Two replies to an `UNLOGGED_BATCH` write at `ALL` permit the original
fiber to retry at `TWO`. The speculative fiber must still start at `ALL`
and may retry a `BATCH_LOG` timeout once at `ALL`. The checks inspect
serialized query bodies for both the regular and serial levels. They
also reject either extra attempt on a non-idempotent write.

The [retry input constructor](../../scylla/src/policies/retry/retry_policy.rs)
has a separate postcondition for preserving the failed attempt's error,
idempotence flag and current consistency. It is available with
`scylla_unstable` and `unstable-python-rs`. The runner constructs this
value directly. The constructor contract does not prove the runner's
dispatch, session isolation or timing behavior. A candidate postcondition
on `RequestExecutionParams::new_for_session_apis` for forwarding
`statement_config.is_idempotent` remains unsupported by the pinned
verifier, which rejects the projected input. The wire checks provide
regression evidence for specific schedules. A source proof of admission
across the timer, scheduler and policy callbacks remains open.
