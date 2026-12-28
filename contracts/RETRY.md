# Finite retry execution

The ordinary verification job writes separate results for the
[AnTT model](Retry.antt) in `retry/model/report.json` and the
[compiler checks](https://github.com/dkropachev/cpp-contracts/blob/0030f3ba3d1d36a563bccb6350668dab47be6418/cpp_contracts/scylla/retry_accounting.py) in `retry/binding.json`. The
model imports the exact state and transition definitions from
[Speculation.antt](Speculation.antt). Both kernels replay the positive
theorems and the negative witnesses. A model receipt alone leaves Rust
correspondence open.

## Counting work

Let P bound the number of successful iterator advances across **all**
fibers of one request. Let R bound the number of `RetrySameTarget`
decisions per session over its whole lifetime. S is the speculative
policy's sampled `max_retry_count`. A plain request has S = 0.

* Each successful advance, including the first, buys one entry into
  the charge await. A failed connection selection and `RetryNextTarget`
  must both advance the iterator before reaching another entry.
  An exhausted plan buys no further attempts.
* `RetrySameTarget` buys one entry from the session's remaining R.
  The driver creates the session lazily and keeps it across all targets
  and polls of the fiber. A cooperative yield resumes the existing
  charge. It never restores a policy allowance.
* `attempts` proves that remaining plan and policy credits plus entries
  equal the starting credits on every fiber prefix. Count a charge that
  is still Pending even when cancellation prevents an actual send.
  A prefix of one fiber has at most P + R entries.
* `accounting` starts with one original future. Every further launch
  spends exactly one speculative retry and rearms the timer. At zero a
  final firing spends the fuse. Exhaustion can discard unused credit.
  At each prefix, launches plus remaining credit are at most S + 1,
  firings plus the armed bit are at most launches, and live members
  plus joins plus cancellations equal launches. At either return or
  caller drop the live count is zero. Dropping before the first poll
  creates no children.
* `request_bound` sums the prefixes, including empty prefixes for
  unpolled children. The mutex serializes consumption of one shared plan,
  so the sum of plan debits is at most P. The proof budgets R for each
  of at most S + 1 launches. This gives **P + (S + 1) R** charge entries
  across the whole request. Arithmetic is over natural numbers.

The compiler inventory has no effects graph for the two built-in
`new_session` casts checked here. The adapter checks each complete
factory body against its resolved dependencies. For the default policy
it also checks the constructor identity and all three initial flags.
For fallthrough it checks the fieldless session and its unconditional
`DontRetry` return. These bindings assume ordinary Rust trait dispatch
and `Box::new` semantics.

For the default policy, the existing decision adapter and `take_retry`
source contract give R = 2. Each same-target decision spends one unused
read or write timeout flag. Repeated next-target decisions still need
plan entries. [Downgrading](CONSISTENCY.md) has R = 1 because every
same-target route consumes the single shared allowance. Fallthrough
has R = 0. The generic retry trait imposes
no finite R. An always-retry policy may run indefinitely on one target,
even if each poll yields according to the [poll bound](POLL_WORK.md).
An iterator that produces infinitely many targets also violates the
premises. These policy bounds are independent of the [optional session
limit](EXECUTION_LIMITS.md). With the limit enabled, a completed checkpoint
can also lead to denial. A fiber then returns its last error or `None`
when it has no prior attempt. It sends nothing on that branch.

## Service and results

`fiber` proves termination by induction on remaining plan plus same-target
credits. Its service premise covers the finite segment up to return or
the next debit. The executor must keep polling live children and deliver
their wakes, including the checkpoint wake. Connection selection and
each attempt must resolve. Calls including policy decisions, iterator
operations, locks, instrumentation, allocation and destructors must
finish normally. This gives a source of resolving children for the
[selection proof](speculation_refinement.md), subject also to its clock,
wake, scheduler and stream delivery premises. The result gives no
elapsed-time bound. Cancellation needs no future response from a loser.

A fiber returns the most recently recorded connection or attempt error
on exhaustion or `DontRetry`. A never-started plan returns `None`.
`IgnoreWriteError` completes as a success. The selector takes one ready
branch even on a tie. Either a timer or a ready child can be observed
first, and either of two successes may win. A non-ignorable result wins
immediately. `None` closes the launch budget and leaves existing children
to drain. The last **selected** ignorable error survives a drain. Otherwise
the drained result is `EmptyPlan`.

The source adapter checks normal rust-dev MIR. It matches promoted enum
tags with lowered control flow, both tracing routes, saved receivers,
session initialization, and each path from entry, plan advance, charge
and resumed polls. It reuses the selector and reservation checks and
requires the owned set to drop on every terminal branch and cancellation.
The ordinary job separately checks the wrapper and nested drop chain.
Reviewed source fingerprints restrict unsupported changes to these
bodies. Rust lowering, callback behavior and library operations remain
trusted. In particular, joining here means removing one delivered
future from `FuturesUnordered`. Dropping the set destroys each remaining
future once. No child task is detached. Cancelling a local future
cannot undo remote writes or release all transport resources immediately.
