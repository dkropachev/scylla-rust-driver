# Speculative execution progress

Set the [verifier environment](README.md#individual-proof-adapters) before running the commands below.

The claim concerns a live, uncancelled invocation of
`policies::speculative_execution::execute` from its first poll to its
`Ready` return. A panic, abort or cancellation ends the normal execution
scope. The separate frame check also considers unwind and cancellation.
A return may be an error. There is no uniform bound on elapsed time.

## From Rust to the proof

`speculation_refinement.py` is the trusted, driver-specific translation.
It selects the ordinary dev-profile Rust units and the sole coroutine of
`execute`. It checks the paths with promoted argument origins, relates them
to the lowered Ready continuations, and checks the operands, saved slots
and fresh Pin on each return to the selection loop. The frame relation
checks repeated suspension, resumption and destruction. The selector keeps
loans of the same task set and timer. The adapter checks both nested
pollers, their capture order, fuse checks, context, result tags and the
outer closure's iterator backedge with both values of `any_polled`.

The two pollers form a permutation. A poller either skips a terminated
future or polls it once. Ready immediately returns the tagged result.
Pending sets `any_polled`. With at least one live branch the all-terminated
panic is unreachable. The argument permits either Ready result to win a
tie. It needs no fair random choice.

The adapter recognizes the debit and boxed-error writes by their MIR
effects. It restricts the two immutable error classifiers to the reviewed
source digests of their finite matches. Either boolean answer is allowed
for termination. The final mapper moves the payload out of its box.
Compiler selection, lowering, the correspondence checks and this translation
to the following `Step` constructors are trusted. AnTT checks the resulting
relation and the temporal argument. Machine code is outside the claim.

| MIR continuation | Change at the next selection or return | Constructors |
| --- | --- | --- |
| Initial policy call and free launch | One active task and an armed timer, including for zero retries | start |
| Timer with a positive reservation | Debit once, push once, install a new fused timer | retry, finalRetry |
| Timer with no retries | Leave the fuse spent until return | fuse |
| Ignored result | Remove one attempt and store the error | ignore, remove, finish |
| Exhausted plan | Remove one attempt, clear the budget and drain any others | exhaust, drain, empty, last |
| Non-ignored result | Return it and drop the task set, cancelling the losers | answer, win |
| Pending or scheduling delay | Preserve the counters and timer | idle, busy, active, stutter |

`funded r a` has `r + 1` retries, `a` attempts and an armed timer.
`draining a b` has zero retries, `a + 1` attempts and timer bit `b`.
Consequently, an empty set always has an armed timer with a retry
available. A spent timer always has an outstanding task and cannot fire
again. The rank is twice the retries plus the attempts plus the armed bit.
Only `stopped` has rank zero. Every Ready continuation returns or strictly
decreases this natural number, including the single firing at zero retries.

The finite transfer proves repeated arrival at a Ready continuation or a
terminal state. The generated `termination.antt` includes that transfer and
the induction in `Speculation.antt`. It checks the correspondence of the
selection predicate with productive actions edge by edge. The theorem
`progress.speculation` uses `conclusion0` to cross arbitrarily many
stuttering ticks before lowering the bound. The finite graph alone forgets
the counters and admits infinite productive loops. The induction excludes
them for every finite budget.

## External contracts and counterexamples

- FuturesUnordered starts empty. Push adds one task. SelectNextSome
  removes exactly one member on Ready and preserves the set on Pending.
  Empty and termination tests are sound. Dropping the set cancels losers.
- An armed Tokio Sleep eventually becomes ready. Fuse spends it on Ready.
  Only replacement with a fresh fused Sleep arms it again.
- A continuously active set eventually offers a deliverable attempt.
  When the set is empty only the clock can provide progress.
- Pending registers or replaces a waker without losing racing resolution.
  A ready library future invokes it. Wake delivery and executor fairness
  have distinct justice sets. A spurious poll can stutter or observe Ready.
- Pin, Instrument, PollFn, Poll::map, Box, Option, shuffle and iteration
  have their ordinary forwarding and payload semantics. Policy, generator,
  instrumentation, allocation, individual polls and destructors terminate
  normally. Attempt completion includes any lower-level request progress
  needed by the generator.

The output contains a violating lasso for each omitted justice set. Two
kernel-checked examples also carry concrete prefixes and counter states.
With one retry, ignoring the only result leaves no tasks and a frozen clock.
With zero retries, the timer fires once and leaves a permanently pending
task. Each suffix satisfies the other justice conditions. Altered driver
bindings fail during correspondence instead.

## Replay

In the pinned proof environment with the verifier on `PYTHONPATH`, run
the following against a fresh ordinary scylla inventory or full bundle.

```sh
python3 "$ADAPTERS/test_speculation_refinement.py" inventory.json \
    --lock /workspace/environment/toolchain.lock.json --kernels /tmp/speculation
cargo test --locked -p scylla --lib policies::speculative_execution::tests
```

Use a fresh kernel output directory. The combined receipt is
`speculation.json`. The `frame`, `selection` and `rank` subdirectories hold
the individual projects and kernel logs. Omitting `--kernels` only checks
the plan, counterexamples and source mutations.
