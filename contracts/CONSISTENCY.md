# Consistency and retries

Set the [verifier environment](README.md#individual-proof-adapters) before running the commands below.

[Issue 175](https://github.com/dkropachev/cpp-contracts/issues/175) covers the
driver's choice of each attempt, from the supplied statement settings and
resolved profile to the parameters passed to the CQL request builder.
It assumes the reported success or error is classified correctly.

## Selection and state

The statement's execution profile handle overrides the session handle.
The driver reads the chosen profile and uses the statement's regular
consistency and retry policy when set. Otherwise it takes each from that
profile. The statement supplies the idempotence declaration. A false
declaration means the driver has no assurance that replay is safe.

Serial consistency has three settings. An unset override inherits the
profile. Setting a level selects it. Setting `None` explicitly disables
the phase, even when the profile supplies a level. This optional setting
does not trigger the serial guard in the table below. That guard tests
the **regular** consistency of the failed attempt for `Serial` or
`LocalSerial`.

Only a declared idempotent request with the metrics context and a
configured speculative policy enters the speculative executor. Other
requests enter a single fiber directly.

Each fiber starts at the selected regular consistency with an empty
retry session slot. On an attempt error it lazily obtains its own
session and passes the error, the statement's idempotence flag and the
**current** regular consistency. A retry with `Some(level)` replaces
that consistency. A retry with `None` keeps the last value, including
any earlier replacement. Neither decision changes the serial phase.
The plan and its routing inputs retain the original levels. A changed
level may invalidate the load balancer's assumptions.

* **Same** reuses the current plan target. Connection selection runs again.
* **Next** consumes another entry from the shared plan. Connection selection
  failure also advances, without consulting the policy or changing either level.
  A plan entry need not identify a different host.
* **Stop** propagates the saved failure from the fiber. An empty plan, an
  exhausted plan, another speculative winner, cancellation, a deadline or
  a [session limit](EXECUTION_LIMITS.md) can prevent another send.
* **Ignore** returns `IgnoredWriteError` as success. The session exposes
  an empty result. A pager finishes with an empty first page or stops
  fetching remaining pages. Ignore provides no evidence of persistence.

## Built-in decision table

Fallthrough always stops. At regular `Serial` or `LocalSerial`, default
always stops. Downgrading selects Next only on Unavailable in that case,
without spending its allowance. The table covers other regular levels.

| Failure | Default | Downgrading |
| --- | --- | --- |
| Stream allocation failed, node bootstrapping | Next | Next |
| Broken connection, Overloaded, ServerError, TruncateError | Next if declared idempotent | Next if declared idempotent |
| Unavailable | Next once | Reduce by alive count |
| ReadTimeout, received fewer than required | Stop | Reduce by received count |
| ReadTimeout, sufficient replies without data | Same once | Same |
| WriteTimeout, BatchLog | Same once if declared idempotent | Same if declared idempotent |
| WriteTimeout, Simple or Batch, at least one acknowledgement | Stop | Ignore if declared idempotent |
| WriteTimeout, UnloggedBatch | Stop | Reduce by received count if declared idempotent |
| All other cases and failed conditions | Stop | Stop |

Default keeps independent Unavailable, read and write allowances.
Downgrading shares **one** allowance across nonserial Unavailable,
short reads, sufficient reads without data, and **every** idempotent
WriteTimeout. It spends that allowance even when the write type or the
reported count ultimately produces Stop. A spent allowance prevents
all those decisions until reset. The first two rows never spend it.
New sessions and explicit resets clear all flags.

Reduce means Same with Three for a count of at least three, Two for
two and One for one. With a nonpositive count, EachQuorum selects One
because the report need not cover other datacenters. Other levels stop.
These rules apply even to inconsistent signed reports. No monotonic
ordering between consistency levels is assumed.

The [finite accounting proof](RETRY.md) uses a same-target bound per
session of two for default, one for downgrading and zero for fallthrough.
A [custom policy](limits/callbacks.md) must specify its own bound or rely
on an enabled attempt limit. Its provider must justify construction,
return, reset, destruction, isolation, any replacement level, every replay
and any ignored error. The runner follows the returned decision even if
the provider falsely assumes a write is idempotent.

A timeout or a lost reply after submission can hide a completed write.
Even one successful retry can then mean two applications. Under a true
idempotence assumption repeated applications have the same modeled effect
as one, given no intervening changes. See the
[counterexample and server assumptions](limits/ambiguous-writes.md).

## Proof and replay

Run the [ordinary source job](README.md) in the pinned proof environment.

```sh
python3 "$ADAPTERS/check.py" /driver/build/check --verifier /workspace
```

* [Default dispatch](https://github.com/dkropachev/cpp-contracts/blob/41ef4f5d83b1a04c7452207bf217bd48d70bc2f4/cpp_contracts/scylla/decisions.py), [downgrade dispatch](https://github.com/dkropachev/cpp-contracts/blob/41ef4f5d83b1a04c7452207bf217bd48d70bc2f4/cpp_contracts/scylla/downgrade.py)
  and [fallthrough](https://github.com/dkropachev/cpp-contracts/blob/41ef4f5d83b1a04c7452207bf217bd48d70bc2f4/cpp_contracts/scylla/callbacks.py) check the compiler's normal paths.
  The scalar suites `retry`, `consistency` and `downgrade` separately
  check signed thresholds, serial tags, flags and allowance consumption.
  CI requires agreement between production definitions in the ordinary
  and mutation builds.
* [Attempt inputs](https://github.com/dkropachev/cpp-contracts/blob/41ef4f5d83b1a04c7452207bf217bd48d70bc2f4/cpp_contracts/scylla/attempt_consistency.py) checks statement setters and
  bound statement forwarding, profile fallback, both tracing expansions,
  the failed attempt's payload, saved state across Pending, decision
  payloads, ignored outcomes and the query, execute and batch structures
  handed to serialization.
* [Automatic paging](https://github.com/dkropachev/cpp-contracts/blob/41ef4f5d83b1a04c7452207bf217bd48d70bc2f4/cpp_contracts/scylla/page_consistency.py) checks the pager snapshot and
  the direct and prepared callbacks for both the eager first page and the
  background worker. Result processing can update the continuation and
  preferred coordinator. Each new page starts from the original snapshot
  with a fresh retry context and plan. It does not inherit a downgrade.
  The receipt binds the same runner and page methods as the session limits.
* Both kernels replay [Attempts.antt](Attempts.antt) with one guard row per
  observed downgrade path. A reduction counts as a possible Same even
  when the helper instead returns Stop. The prefix theorem covers arbitrary
  histories and page boundaries. Separate theorems prove the uncertainty
  and idempotent-effect results. The generated model and its receipts are
  in `attempts/model/`. The source checks and
  [mutations](https://github.com/dkropachev/cpp-contracts/blob/41ef4f5d83b1a04c7452207bf217bd48d70bc2f4/cpp_contracts/scylla/test_attempt_consistency.py) are in `attempts/binding.json`.
  A model receipt alone leaves source correspondence open.

The checks use default-feature dev MIR and reviewed Rust source. They
trust rustc, extraction, the adapters, normal borrow and initialization
rules, dispatch, profile access, standard library operations, tracing
and callback contracts. The extractor cannot inspect trait-object factory
casts, the entire parameter constructor or the async query closure
aggregate. The checks constrain their reviewed bodies and the available
call identities, loans and captures. They assume normal completion of
these operations. Server execution, arbitrary custom policy correctness,
preparation, codec correctness, transport, complete paging semantics and
executable preservation need separate evidence.

Run the scripted frame and three-node proxy tests from a locked driver
checkout, with the cluster available for the second command.

```sh
cargo +stable test --locked -p scylla --lib deadline_tests::consistency
cargo +stable test --locked -p scylla --test integration session::retries
```
