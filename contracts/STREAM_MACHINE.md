# Stream ownership and wake delivery in the dev object

Set the [verifier environment](README.md#individual-proof-adapters) before running the commands below.

The stream checker follows one successful submission on the first candidate,
stream zero. The first relaxed sample is zero. The winning operation
observes a clear low bit, with arbitrary other bits. A caller with an
immediate permit either keeps the reservation in a suspended response
future or consumes it exactly once. Cancellation
racing publication must preserve the reservation until reuse is safe. A
resolved live registration must still make progress if the machine and the
executor meet their service obligations.

## Replay

Run in the pinned proof image with the experiment lockfile and a clean
checkout. The checker needs a fresh output directory. It retains the Cargo
build under `build/stream-target`. This is the ordinary dev profile for
`scylla` with default features and debug information disabled.

```sh
export PYTHONPATH=/workspace CARGO_BUILD_JOBS=2 CARGO_PROFILE_DEV_DEBUG=0
python3 "$ADAPTERS/stream_machine.py" build/check/stream-machine --verifier /workspace
python3 "$ADAPTERS/test_stream_machine.py"
```

[The adapter](https://github.com/dkropachev/cpp-contracts/blob/41ef4f5d83b1a04c7452207bf217bd48d70bc2f4/cpp_contracts/scylla/stream_machine.py) asks rustc for the selected lowered MIR,
frame layouts and emitted instances. It follows instructions, relocations,
dispatch tables and unwind edges from the same compilation's rlib. The
output directory contains the input observations, paths and premises in
`spec.json`, the event project and its `report.json`, and the temporal
transfer under `progress/`. Both AnTT kernels must accept both projects.
The checker extracts the production inputs again before issuing a verdict.

## What the check follows

| Entry | Required effect |
| --- | --- |
| Drop before the first poll | Drop the captured request. |
| Drop in the capacity state | Drop the pinned box. |
| Initial poll after submission or response repoll | Poll the same pinned response field with the caller's context. |
| Pending | Restore the handle, save the response state and return Pending. |
| Success or error | Release the bit and dispose of the empty response field. |
| Panic in the child registration call | Unwind through the live ticket cleanup and dispose of the empty response field. |
| Drop while waiting | Discard the registration, record the orphan and notify after unlock. |
| Drop after publication | Discard the result and clear the bit after unlock. |
| Drop after completion or unwind | Leave the spent ticket alone. |

The normal poll cases include every response opcode in 0 through 16.
The checker also follows the outer cleanup if dropping the live response
panics. Cleanup must terminate without a second panic. The guarantee
concerns invocation count. It gives no resource recovery guarantee for
a panicking destructor.

The checker follows the slice bounds and iterator moves to the first
bitmap word. Both allocation and release use the same aligned representative
base address. The winning operation executes a locked compare-exchange retry
loop. The checker follows both exits of an attempt, including the new
comparison value after failure. Each failed attempt spends an intervening
word change. A finite number of changes per operation and worker CPU
service bound this internal work. The two SC fences exclude a joint miss
of registration and closure under the coherence and lock handoff rules.
Both mutex acquisition branches and the release exchange use the selected
slot mutex. A poll installs or replaces the saved waker before unlocking.
The first resolver extracts it and wakes after unlock. A competing reply
or shutdown leaves the earlier result in place. An orphan survives shutdown.
A late reply removes its tracker entry and clears its bit after unlock.

The progress proof projects finite instruction sequences to the existing
registration, resolution, wake and cancellation steps. Delivery and
scheduling are distinct obligations. A resolved live waiter eventually
gets a ready poll or is cancelled. A silent peer may keep it pending.
Removing delivery or scheduling separately must expose a starvation cycle.

## Assumptions and controls

The trusted boundary includes rustc, Rust layouts, the x86-64 Linux
interpreter and the mapping from observed calls to effects. The same
generation, disjoint valid storage, stable pin, serialized poll and drop,
and correct segment lookup are premises. The checker uses library contracts
for the submit call, iterator, OnceLock, futex routines, mutex acquisition
helper, tracker, waker and supporting operations. The shutdown path
checks the address and position of the [keyspace admission](KEYSPACE.md)
closure call. It assumes the call terminates and preserves slot storage.
The internals of that call remain outside this machine check. These must preserve
identity and return without reentry or poisoning. Contenders must acquire
the lock eventually. The Rust personality must take the recorded cleanup
edges. Other panics, double panic, stale responses, capacity queue service,
other stream IDs, release builds and link-time transformations are outside
this result.

[Production controls](https://github.com/dkropachev/cpp-contracts/blob/41ef4f5d83b1a04c7452207bf217bd48d70bc2f4/cpp_contracts/scylla/test_stream_machine.py) replay the saved paths and
check that both kernel receipts are fresh. They admit a joint miss, bypass
a barrier, redirect a resume, corrupt the saved state, skip a required drop
on cancellation or unwind, corrupt one saved waker word and omit the wake.
Each change must fail at the instruction check or the corresponding event
obligation.
