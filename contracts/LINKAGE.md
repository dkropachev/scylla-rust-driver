# Loaded driver request evidence

Set the [verifier environment](README.md#individual-proof-adapters) before running the commands below.

Run from a clean checkout under the same locked Cargo and proof image mounts
as [the object checks](README.md). Use a new output directory. Loopback
must be available. No external service is required.

```sh
cd /driver
export CPP_CONTRACTS_DRIVER_TARGET_DIR=/driver/build/proof-driver PYTHONPATH=/workspace
export CARGO_PROFILE_DEV_DEBUG=0
python3 "$ADAPTERS/stream_machine.py" build/check/stream-machine --verifier /workspace
python3 "$ADAPTERS/linkage.py" build/check/linkage --verifier /workspace --streams build/check/stream-machine
python3 "$ADAPTERS/test_linkage.py"
```

Source and full CI run the sequence and retain both executables and
their inputs under `build/check`. The required verifier revision is in
`contracts/verifier.rev`. Its `docs/rust-linkage.md` describes the checker,
its trusted translation and the supported Linux x86-64 ABI.

## Conditional theorem for the static entry

The client sends a CQL v4 QUERY for `SELECT token(pk) FROM ks.t WHERE pk = 7`
with consistency ONE and SKIP_METADATA over a pair of pipes. The scripted
peer waits for that exact request. It supplies one of the following records.

* A one-row, one-column ROWS result with NO_METADATA and an eight-byte
  big-endian token. The client calls the production sharder helper
  `bias_token`, writes its little-endian u64 result and exits with status 0.
* A SERVER_ERROR. The client emits no result and exits with status 1.
* EOF after submission, modelling cancellation. The client emits no
  result and exits with status 2.

The peer test probes both signed boundaries. In addition, both AnTT kernels
check `preservation.sourceToLoaded` for all token bit patterns. This joins
the source contract, MIR, optimized MIR, LLVM and selected dev object to
the exact loaded leaf and entry behavior. The image has its own startup,
direct syscalls and no other code, allocator or shared libraries.

The result assumes Linux maps the checked segments, the CPU and stack obey
the selected ABI, and each I/O operation completes in one call. The script
guarantees the exact schema. The entry uses the input length to select an
outcome. Arbitrary CQL frames, partial reads, real network cancellation and
the rest of the routing algorithm are outside this theorem. See
`static/report.json`, `static/spec.json` and `static/image/` under the
linkage output. `observations.json` is separate from the kernel evidence.

## Whole Session verdict withheld

`session.rs` starts a loopback CQL peer and a real Tokio Session. The peer
handles negotiation and returns errors for unmodelled metadata queries.
The client drops a pending public query after the peer observes dispatch,
checks a successful write, checks a server error and shuts down.
The executable links directly to the same Cargo rlib as the stream
proof. No driver code is patched or exported for this run.

`session.json` joins the stream event and progress receipts to the
dynamic inventory. `dynamic/link.tar` retains LLD's ordered response
file, startup objects, archive and system inputs. `link.map`, the actual
ELF, dynamic loader listing and eager binding transcript accompany it.
The gate requires every selected stream symbol, its origin and linked
instructions, its relocation fields, the allocator and the unwinder.
Any missing runtime obligation fails the gate. The Session result
remains `unproved` because the remaining reachable code, startup, loader,
allocator, runtime, ABI contracts and transport behavior still require
semantic preservation. Passing the peer tests cannot discharge them.
