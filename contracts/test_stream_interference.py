"""Check the ordinary stream protocol and recompile two negative controls."""

import argparse
from dataclasses import replace
import json
from pathlib import Path
import shutil
from tempfile import TemporaryDirectory

from cpp_contracts.rust_frontend.effects import at, result, trace_effects
from cpp_contracts.rust_frontend.interference import analyze_interference, lock_interleavings
from cpp_contracts.rust_frontend.interference_proof import verify_interference
from cpp_contracts.rust_frontend.inventory import inventory_rust
from cpp_contracts.verification import ProofTools

from async_paths import require
from ownership import SELF, local, lock, unwrap
from request_evidence import ROOT, body_source, inspect_request
from stream_interference import stream_protocol
from synchronization import MODULE

SOURCE = Path("scylla/src/network/connection/stream_slots.rs")
SLOT, TRACKER = "slot-mutex", "orphan-mutex"


def path_index(evidence, actor, *locks):
    return next(i for i, p in enumerate(evidence["paths"]) if p["actor"] == actor and not p.get("panic_prefix") and
                [s["resource"] for s in p["steps"] if s["kind"] == "lock"] == list(locks))


def check_paths(inventory, policy):
    # Bind the slot segment, release sequence, IDs and both discovery
    # sites. Include the try_reserve and saturated reserve/repoll paths.
    facts = inspect_request(inventory)
    tracking, = [u for u in inventory["profiles"][0]["definitions"]
                 if u["source_receipt"]["def_path"] == MODULE + "needs_orphan_tracking"]
    require(body_source(tracking) == "matches!(state, SlotState::Waiting(_))", "changed cancellation predicate")
    require({"direct-pending", "queued-pending"} <= facts["routes"].keys() and
            "waiting" in facts["boxed"], "missing submission route")
    evidence = analyze_interference(inventory, policy)
    require(evidence["status"] == "derived", "unsupported stream dependencies")
    single = path_index(evidence, "register", SLOT)
    quiet = lock_interleavings(evidence, [single])
    busy = lock_interleavings(evidence, [single, path_index(evidence, "resolve", SLOT, TRACKER),
                                       path_index(evidence, "shutdown", SLOT),
                                       path_index(evidence, "cancel", SLOT, TRACKER)])
    require(quiet["status"] == busy["status"] == "checked" and busy["contended"] and
            not quiet["contended"], "unexpected lock projection")
    changed = {**policy.services, "clone-callback": ("register",)}
    cycle = analyze_interference(inventory, replace(policy, services=changed))["graph"]["cycle"]
    require({SLOT, "clone-callback", "register"} <= set(cycle), "missed reentrant clone")
    prefixes = [p for p in evidence["paths"] if p.get("panic_prefix")]
    require({p["actor"] for p in prefixes} == {"register", "allocate", "keyspace_register"}, "missing pre-panic dependencies")
    return dict(quiet=quiet, busy=busy, reentry=cycle, source=evidence["source"], bindings=facts["checks"],
                panic_prefixes=len(prefixes),
                paths=len(evidence["paths"]), edges=len(evidence["graph"]["edges"]))


def reverse(source):
    # Complete holds the tracker *before* inspecting slot state. Keep
    # both unlocks before the wake so callback rules cannot mask the bug.
    head, body = source.split("let mut state = slot.lock().unwrap();\n        match")
    body = body.replace("self.orphans.lock().unwrap().remove(id);", "tracker.remove(id);", 1)
    body = body.replace("drop(state);", "drop(state);\n                drop(tracker);", 1)
    return (head + "let mut tracker = self.orphans.lock().unwrap();\n"
            "        let mut state = slot.lock().unwrap();\n        match" + body)


def stall(inventory, policy):
    evidence = analyze_interference(inventory, policy)
    graph = evidence["graph"]
    require(set(graph["cycle"]) == {SLOT, TRACKER}, "expected opposing lock dependencies")
    cancel = path_index(evidence, "cancel", SLOT, TRACKER)
    resolve = path_index(evidence, "resolve", TRACKER, SLOT)
    witness = lock_interleavings(evidence, [cancel, resolve])
    require(witness["status"] == "stalled" and len(witness["blocked"]) == 2, "missing stalled schedule")

    # The two branches really can overlap for the same published Waiting
    # slot. Match the prefixes through the second request, before the
    # response path gets to inspect the slot or select the Orphaned arm.
    def prefix(index):
        path = evidence["paths"][index]
        unit, = [u for u in inventory["profiles"][0]["definitions"]
                 if u["source_receipt"]["def_path"] == policy.tasks[path["actor"]]]
        traces = trace_effects(unit["source_receipt"]["effects"])["paths"]
        events = next(p["events"] for p in traces if p["blocks"] == path["blocks"])
        requests = [s for s in path["steps"] if s["kind"] == "lock"]
        return events[:requests[1]["event"] + 1]

    waiting = prefix(cancel)
    require(waiting[4:6] == (local("needs_orphan_tracking", ("ref", at(result(3), "*"))),
                              ("branch", result(4), True)) and
            waiting[-2] == ("write", at(result(6), "*"), ("construct", MODULE + "SlotState", "Orphaned")),
            "cancellation cannot reach the second mutex")
    arriving = prefix(resolve)
    require(arriving[4:] == (("branch", result(3), "Some"), lock(("ref", at(SELF, "*", ".orphans"))),
                             unwrap(5), lock(("ref", at(result(3), "Some", 0, "*")))),
            "completion inspects state before its second request")
    return dict(witness, completion=arriving, cancellation=waiting, source=evidence["source"])


def controls(output, target, policy):
    # Mutate only an isolated source copy, never the checkout under test.
    with TemporaryDirectory(dir=output) as d:
        root = Path(d) / "driver"
        shutil.copytree(ROOT, root, ignore=shutil.ignore_patterns(".git", "target", "build", "__pycache__"))
        source = (root / SOURCE).read_text()

        def extract(text):
            (root / SOURCE).write_text(text)
            return inventory_rust(root / "Cargo.toml", package="scylla", target_dir=target)

        reversed_order = stall(extract(reverse(source)), policy)
        weak = source.replace("atomic::Ordering::SeqCst", "atomic::Ordering::AcqRel", 1)
        evidence = analyze_interference(extract(weak), policy)
        miss = evidence["publication"]["counterexample"]
        require(evidence["status"] == "violated" and miss and not miss["left_observes"] and
                not miss["right_observes"], "missing dual miss")
        return dict(reverse=reversed_order, weak=dict(miss=miss, source=evidence["source"]))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--lock", type=Path, required=True)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=False)
    target = args.output / "target"
    inventory = inventory_rust(ROOT / "Cargo.toml", package="scylla", target_dir=target)
    policy = stream_protocol(inventory)
    checks = check_paths(inventory, policy)
    checks.update(controls(args.output, target, policy))
    (args.output / "controls.json").write_text(json.dumps(checks, indent=2) + "\n")
    proof = ProofTools(Path("/opt/rattle/rattle"), Path("/usr/local/bin/antt"),
                       Path("/usr/local/bin/antt-core"), Path("/usr/local/bin/bazel"))
    report = verify_interference(ROOT / "Cargo.toml", policy, args.lock, args.output / "stream", proof,
                                 context=(Path(__file__), ROOT / "contracts/stream_interference.py",
                                          args.output / "controls.json"), package="scylla", target_dir=target)
    source = json.loads((args.output / "stream/evidence.json").read_text())["source"]
    require(report["passed"] and checks["source"] == source, "unproved or changed source")
    print(checks["paths"], "paths and frames,", checks["edges"], "dependencies,", report["source_correspondence"])


if __name__ == "__main__":
    main()
