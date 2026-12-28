"""Compose the live Connection::send_request future from its compiler-selected router awaits."""

import argparse
import fcntl
import json
import os
import shutil
import tempfile
from pathlib import Path

from cpp_contracts.rust_frontend.effects import at
from cpp_contracts.rust_frontend.interference import analyze_interference, async_constructor
from cpp_contracts.rust_frontend.inventory import inventory_rust
from cpp_contracts.rust_frontend.nested import AwaitContract, from_state, nested, sequence, service
from cpp_contracts.shared.schema import canonical_digest
from cpp_contracts.verification import ProofTools
from cpp_contracts.verification.nested import diagnose, verify_nested

from async_paths import FRAME, check_paths, require, yields
from request_evidence import CONNECTION, ROOT, ROLES
from request_refinement import derive_request
from request_replay import CASE, JUSTICE, RECEIPTS, check_witnesses, progress_digest, validate_request_replay
from stream_interference import stream_protocol


ROUTER = AwaitContract(ROLES["send"], "capacity/frame", "capacity/start", {
    "capacity/closed": "closed", "response/rejected": "rejected",
    "response/response": "response", "response/failure": "failure",
})


def _outer(path, frame):
    owner = ("ref", at(FRAME, 0, "*"))
    request = path.call("scylla", CONNECTION + "Connection::serialize_request", owner, ("ref", at(FRAME, 1, "*")),
                        at(FRAME, 2), at(FRAME, 3))
    serialized = path.propagate(request)
    if serialized is None:
        return "local-error"
    receiver = path.core("ops::Deref::deref", ("ref", at(FRAME, 0, "*", ".router_handle")))
    future = path.call("scylla", ROLES["send"], ("ref", at(receiver, "*")), serialized)
    suspend, = yields(frame)
    output = path.poll(future, suspend)
    if output is None:
        return "pending"
    response = path.propagate(output)
    if response is None:
        return "router-error"
    parsed = path.call("scylla", CONNECTION + "Connection::parse_task_response", owner, response, at(FRAME, 4))
    path.finish(("return", parsed))
    return "parsed"


def compose_request(inventory, cql):
    unit, = [u for u in inventory["profiles"][0]["definitions"]
             if u["source_receipt"]["def_path"] == CONNECTION + "Connection::send_request"]
    frame = async_constructor(unit["source_receipt"])
    paths = check_paths(frame, lambda path: _outer(path, frame),
                        {"local-error", "pending", "router-error", "parsed"})
    require(paths["passed"], paths["reason"])
    checks = analyze_interference(inventory, stream_protocol(inventory))
    capacity, response = (derive_request(inventory, goal, {}, cql=cql) for goal in ("capacity", "response"))
    require(capacity["sources"]["send"] == response["sources"]["send"], "different router invocation")
    # Both permits have the same continuation. The request adapter has
    # independently checked the owner, serialized bytes and permit origins.
    steps = response["concrete"]["transitions"].values()
    for entry in ("direct.permit", "queued.permit"):
        outgoing = [(e["event"], e["to"], response["operations"][e["operation"]]["binding"])
                    for e in steps if e["from"] == entry]
        require(outgoing == [("submit", "allocate", "submit")], "different submission branches")
    tail = from_state(response, "direct.permit")
    tail = service(tail, "finite-work", {"allocate"},
                   "The synchronous bitmap search reaches a claim or exhaustion in finite work.")
    router = sequence({"capacity": capacity, "response": tail}, "capacity",
                      {("capacity", "permit"): "response"}, capacity["sources"]["send"])
    contract = nested(inventory, unit, {3: (ROUTER, router)}, synchronous=(
        "Serialization, parsing, conversions and destructors return normally. CPU service and "
        "the request adapter's library and liveness premises apply throughout the enclosing call."))
    require(contract["concrete"]["fairness"].keys() == JUSTICE, "unexpected request service obligations")
    services = {
        "queue": "capacity", "network": "response", "detection": "response",
        "acquisition": "lock-service", "finite-work": "bitmap-work",
        "delivery": "wake-service", "scheduler": "executor",
    }
    dependencies = {"connection": ("send",), "send": sorted(set(services.values()))}
    dependencies.update({provider: () for provider in services.values()})
    providers = {name: ("send", services[name.rsplit("/", 1)[1]]) for name in contract["concrete"]["fairness"]}
    return contract, dependencies, providers, checks


def _extract(manifest, target):
    return compose_request(*(inventory_rust(manifest, package=package, target_dir=target)
                             for package in ("scylla", "scylla-cql")))


def replay_request(manifest):
    # Generated build-script files must be outside the workspace. Their
    # absolute paths occur in the profile, so reuse the name on both passes.
    name = f"scylla-request-{os.getuid()}-{canonical_digest(str(manifest))}"
    scratch = Path(tempfile.gettempdir()) / name
    scratch.mkdir(mode=0o700, exist_ok=True)
    fd = os.open(scratch, os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        info = os.fstat(fd)
        if info.st_uid != os.getuid() or info.st_mode & 0o077:
            raise ValueError("expected a private request compiler directory")
        fcntl.flock(fd, fcntl.LOCK_EX)
        target = scratch / "target"
        if target.exists():  # A previous compiler run was interrupted.
            shutil.rmtree(target)
        target.mkdir()
        try:
            return _extract(manifest, target)
        finally:
            shutil.rmtree(target)
    finally:
        os.close(fd)


CONTEXT = [ROOT / "contracts" / name for name in (
    "stream_interference.py", "request_replay.py", "request_refinement.py", "request_evidence.py",
    "keyspace_evidence.py", "async_paths.py", "ownership.py", "synchronization.py", "slot_loops.py",
    "slot_layout.py",
)]
PROGRESS = {CASE: (replay_request, CONTEXT)}


def request_summary(root, comparisons):
    digests = {}
    for stage, path in RECEIPTS.items():
        evidence = comparisons[stage]
        row = evidence["progress"][CASE]
        report = json.loads((root / path).read_text())
        spec = json.loads((root / path).with_name("spec.json").read_text())
        if (spec["sources"]["caller"]["def_path"] != CONNECTION + "Connection::send_request::{closure#0}"
                or spec["concrete"]["fairness"].keys() != JUSTICE
                or spec["premises"] != row["premises"]
                or canonical_digest(report["diagnostics"]) != canonical_digest(diagnose(spec))):
            raise ValueError("different request caller, premises or progress diagnostics")
        summary = dict(row, sources=len(spec["sources"]), justice=len(spec["concrete"]["fairness"]),
                       receipts=RECEIPTS, certificate=evidence["nodes"][f"progress/{CASE}/certificate"]["digest"])
        digests[stage] = progress_digest(summary)
    summary["digests"] = digests
    validate_request_replay(summary)
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--lock", type=Path, required=True)
    args = parser.parse_args()
    target = args.output.resolve() / "target"

    def derive():
        return _extract(ROOT / "Cargo.toml", target)

    tools = ProofTools(Path("/opt/rattle/rattle"), Path("/usr/local/bin/antt"),
                       Path("/usr/local/bin/antt-core"), Path("/usr/local/bin/bazel"))
    result = verify_nested(derive, args.lock, args.output, tools, context=CONTEXT)
    require(result["passed"], result.get("reason", result["status"]))
    witnesses = result["diagnostics"]["omitted"]
    check_witnesses(witnesses)
    print(result["status"], len(witnesses), "omitted-premise cycles", result["source_correspondence"])


if __name__ == "__main__":
    main()
