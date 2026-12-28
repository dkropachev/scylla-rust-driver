"""Replay request proofs and altered compiler paths against an ordinary inventory."""

import argparse
from copy import deepcopy
import json
from pathlib import Path

from cpp_contracts.rust_frontend.refinement import check_obligations, make_obligations
from cpp_contracts.verification import ProofTools
from cpp_contracts.verification.check import file_hash

from request_evidence import _closed_errors, body_source, check_header, inspect_request, selected, wire_binding
from request_refinement import CLAIMS, _frames, _waker, derive_request, omissions, verify_requests


def check_rejections(inventory):
    profile, = [p for p in inventory["profiles"] if p["status"] == "extracted"]
    units = selected(inventory)

    def mutate(role, suffix, edit, index=0, frame=None):
        original = units[role]
        unit = deepcopy(original)
        receipt = unit["source_receipt"]
        graph = receipt["effects"] if frame is None else sorted(
            receipt["coroutines"], key=lambda f: len(f["def_path"]))[frame]
        call = [b for b in graph["blocks"] if b.get("callee", "").endswith(suffix)][index]
        edit(call)
        definitions = [unit if other is original else other for other in profile["definitions"]]
        altered = dict(inventory, profiles=[dict(profile, definitions=definitions)])
        # Exercise the decoder before freshness checking, so a stale receipt
        # alone cannot account for the rejection.
        try:
            inspect_request(altered)
        except ValueError:
            return
        raise AssertionError(f"accepted {role} mutation at {suffix}")

    def wrong_permit(call):
        args = call["facts"]["args"]
        args[1], args[2] = args[2], args[1]

    for frame in (0, 1):
        mutate("send", "RouterHandle::submit", wrong_permit, frame=frame)
    for index in range(3):
        mutate("send", "from_residual", lambda b: b.update(callee="std::mem::drop"), index, frame=0)
    mutate("send", "from_residual", lambda b: b.update(callee="std::mem::drop"), frame=1)
    mutate("submit", "StreamSlots::submit", lambda b: b["args"].reverse())
    mutate("slots", "set_stream", lambda b: b["args"].__setitem__(1, {"copy": [1, "*", ".different_id"]}))
    mutate("ordered_slots", "register", lambda b: b["args"].__setitem__(1, {"i16": 0}))
    mutate("ordered_slots", "set_stream", lambda b: b["args"].__setitem__(1, {"i16": 0}))
    mutate("ordered_send", "submit_keyspace", wrong_permit, frame=0)
    mutate("ordered_use", "send_keyspace_request", wrong_permit, frame=0)
    mutate("keyspace_acquire", "acquire_many_owned", lambda b: b["facts"]["args"].__setitem__(1, {"u32": 1}),
           frame=0)
    mutate("keyspace_register", "::insert", lambda b: b["args"].__setitem__(1, {"i16": 0}))
    mutate("keyspace_received", "::remove", lambda b: b["args"].__setitem__(1, {"i16": 0}))
    mutate("keyspace_received", "available_permits", lambda b: b.update(callee="full"))
    mutate("keyspace_close", "::close", lambda b: b.update(callee="skip"))
    mutate("shutdown", "KeyspaceOrder::close", lambda b: b.update(callee="skip"))
    mutate("reader", "KeyspaceOrder::received", lambda b: b["facts"]["args"].reverse(), frame=0)
    mutate("reader", "StreamSlots::complete", lambda b: b["facts"]["args"].reverse(), frame=0)
    for role in ("resolve", "shutdown"):
        mutate(role, "Waker::wake", lambda b: b.update(callee="std::mem::drop"))
    for role, frame in (("guard", None), ("router", 0)):
        mutate(role, "fail_all", lambda b: b.update(callee="std::mem::drop"), frame=frame)

    original = body_source(units["send"])
    changed = original.replace("closed_error())?", "unreachable!())?")
    try:
        _closed_errors(changed + " /* " + original + " */")
    except ValueError:
        return
    raise AssertionError("accepted a changed error closure with a decoy comment")


def replay_stalls(spec, claim, expected):
    """Replay each omitted-premise trace and check exactly what its cycle violates."""
    graph = spec["concrete"]
    goal = spec["claims"][claim]
    alpha = spec["abstraction"]
    witnesses = omissions(spec, claim)
    assert witnesses.keys() == expected
    for missing, witness in witnesses.items():
        state = graph["initial"]
        for part in ("prefix", "suffix", "cycle"):
            if part == "suffix":
                assert state == witness["trigger"] and alpha[state] in goal["trigger"]
                assert alpha[state] not in goal["outcome"]
            start = state
            for src, key, dst in witness[part]:
                step = graph["transitions"][key]
                assert state == src == step["from"] and dst == step["to"]
                state = dst
                if part != "prefix":
                    assert alpha[state] not in goal["outcome"]
        assert state == start and witness["cycle"]
        recurring = {key for _, key, _ in witness["cycle"]}
        failed = {name for name, edges in graph["fairness"].items() if recurring.isdisjoint(edges)}
        assert failed == {missing}
        assert set(witness["justice"]) == expected - failed


def check_requests(inventory, tools, *, cql):
    facts = inspect_request(inventory)
    assert set(facts["boxed"]) == {"waiting", "closed", "submitted"}
    for route in ("direct", "queued"):
        for outcome in ("rejected", "pending", "resolved", "failed"):
            assert facts["routes"][route + "-" + outcome]["blocks"]

    codec, header = wire_binding(inventory, cql, selected(inventory)["slots"])
    assert header["ids"] == 32768
    altered = deepcopy(codec)
    encode, = [b for b in altered["source_receipt"]["effects"]["blocks"]
               if b.get("callee", "").endswith("::to_be_bytes")]
    encode["args"] = [{"copy": [1, "*", ".other_id"]}]
    try:
        check_header(altered)
    except ValueError:
        pass
    else:
        raise AssertionError("encoded another stream in set_stream")

    # The underlying handoff also permits cancellation. Replay it separately
    # from the live request, where cancellation is outside the claim.
    units = selected(inventory)
    handoff = _waker(inventory, units, _frames(units)["frame"], tools)
    replay_stalls(make_obligations(**handoff), "repoll", {"delivery", "scheduler"})

    expected = {
        "capacity": {"queue", "delivery", "scheduler"},
        "repoll": {"acquisition", "delivery", "scheduler"},
        "response": {"network", "detection", "acquisition", "delivery", "scheduler"},
    }
    for claim in CLAIMS:
        inputs = derive_request(inventory, claim, tools, cql=cql)
        spec = make_obligations(**inputs)
        plan = check_obligations(spec, **{k: inputs[k] for k in ("sources", "operations", "claims", "premises")})
        assert plan["status"] == "complete", plan
        replay_stalls(spec, claim, expected[claim])
        if claim == "response":
            edges = inputs["concrete"]["transitions"].values()
            assert {(e["from"], e["to"]) for e in edges if e["to"] in ("response", "failure")} == {
                ("result.resolve", "response"), ("result.shutdown", "failure")}
            assert {e["operation"] for e in edges if e["event"] == "fail_all"} == {"guard.fail_all", "router.fail_all"}
    check_rejections(inventory)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("inventory", type=Path)
    parser.add_argument("--cql", required=True, type=Path, help="ordinary scylla-cql inventory")
    parser.add_argument("--kernels", type=Path, help="also run the kernel checks in this fresh directory")
    parser.add_argument("--lock", type=Path)
    args = parser.parse_args()
    inventory = json.loads(args.inventory.read_text())
    tools = {"driver": inventory["frontend"]["compiler_identity"]["driver_sha256"],
             "runner": file_hash(Path(__file__))}
    cql = json.loads(args.cql.read_text())
    check_requests(inventory, tools, cql=cql)
    if args.kernels:
        if not args.lock:
            parser.error("supply --lock with --kernels")
        proof = ProofTools(Path("/opt/rattle/rattle"), Path("/usr/local/bin/antt"),
                           Path("/usr/local/bin/antt-core"), Path("/usr/local/bin/bazel"))
        reports = verify_requests(inventory, args.lock, args.kernels, proof, tools, cql=cql)
        for claim, row in reports.items():
            print(claim, row["source_correspondence"], len(row["omitted"]), "omissions")
        if not all(row["passed"] for row in reports.values()):
            raise SystemExit("failed request transfer")


if __name__ == "__main__":
    main()
