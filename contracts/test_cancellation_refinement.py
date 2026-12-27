"""Replay the production cancellation relation and its negative controls."""

import argparse
from copy import deepcopy
import json
from pathlib import Path

from cpp_contracts.rust_frontend.refinement import check_obligations, make_obligations
from cpp_contracts.verification import ProofTools
from cpp_contracts.verification.check import file_hash
from cpp_contracts.verification.trace import check_concrete_progress, generate_transfer

from cancellation_refinement import (
    PROGRESS, RELEASE, TRACKER, _inspect, _negatives, derive_cancellation, verify_cancellation,
)


def _reject(inventory, units, role, change):
    # Exercise the decoder itself, before the transfer checks receipt hashes.
    original = units[role]
    altered = deepcopy(original)
    change(altered["source_receipt"])
    profile = inventory["profiles"][0]
    rows = [altered if row is original else row for row in profile["definitions"]]
    try:
        _inspect(dict(inventory, profiles=[dict(profile, definitions=rows)]))
    except ValueError:
        return
    raise AssertionError(f"accepted changed {role} path")


def _mutations(inventory, units):
    def call(receipt, callee):
        block, = [b for b in receipt["effects"]["blocks"] if b.get("callee") == callee]
        return block

    def skip_insert(receipt):
        block = call(receipt, TRACKER + "::insert")
        block.update(kind="goto", successors=[block["normal"]])
        for key in ("args", "dest", "callee", "def_hash", "crate"):
            del block[key]

    def release_twice(receipt):
        blocks = receipt["effects"]["blocks"]
        release = call(receipt, RELEASE)
        second = dict(deepcopy(release), block=len(blocks))
        blocks.append(second)
        release["normal"] = release["successors"][0] = second["block"]

    def drop_clear(receipt):
        release = call(receipt, RELEASE)
        insert = call(receipt, TRACKER + "::insert")
        insert.update({k: release[k] for k in ("callee", "def_hash", "args", "statements")})

    def wrong_id(receipt):
        call(receipt, TRACKER + "::remove")["args"][1] = {"copy": [3]}

    def wrong_key(receipt):
        call(receipt, "std::collections::HashMap::<K, V, S, A>::insert")["args"].reverse()

    def wrong_time(receipt):
        call(receipt, "std::collections::BTreeSet::<T, A>::remove")["args"].reverse()

    def wrong_drop(receipt):
        outer = min(receipt["coroutines"], key=lambda f: len(f["def_path"]))
        block, = [b for b in outer["drop_blocks"] if b.get("variant") == 4 and b["kind"] == "drop"]
        block["ownership"]["term"]["drop"][1] = 3

    def leak_access(receipt):
        frame, = receipt["coroutines"]
        drop, = [b for b in frame["drop_blocks"] if b["kind"] == "drop" and not b["cleanup"]
                 and b["drop_type"] == "tokio::sync::OwnedSemaphorePermit"]
        drop["drop_type"] = "other"

    for role, change in (("ordered_send", leak_access), ("drop", skip_insert), ("drop", drop_clear), ("resolve", release_twice),
                         ("resolve", wrong_id), ("insert", wrong_key), ("remove", wrong_time),
                         ("send", wrong_drop)):
        _reject(inventory, units, role, change)


def check_cancellation(inventory, tools):
    inv, units, _, rules, evidence = _inspect(inventory)
    inputs = derive_cancellation(inventory, tools)
    spec = make_obligations(**inputs)
    plan = check_obligations(spec, **{k: inputs[k] for k in ("sources", "operations", "claims", "premises")})
    assert plan["status"] == "complete", plan
    generate_transfer(spec, "retirement")
    assert not set(inputs["claims"]["generation"]["allowed_premises"]).intersection(PROGRESS)
    assert check_concrete_progress(spec, "cancellation")["status"] == "checked"

    graph = inputs["abstract"]["transitions"].values()
    edges = {(e["from"], e["event"], e["to"]) for e in graph}
    assert {
        ("queued", "queued-drop", "no-id"), ("submitted", "drop-unpolled-response", "dropping-unpolled"),
        ("pending", "drop-frame", "dropping"), ("dropping", "resolve", "drop-ready"),
        ("dropping", "shutdown", "drop-ready"), ("dropping", "lock-insert", "orphan"),
        ("waking", "drop-after-publication", "drop-ready"), ("late", "lock-remove", "clear"),
        ("clear", "release", "released"), ("released", "claim", "claimed"),
        ("closing", "close", "closed"), ("closed", "last-arc", "destroyed"),
    } <= edges
    assert {end for start, _, end in edges if start == "closed"} == {"closed", "destroyed", "late"}
    for premise, (states, _) in PROGRESS.items():
        omitted = check_concrete_progress(spec, "cancellation", omit=[premise])
        assert omitted["status"] == "violated" and omitted["cycle"]
        assert all(inputs["abstraction"][s] in states for s, _, _ in omitted["cycle"])
    failures = _negatives(rules, evidence)
    assert failures.keys() == {"untracked", "early", "double", "stale"}
    stale = [op for _, (op, _), _ in failures["stale"]["trace"]]
    assert stale[-4:] == ["release", "claim", "send", "stale"]
    _mutations(inv, units)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("inventory", type=Path)
    parser.add_argument("--kernels", type=Path)
    parser.add_argument("--lock", type=Path)
    args = parser.parse_args()
    inventory = json.loads(args.inventory.read_text())
    tools = {"driver": inventory["frontend"]["compiler_identity"]["driver_sha256"],
             "runner": file_hash(Path(__file__))}
    check_cancellation(inventory, tools)
    if args.kernels:
        if not args.lock:
            parser.error("supply --lock with --kernels")
        proof = ProofTools(Path("/opt/rattle/rattle"), Path("/usr/local/bin/antt"),
                           Path("/usr/local/bin/antt-core"), Path("/usr/local/bin/bazel"))
        report = verify_cancellation(inventory, args.lock, args.kernels, proof, tools)["cancellation"]
        if not report["passed"]:
            raise SystemExit("failed cancellation transfer")
        print("cancellation", report["source_correspondence"], len(report["omitted"]), "omissions")


if __name__ == "__main__":
    main()
