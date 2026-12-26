"""Reject altered compiler operations before a changed receipt hash could explain the failure."""

import argparse
from copy import deepcopy
from pathlib import Path

from cpp_contracts.rust_frontend.interference import async_constructor
from cpp_contracts.rust_frontend.inventory import inventory_rust
from cpp_contracts.rust_frontend.suspension import trace_poll_paths

from async_paths import Path as PollPath, check_paths, require
from reader_evidence import CHECKS
from request_evidence import ROOT, _router, selected
from reader_progress import _check_handoffs, compose_reader


def _edit(frame, suffix, *, argument=None, index=0):
    changed = deepcopy(frame)
    call = [b for b in changed["blocks"] if b.get("callee", "").endswith(suffix)][index]
    if argument is None:
        call["callee"] = "std::mem::drop"
    else:
        call["facts"]["args"][argument] = {"copy": [1, ".unrelated"]}
    return changed


def controls(driver, cql):
    frames = {}
    for role, (name, classify, expected) in CHECKS.items():
        inv = cql if name.startswith("frame::") else driver
        unit, = [u for u in inv["profiles"][0]["definitions"] if u["source_receipt"]["def_path"] == name]
        frame = frames[role] = async_constructor(unit["source_receipt"])
        require(check_paths(frame, lambda p: classify(p, frame), expected)["passed"], "baseline failed " + role)
    for role, suffix, argument, index in (
        ("reader", "::complete", 1, 0),        # Dispatch an unrelated stream.
        ("reader", "::handle_event", 2, 0),    # Forward to an unrelated queue.
        ("event", "::send", None, 0),          # Ignore backpressure.
        ("body", "::read_buf", 1, 0),          # Fill an unrelated buffer.
        ("frame_decode", "::read_exact", None, 0),
        ("frame_decode", "::read_response_body", 2, 0),
        ("frame_decode", "::read_response_body", 2, 1),
    ):
        frame = _edit(frames[role], suffix, argument=argument, index=index)
        _, classify, expected = CHECKS[role]
        report = check_paths(frame, lambda p: classify(p, frame), expected)
        require(not report["passed"] and "unexpected arguments or call" in report["reason"],
                f"missing specific rejection at {suffix}: {report['reason']}")

    router = async_constructor(selected(driver)["router"]["source_receipt"])
    for expected, frame in [(True, router), (False, _edit(router, "::fail_all"))]:
        trace = trace_poll_paths(frame)
        require(trace["status"] == "observed", "missing router paths")
        try:
            routes = {_router(PollPath(p), frame) for p in trace["paths"]}
            require(routes == {"waiting", "Err", "Ok"}, "missing router branch")
        except ValueError as exc:
            require(not expected and "StreamSlots::fail_all" in str(exc), str(exc))
        else:
            require(expected, "accepted missing failure broadcast")

    contract = compose_reader(driver, cql)[0]
    for side in ("concrete", "abstract"):
        wrong = deepcopy(contract)
        transitions = wrong[side]["transitions"].values()
        matching, = [e for e in transitions if e["from"] == "turn/frame"]
        failure, = [e for e in transitions if e["from"] == "turn/shutdown"]
        matching["to"], failure["to"] = failure["to"], matching["to"]
        try:
            _check_handoffs(wrong)
        except ValueError as exc:
            require("wrong continuation" in str(exc), str(exc))
        else:
            raise AssertionError("accepted a swapped failure and response")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("target", type=Path)
    args = parser.parse_args()
    controls(*(inventory_rust(ROOT / "Cargo.toml", package=p, target_dir=args.target.resolve())
               for p in ("scylla", "scylla-cql")))
    print("Rejected eight altered operations and two swapped continuations")
