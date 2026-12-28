"""Reject altered compiler operations before a changed receipt hash could explain the failure."""

import argparse
from copy import deepcopy
from pathlib import Path

from cpp_contracts.rust_frontend.interference import async_constructor
from cpp_contracts.rust_frontend.inventory import inventory_rust
from cpp_contracts.rust_frontend.suspension import trace_poll_paths

from async_paths import Path as PollPath, check_paths, require
from reader_evidence import CHECKS, check_frame
from request_evidence import ROOT, _router, selected
from reader_progress import DECISIONS, _check_handoffs, compose_reader


def _edit(frame, suffix, *, argument=None, index=0):
    changed = deepcopy(frame)
    call = [b for b in changed["blocks"] if b.get("callee", "").endswith(suffix)][index]
    if argument is None:
        call["callee"] = "std::mem::drop"
    else:
        call["facts"]["args"][argument] = {"copy": [1, ".unrelated"]}
    return changed


def _check_resumes(role, frame):
    check_frame(role, frame)
    for block in frame["blocks"]:
        if block["kind"] != "suspend":
            continue
        wrong = deepcopy(frame)
        suspension = wrong["blocks"][block["block"]]
        index = suspension["successors"].index(suspension["resume"])
        suspension["successors"][index] = suspension["resume"] = block["block"]
        try:
            check_frame(role, wrong)
        except ValueError as exc:
            # The initial poll still looks valid. Only checking the path
            # from resume to the next poll can reject this stalled waiter.
            require("unlinked resume" in str(exc) and "no direct path to poll" in str(exc), str(exc))
        else:
            raise AssertionError(f"accepted self-resume at {role} block {block['block']}")


def _check_decisions(contract):
    # Mutate each side independently and also keep both sides in sync.
    # A consistent projection can still encode the wrong outcome.
    for sides in (("concrete",), ("abstract",), ("concrete", "abstract")):
        for decision, label in DECISIONS.items():
            wrong = deepcopy(contract)
            for side in sides:
                edges = {(e["from"].removeprefix("turn/"), e["event"]): e
                         for e in wrong[side]["transitions"].values() if e["from"].startswith("turn/")}
                if decision == ("frame", "continue.frame"):
                    other = ("shutdown", "continue.shutdown")
                elif label == "response":
                    other = ("dispatch", "reserved-or-unsubscribed")
                else:
                    other = ("dispatch", "matching-live-id")
                a, b = edges[decision], edges[other]
                a["to"], b["to"] = b["to"], a["to"]
            try:
                _check_handoffs(wrong)
            except ValueError as exc:
                require("wrong continuation" in str(exc), str(exc))
            else:
                raise AssertionError(f"accepted a swapped outcome for {decision} on {sides}")


def controls(driver, cql):
    frames = {}
    for role, (name, _, _) in CHECKS.items():
        inv = cql if name.startswith("frame::") else driver
        unit, = [u for u in inv["profiles"][0]["definitions"] if u["source_receipt"]["def_path"] == name]
        frame = frames[role] = async_constructor(unit["source_receipt"])
        _check_resumes(role, frame)
    for role, suffix in (("reader", "Ord::cmp"), ("frame_decode", "PartialEq::eq")):
        for field, value in ((0, frames["body"]["def_hash"]), (1, 2)):
            frame = deepcopy(frames[role])
            call = next(b for b in frame["blocks"] if b.get("callee", "").endswith(suffix))
            origin, = [s["value"]["promoted"] for s in call["facts"]["assignments"]
                       if "promoted" in (s.get("value") or {})]
            origin[field] = value
            _, classify, expected = CHECKS[role]
            report = check_paths(frame, lambda p: classify(p, frame), expected)
            require(not report["passed"] and "unexpected arguments or call" in report["reason"]
                    and suffix in report["reason"], f"accepted unrelated promotion in {role}")
    for role, suffix, argument, index in (
        ("reader", "::received", 1, 0),        # Retire a different request.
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

    _check_decisions(compose_reader(driver, cql)[0])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("target", type=Path)
    args = parser.parse_args()
    controls(*(inventory_rust(ROOT / "Cargo.toml", package=p, target_dir=args.target.resolve())
               for p in ("scylla", "scylla-cql")))
    print("Rejected altered operations, self-resuming suspensions and swapped reader outcomes")
