"""Replay deadline routes and negative compiler paths on an ordinary scylla bundle."""

import argparse
from copy import deepcopy
import json
from pathlib import Path

from cpp_contracts.rust_frontend.refinement import make_obligations
from cpp_contracts.verification.trace import check_concrete_progress

from async_paths import Path as PollPath, require
from timeout_evidence import ROOT, _drops, _elapsed, _paths, _selection, _wrapper, inspect_timeout
from timeout_refinement import _relation, omissions


def _reject(test, *args):
    try:
        test(*args)
    except ValueError:
        return
    raise AssertionError("accepted invalid " + test.__name__)


def check_rejections(bundle):
    units, frames, sources, evidence = inspect_timeout(bundle)
    selection = units["select"]["source"]
    source = (ROOT / selection["begin"]["file"]).read_bytes().replace(b"\r\n", b"\n")
    text = source[selection["begin"]["offset"]:selection["end"]["offset"]].decode()
    _reject(_selection, text.replace("statement_config\n            .request_timeout", "execution_profile.request_timeout"))
    _reject(_selection, text.replace(".or(execution_profile.request_timeout)", ".or(None)"))

    # Mutate *before* freshness checking. Even a newly compiled wrong
    # timeout must fail the symbolic argument and result checks.
    for change in ("bypass", "duration", "child"):
        frame = deepcopy(frames["wrapper"])
        call, = [b for b in frame["blocks"] if b.get("callee") == "tokio::time::timeout"]
        args = call["facts"]["args"]
        if change == "bypass":
            call.update(callee="tokio::time::sleep")
        elif change == "duration":
            args[0] = args[1]
        else:
            args[1] = args[0]
        _reject(_decode_wrapper, frame, frames["runner"])

    for change in ("duration", "error"):
        frame = deepcopy(frames["wrapper"])
        handler, = [c for c in frame["closures"] if c["def_path"].endswith("::{closure#2}")]
        op, = [op for b in handler["blocks"] if not b["cleanup"] for op in b["facts"]["assignments"]
               if isinstance(op.get("value"), dict) and op["value"].get("variant") == "RequestTimeout"]
        if change == "duration":
            op["value"]["fields"] = [{"move": [2]}]
        else:
            op["value"]["variant"] = "EmptyPlan"
        _reject(_elapsed, frame)

    fiber, = deepcopy(units["fiber"]["source_receipt"]["coroutines"])
    for row in fiber["drop_blocks"]:
        if row.get("drop_type") in ("QueryFut", "std::pin::PinMacroHelper<QueryFut>"):
            row.update(field=0)
    _reject(_drops, fiber, "fiber")

    drops = {"queued-drop": "no-id", "lock-insert": "orphan", "lock-free": "clear"}
    for timed, name in ((True, "timeout"), (False, "untimed")):
        spec = make_obligations(**_relation(sources, evidence, {}, drops, timed))
        missing = omissions(spec, name)
        require(("network" in spec["premises"]) != timed, "wrong network premise")
        require(("RequestTimeout" in spec["concrete"]["terminal"]) == timed, "wrong result domain")
        required = {"clock", "timer", "scheduler", "cooperative"} if timed else {
            "plan", "keyspace", "capacity", "network", "clock", "scheduler", "wake", "cooperative", "auxiliary"}
        require(missing.keys() == required, "missing omission")
        if timed:
            # A broken adapter that silently rearms the timer forever must
            # fail even with all four external progress assumptions.
            spec["concrete"]["transitions"]["rearm"] = {
                "from": "race", "to": "waiting", "event": "restart", "operation": "frame.wrapper"}
            for justice in spec["concrete"]["fairness"].values():
                justice.append("rearm")
            violation = check_concrete_progress(spec, name)
            require(violation["status"] == "violated" and violation["cycle"], "deadline reset accepted")


def _decode_wrapper(frame, runner):
    for row in _paths(frame):
        _wrapper(PollPath(row), frame, runner)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("bundle", type=Path)
    check_rejections(json.loads(parser.parse_args().bundle.read_text()))
