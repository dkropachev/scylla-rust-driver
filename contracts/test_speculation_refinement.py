"""Exercise the production speculative loop, selector and unbounded termination proof."""

import argparse
from copy import deepcopy
import json
from pathlib import Path

from cpp_contracts.rust_frontend.refinement import check_obligations, make_obligations, rust_source
from cpp_contracts.verification import ProofTools
from cpp_contracts.verification.check import file_hash
from cpp_contracts.verification.trace import check_concrete_progress

from speculation_refinement import (
    ACTIONS, _correspondence, _helpers, _select, _witnesses, derive_speculation, verify_speculation,
)


def _call(blocks, suffix):
    block, = [b for b in blocks if b.get("callee", "").endswith(suffix)]
    return block


def check_rejections(bundle):
    """Mutate decoded MIR before freshness checks can mask a missed semantic error."""
    _, original, helpers = _select(bundle)
    rejected = {}

    def reject(name, run):
        try:
            run()
        except ValueError as error:
            rejected[name] = str(error)
            return
        raise AssertionError(f"accepted {name}")

    debit = deepcopy(helpers["debit"]["source_receipt"])
    write, = [s for b in debit["effects"]["blocks"] for s in b.get("statements", [])
              if s.get("dest") == [1, "*"]]
    write["value"] = {"copy": [1, "*"]}
    reject("launch-without-debit", lambda: _helpers(
        debit, helpers["boxed"]["source_receipt"], rust_source(bundle, helpers["ignored"])))

    frame = deepcopy(original)
    reserve = _call(frame["blocks"], "::reserve_retry")
    switch = frame["blocks"][reserve["normal"]]
    reset, = [b for b in frame["blocks"] if b.get("callee") == "tokio::time::sleep"
              and b["block"] > reserve["block"]]
    switch["cases"][0]["target"] = reset["block"]
    switch["successors"][0] = reset["block"]
    reject("rearm-spent-timer", lambda: _correspondence(frame))

    frame = deepcopy(original)
    _call(frame["blocks"], "::select_next_some")["callee"] = "futures::StreamExt::peekable"
    reject("missing-removal", lambda: _correspondence(frame))

    frame = deepcopy(original)
    select = _call(frame["blocks"], "::select_next_some")
    timer = select["facts"]["assignments"][2]["value"]
    select["facts"]["assignments"][-1]["value"] = timer
    reject("wrong-task-set", lambda: _correspondence(frame))

    frame = deepcopy(original)
    reserve = _call(frame["poll_blocks"], "::reserve_retry")
    reserve["ownership"]["statements"][-2][2][0][1][-1] = 2
    reject("debit-another-slot", lambda: _correspondence(frame))

    frame = deepcopy(original)
    resume, = [c["target"] for c in frame["poll_blocks"][0]["cases"] if c["value"] == 3]
    base = frame["poll_blocks"][0]["ownership"]["statements"][-2][1]
    frame["poll_blocks"][resume]["ownership"]["statements"].append(["assign", [base, 3, 1], []])
    reject("reset-budget-on-resume", lambda: _correspondence(frame))

    frame = deepcopy(original)
    parent, = [c for c in frame["closures"] if c["def_path"] == frame["def_path"] + "::{closure#0}"]
    task, = [c for c in frame["closures"] if c["def_path"] == parent["def_path"] + "::{closure#1}"]
    detail, = [c for c in parent["effects"]["closures"] if c["def_path"] == task["def_path"]]
    args = _call(task["blocks"], "::map")["facts"]["args"]
    args[1]["function"] = frame["def_path"] + "::__PrivResult::_0"
    for graph in (detail["effects"], task["effects"]):
        _call(graph["blocks"], "::map")["args"] = args
    reject("task-as-timer", lambda: _correspondence(frame))

    frame = deepcopy(original)
    frame.pop("closures")
    try:
        _correspondence(frame)
    except KeyError as error:
        rejected["absent-closure"] = str(error)
    else:
        raise AssertionError("accepted absent closures")
    return rejected


def check_speculation(bundle, tools):
    inputs = derive_speculation(bundle, tools)
    spec = make_obligations(**inputs)
    plan = check_obligations(spec, **{k: inputs[k] for k in ("sources", "operations", "claims", "premises")})
    assert plan["status"] == "complete", plan
    assert check_concrete_progress(spec, "selection")["status"] == "checked"
    edges = spec["concrete"]["transitions"]
    assert set(k for k, v in edges.items() if v["from"] == "selected") == ACTIONS.keys()
    assert {k for k, v in edges.items() if v["to"] == "returned"} == {
        "return-result", "ignored-done", "exhausted-done"}
    witnesses = _witnesses(spec)
    assert set(witnesses) == {"clock", "attempt", "wake", "delivery", "executor"}
    for name, witness in witnesses.items():
        assert witness["status"] == "violated" and witness["cycle"]
        assert set(witness["justice"]) == witnesses.keys() - {name}
    assert witnesses["clock"]["stalled"] == dict(retries=1, tasks=0, armed=True)
    assert witnesses["attempt"]["stalled"] == dict(retries=0, tasks=1, armed=False)
    return check_rejections(bundle)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("bundle", type=Path)
    parser.add_argument("--kernels", type=Path)
    parser.add_argument("--lock", type=Path)
    args = parser.parse_args()
    bundle = json.loads(args.bundle.read_text())
    tools = {"runner": file_hash(__file__)}
    negatives = check_speculation(bundle, tools)
    print(f"{len(negatives)} broken bindings rejected")
    if args.kernels:
        if not args.lock:
            parser.error("supply --lock with --kernels")
        proof = ProofTools(Path("/opt/rattle/rattle"), Path("/usr/local/bin/antt"),
                           Path("/usr/local/bin/antt-core"), Path("/usr/local/bin/bazel"))
        report = verify_speculation(bundle, args.lock, args.kernels, proof, tools)["speculation"]
        if not report["passed"]:
            raise SystemExit(report["reason"])
        print("speculation", report["source_correspondence"], report["fingerprint"])


if __name__ == "__main__":
    main()
