"""Reject bad control flow and data flow after source selection."""

from copy import deepcopy

from execution_limits import NAMES, SUPPORTED, _config, _counter, _entry, _frame, _gate, _outer, _select


def check_limit_rejections(driver):
    units = _select(driver, NAMES, SUPPORTED)
    rejected = {}

    def reject(label, check, *args):
        try:
            check(*args)
        except ValueError as exc:
            rejected[label] = str(exc)
            return
        raise AssertionError("accepted " + label)

    for key, op in (("factory", "AddWithOverflow"), ("admit", "SubWithOverflow")):
        unit = deepcopy(units[key])
        graph = unit["effects"]
        if key == "factory":
            graph = graph["closures"][0]["effects"]
        change, = [s["value"] for b in graph["blocks"] for s in b.get("statements", ())
                   if isinstance(s.get("value"), dict) and s["value"].get("operation") == op]
        change["args"][1] = {"u64": 2 if key == "factory" else 0}
        reject("extra-credit-" + key, _counter, {**units, key: unit})

    for role in ("fiber", "wire_batch", "execute_raw_with_consistency"):
        unit = deepcopy(units[role])
        blocks = _frame(unit)["blocks"]
        gate, = [b for b in blocks if b.get("callee") == NAMES["admit"]]
        switch = blocks[gate["normal"]]
        # An exhausted counter now also enters the success route.
        switch["cases"][0]["target"] = switch["successors"][0] = switch["otherwise"]
        reject("bypass-" + role, _gate, role, {**units, role: unit})

    fiber = deepcopy(units["fiber"])
    clone = next(b for b in _frame(fiber)["blocks"]
                 if b.get("facts", {}).get("collection_impl", {}).get("name") == NAMES["clone"])
    clone["facts"]["assignments"][-1]["value"]["ref"][-1] = ".independent_budget"
    reject("separate-fiber-budget", _gate, "fiber", {**units, "fiber": fiber})

    outer = deepcopy(_frame(units["outer"]))
    blocks = outer["poll_blocks"]
    timer, = [b for b in blocks if b.get("callee") == "tokio::time::timeout"]
    resume, = [c for c in blocks[0]["cases"] if c["value"] == 4]
    blocks[resume["target"]]["successors"] = [timer["block"]]
    reject("reset-deadline-on-repoll", _outer, outer)

    batch = deepcopy(units["batch"])
    wrapper, = [b for b in _frame(batch)["blocks"] if b.get("callee") == NAMES["outer"]]
    wrapper["facts"]["args"].reverse()
    reject("wrong-outer-timeout", _entry, batch, "ExecutionError")

    connect = deepcopy(units["connect"])
    lifetime, = [s["value"]["copy"] for b in _frame(connect)["blocks"]
                 for s in b.get("facts", {}).get("assignments", ()) if ".orphan_lifetime" in str(s)]
    lifetime[-1] = ".max_request_duration"
    reject("ignore-orphan-age", _config, {**units, "connect": connect})
    return rejected
