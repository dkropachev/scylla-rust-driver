"""Perturb compiler evidence inside the accounting checks, after source selection."""

from copy import deepcopy

from cpp_contracts.rust_frontend.refinement import rust_source

from retry_accounting import (
    DEFAULT_SESSION, FACTORIES, RETRY, _drops, _factory, _fiber, _helpers, _units, check_launch, select_launch,
)
from timeout_evidence import ROOT
from speculation_refinement import _correspondence


def check_retry_rejections(driver):
    units = _units(driver)
    rejected = {}

    def reject(name, check, *args):
        try:
            check(*args)
        except ValueError as error:
            rejected[name] = str(error)
            return
        raise AssertionError("accepted " + name)

    # Exercise body and compiler target checks separately. A source
    # freshness failure cannot satisfy either of these controls.
    definitions = {u["source_receipt"]["def_path"]: u for u in driver["profiles"][0]["definitions"]}
    constructor = definitions[DEFAULT_SESSION + "::new"]
    for module, (name, value, _) in FACTORIES.items():
        factory = definitions[f"<policies::retry::{module}::{name}Policy as {RETRY}RetryPolicy>::new_session"]
        begin, end = (factory["source"][key] for key in ("begin", "end"))
        text = (ROOT / begin["file"]).read_bytes().replace(b"\r\n", b"\n")
        body = text[begin["offset"]:end["offset"]].decode()
        dependencies = deepcopy(factory["dependencies"])
        _factory(module, body, dependencies, constructor)
        other = "fallthrough" if module == "default" else "default"
        reject(module + "-wrong-session", _factory, module, body.replace(value, FACTORIES[other][1]),
               dependencies, constructor)
        if module == "default":
            dependencies[0]["target_id"] = factory["target_id"]
        else:
            dependencies.insert(0, dict(kind="internal", qualified_name=constructor["qualified_name"]))
        reject(module + "-wrong-dependency", _factory, module, body, dependencies, constructor)

    session = deepcopy(units["session"])
    session["effects"]["blocks"][0]["callee"] = "std::option::Option::<T>::insert"
    reject("replace-session", _helpers, {**units, "session": session})

    original, = units["fiber"]["coroutines"]
    frame = deepcopy(original)
    blocks = frame["poll_blocks"]
    # Retain a valid exhaustive switch but reverse the two retry routes.
    switch, = [b for b in blocks if len(b.get("cases", [])) == 4]
    a, b = switch["cases"][:2]
    a["target"], b["target"] = b["target"], a["target"]
    switch["successors"][:2] = [a["target"], b["target"]]
    reject("next-without-advance", _fiber, frame, units)

    frame = deepcopy(original)
    blocks = frame["poll_blocks"]
    resume, = [c["target"] for c in blocks[0]["cases"] if c["value"] == 3]
    root = blocks[0]["ownership"]["statements"][-2][1]
    blocks[resume]["ownership"]["statements"].append(["assign", [root, 6, 1], []])
    reject("replenish-on-repoll", _fiber, frame, units)

    _, original, helpers = select_launch(driver)
    debit = deepcopy(helpers["debit"]["source_receipt"])
    store, = [s for b in debit["effects"]["blocks"] for s in b["statements"] if s.get("dest") == [1, "*"]]
    store["value"] = {"copy": [1, "*"]}
    reject("launch-without-debit", check_launch, debit, helpers["boxed"]["source_receipt"],
           rust_source(driver, helpers["ignored"]))

    _, evidence = _correspondence(original)
    for kind in ("poll_blocks", "drop_blocks"):
        frame = deepcopy(original)
        drops = [b for b in frame[kind] if b["kind"] == "drop" and not b["cleanup"]
                 and b["ownership"]["term"]["drop"][1:] == [3, 3]]
        member, = drops
        member["ownership"]["term"]["drop"][-1] = 4
        reject("detach-on-" + kind, _drops, frame, evidence["ready"])
    return rejected
