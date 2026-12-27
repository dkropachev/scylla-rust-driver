"""Require meaningful faults to fail after source selection, independently of hashes."""

from copy import deepcopy

from attempt_consistency import (
    EXECUTE, OPTION, QUERY, _Inputs, _connection, _dispatch, _entry, _fiber, _selection_source, _settings, _units,
)
from downgrade import CALLBACK, CONSISTENCY, MODULE, _check, decisions, reductions
import page_consistency as pager
from timeout_evidence import ROLES, _selection


def check_attempt_rejections(driver):
    units = _units(driver)
    rejected = {}

    def reject(name, check, *args):
        try:
            check(*args)
        except ValueError as error:
            rejected[name] = str(error)
            return
        raise AssertionError("accepted " + name)

    source = _selection_source(driver)
    for target, replacement in (
        ("statement_config.is_idempotent", "!statement_config.is_idempotent"),
        ("execution_profile.serial_consistency", "None"),
        ("execution_profile.consistency", "Consistency::One"),
        ("statement_config\n            .retry_policy", "None::<Arc<dyn RetryPolicy>>"),
    ):
        reject("override-" + target.rsplit(".", 1)[-1], _selection, source.replace(target, replacement))
    definitions = {u["source_receipt"]["def_path"]: u for u in driver["profiles"][0]["definitions"]}
    receipts = {k: u["source_receipt"] for k, u in definitions.items()}
    setter = "statement::unprepared::Statement::set_serial_consistency"
    broken = deepcopy(receipts[setter])
    some, = [s for s in broken["effects"]["blocks"][0]["statements"]
             if isinstance(s.get("value"), dict) and s["value"].get("variant") == "Some"]
    some["value"].update(variant="None", fields=[])
    reject("explicit-clear-inherits", _settings, {**receipts, setter: broken})

    callback = definitions[CALLBACK + "decide_should_retry"]["source_receipt"]["effects"]

    def mutate(name, match, replace, *, level=False):
        graph = deepcopy(definitions[MODULE + "max_likely_to_work_cl"]["source_receipt"]["effects"]
                         if level else callback)
        stmt = next(s for b in graph["blocks"] for s in b["statements"] if "value" in s and match(s))
        replace(stmt)
        reject(name, _check, graph, reductions() if level else decisions(), definitions)

    mutate("forbidden-retry", lambda s: s["value"] == {"copy": [2, ".is_idempotent"]},
           lambda s: s.update(value=True))
    mutate("replenish", lambda s: s["dest"] == [1, "*", ".was_retry"], lambda s: s.update(value=False))

    def variant(name, before, after, **kwargs):
        mutate(name, lambda s: isinstance(s["value"], dict) and s["value"].get("variant") == before,
               lambda s: s["value"].update(variant=after), **kwargs)

    variant("same-instead-of-next", "RetryNextTarget", "RetrySameTarget")
    variant("return-error-after-ignore", "IgnoreWriteError", "DontRetry")
    variant("wrong-downgrade", "Two", "One", level=True)

    runner = deepcopy(units["wrapper"]["coroutines"][1])
    guard, = [b for b in runner["blocks"] if b.get("facts", {}).get("boolean")]
    denied, = guard["cases"]
    denied["target"], guard["otherwise"] = guard["otherwise"], denied["target"]
    guard["successors"] = [denied["target"], guard["otherwise"]]
    reject("speculate-when-not-idempotent", _dispatch, runner)

    # Feed the callback a different value than the one used for the attempt.
    original, = units["fiber"]["coroutines"]
    for name, field, op in (("changed-flag", ".is_idempotent", "copy"), ("changed-policy", ".retry_policy", "ref")):
        modified = deepcopy(original)
        value, = [s["value"] for b in modified["blocks"] for s in b.get("facts", {}).get("assignments", [])
                  if isinstance(s.get("value"), dict) and field in s["value"].get(op, [])]
        value[op][value[op].index(field)] = ".other"
        reject(name, _fiber, modified)

    modified = deepcopy(original)
    blocks = modified["poll_blocks"]
    resume, = [c["target"] for c in blocks[0]["cases"] if c["value"] == 3]
    root = blocks[0]["ownership"]["statements"][-2][1]
    blocks[resume]["ownership"]["statements"].append(["assign", [root, 6, 3], [["read", [root, 6, 0]]]])
    reject("reset-on-repoll", _fiber, modified)

    for i, route in enumerate(("same", "next")):
        modified = deepcopy(original)
        flow = _Inputs(modified)
        initial, = [s["value"] for s in modified["blocks"][0]["facts"]["assignments"]
                    if isinstance(s.get("value"), dict) and ".consistency" in s["value"].get("copy", [])]
        b = [b for b in flow.blocks if b.get("callee") == OPTION + "unwrap_or"][i]
        b["facts"]["args"][1] = initial
        reject("reset-on-" + route, _fiber, modified)

    for kind in ("query", "execute", "batch_body"):
        frames = deepcopy(units[kind]["coroutines"])
        serial, = [s for b in frames[0]["blocks"] for s in b.get("facts", {}).get("assignments", [])
                   if isinstance(s.get("value"), dict) and ".serial_consistency" in s["value"].get("copy", [])]
        serial["value"] = {"type": "std::option::Option", "variant": "None", "fields": []}
        reject("lose-serial-" + kind, _entry, frames, kind, units)

    for kind in (QUERY, EXECUTE, "batch"):
        frame = deepcopy(units[kind]["coroutines"][0])
        record = "Batch" if kind == "batch" else "query::QueryParameters"
        _, fields = _Inputs(frame).record("scylla_cql::frame::request::" + record)
        fields[3 if kind == "batch" else 1] = {"type": "std::option::Option", "variant": "None", "fields": []}
        reject("lose-serial-frame-" + kind, _connection, frame, kind)
    pages = pager._units(driver)
    for role in ("query_pages", "prepared_pages"):
        for i, name in ((1, "first"), (3, "next")):
            broken = deepcopy(pages[role])
            body = _Inputs(broken["coroutines"][i])
            if role == "query_pages":
                fields = body.call(ROLES[QUERY])["facts"]["args"]
                serial = 3
            else:
                _, fields = body.record("network::connection::ExecuteArgs")
                serial = -4
            dest, = fields[serial]["move"]
            assignment, = [s for b in body.blocks for s in b.get("facts", {}).get("assignments", [])
                           if s.get("dest") == [dest]]
            assignment["value"] = {"type": "std::option::Option", "variant": "None", "fields": []}
            reject(role + "-lose-serial-" + name, pager._entry, {**pages, role: broken}, role)

    broken = deepcopy(pages["session_page"])
    page = _Inputs(broken["coroutines"][0])
    _, fields = page.record("client::execution::RequestExecutionParams")
    dest, = fields[1]["move"]
    assignment, = [s for b in page.blocks for s in b.get("facts", {}).get("assignments", [])
                   if s.get("dest") == [dest]]
    assignment["value"] = {"type": CONSISTENCY, "variant": "One", "fields": []}
    reject("page-starts-at-wrong-level", pager._per_page, {**pages, "session_page": broken})

    broken = deepcopy(pages["process_next_page"])
    state = [1, "*", ".paging_state"]
    change = next(s for b in broken["effects"]["blocks"] for s in b["statements"] if s.get("dest") == state)
    change["dest"][-1] = ".consistency"
    change["value"] = {"type": CONSISTENCY, "variant": "One", "fields": []}
    reject("page-leaks-downgrade", pager._per_page, {**pages, "process_next_page": broken})

    broken = deepcopy(pages["pager"]["effects"])
    field = next(s for b in broken["blocks"] for s in b["statements"]
                 if s.get("value") == {"ref": [2, "*", ".retry_policy"]})
    field["value"]["ref"][-1] = ".load_balancing_policy"
    reject("page-ignores-policy", pager._settings, broken)

    broken = deepcopy(pages["wrapper"])
    plain = _Inputs(broken["coroutines"][1])
    _, fields = plain.record("client::execution::ExecuteRequestContext")
    plain.definition(plain.origin(fields[0])[0])["variant"] = "Some"
    reject("page-reuses-policy-session", pager._per_page, {**pages, "wrapper": broken})
    return rejected
