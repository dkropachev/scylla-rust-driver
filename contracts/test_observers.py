"""Withdraw individual source facts after selecting the reviewed definitions."""

from copy import deepcopy

import attempt_consistency as attempts
import page_consistency as pages
from observer_events import CONTEXT, HISTORY, PARAMS, _project, _request
from observers import match_edges
from profile_snapshot import CONFIG, OPTION, Definitions, _configure, _pager
from timeout_evidence import ROLES, _selection


def check_observer_rejections(driver, metrics):
    defs = Definitions(driver, metrics)
    units = attempts._units(driver)
    failures = {}

    def reject(label, check, *args):
        try:
            check(*args)
        except ValueError as exc:
            failures[label] = str(exc)
            return
        raise AssertionError("accepted " + label)

    def find(blocks, callee):
        block, = [b for b in blocks if b.get("callee") == callee]
        return block

    connect = defs.units["client::session::Session::connect"]
    broken = deepcopy(connect)
    guard = find(broken["source_receipt"]["coroutines"][0]["blocks"], CONFIG + "validate")
    guard["callee"] = CONFIG + "disabled"
    profile = driver["profiles"][0]
    definitions = [broken if u is connect else u for u in profile["definitions"]]
    reject("validation-bypass", _configure, {**driver, "profiles": [{**profile, "definitions": definitions}]}, defs)

    reject("mismatched-feature-set", Definitions, driver, not metrics)
    selection = defs.source(ROLES["select"])
    reject("wrong-timeout-precedence", _selection,
           selection.replace("statement_config\n            .request_timeout\n            .or(execution_profile.request_timeout)",
                             "execution_profile.request_timeout.or(statement_config.request_timeout)"))
    paged = pages._units(driver)
    pager = deepcopy(paged["pager"])
    find(pager["effects"]["blocks"], OPTION + "or")["args"].reverse()
    reject("reversed-page-fallback", _pager, {**paged, "pager": pager})

    page = deepcopy(paged["session_page"])
    reads = [s["value"]["copy"] for b in page["coroutines"][0]["blocks"] if not b["cleanup"]
             for s in b["facts"]["assignments"] if isinstance(s.get("value"), dict)
             and s["value"].get("copy", [])[-1:] == [".request_timeout"]]
    saved, = reads
    saved[-1] = ".reloaded_timeout"
    reject("page-reloaded-remap", _pager, {**paged, "session_page": page})

    wrapper = deepcopy(units["wrapper"])
    blocks = wrapper["coroutines"][0]["blocks"]
    success = find(blocks, HISTORY + "log_request_success")
    index = success["normal"]
    following, = blocks[index]["successors"]
    blocks[index] = {**deepcopy(success), "block": index, "normal": following,
                     "successors": [following, *success["successors"][1:]]}
    reject("duplicate-request-completion", _request, wrapper)

    fiber = deepcopy(units["fiber"]["coroutines"][0])
    failed = find(fiber["blocks"], CONTEXT + "log_attempt_error")
    args = failed["facts"]["args"]
    args[1], args[2] = args[2], args[1]
    reject("wrong-attempt-id", _project, fiber)

    fiber = deepcopy(units["fiber"]["coroutines"][0])
    total = find(fiber["blocks"], PARAMS + "inc_total_queries")
    total["facts"]["assignments"][-1]["value"]["ref"][-1] = ".unrelated_params"
    reject("wrong-metric-sink", _project, fiber)

    fiber = deepcopy(units["fiber"]["coroutines"][0])
    traced, = [c for c in fiber["closures"] if any(b.get("callee") == "tracing::Span::enter" for b in c["blocks"])]
    poll = find(traced["effects"]["blocks"], "futures::Future::poll")
    poll["args"].reverse()
    reject("wrong-traced-poll", _project, fiber)
    if metrics:
        # Remove the success event on the metrics build alone. Keep the
        # downstream edge reachable so a mere sink-count check cannot suffice.
        edges = _project(units["fiber"]["coroutines"][0])
        changed = edges - {("latency", "success"), ("success", "feedbackOk")}
        changed.add(("latency", "feedbackOk"))
        reject("metrics-only-missing-success", match_edges, edges, changed)
    return failures
