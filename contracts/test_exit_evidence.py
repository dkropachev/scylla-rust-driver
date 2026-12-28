"""Mutate the selected production compiler graphs before replay."""

from copy import deepcopy

from cpp_contracts.rust_frontend.cleanup import _routes, frame_claim, glue_claim

from async_paths import require


def controls(profile, units, selected):
    from exit_evidence import CHANNEL, DIAL, check_channel, registration_methods
    from task_registration import TRACK, registration

    failures = {}

    def reject(label, operation, reason):
        try:
            operation()
        except ValueError as exc:
            require(reason in str(exc), "unexpected rejection for " + label + ": " + str(exc))
            failures[label] = str(exc)
            return
        raise AssertionError("accepted " + label)

    wrong = deepcopy(units)
    wake, = [b for b in wrong["close"]["effects"]["blocks"] if b.get("callee") == "std::task::Waker::wake"]
    wake["callee"] = "std::mem::drop"
    reject("lost wake", lambda: check_channel(wrong), "peer waker discarded")

    shim = selected["client::pager::PageReceiver"]
    flow = deepcopy(profile["instances"][shim]["glue_flow"])
    first = flow["blocks"][0]
    second = flow["blocks"][first["normal"]]
    second["field"] = first["field"]
    reject("double release", lambda: glue_claim(flow), "double release")

    frame, = deepcopy(units["send"]["coroutines"])
    drop, = [b for b in frame["drop_blocks"] if "field" in b]
    drop.update(kind="goto", successors=[drop["normal"]])
    flows = profile["definitions"][selected[CHANNEL["send"]]]["boundaries"]["exit_flow"]
    reject("omitted destructor", lambda: frame_claim(frame, flows), "live resources")

    poll = deepcopy(profile["definitions"][selected[DIAL]]["boundaries"]["exit_flow"][0])
    assertion = next(b for b in poll if b["kind"] == "assert")
    assertion["unwind"] = assertion["normal"]
    reject("unaccounted panic", lambda: _routes(poll), "unaccounted panic edge")

    methods = registration_methods(profile)
    trace = registration(methods)
    for action, (guard, unlock) in trace["cleanup"].items():
        # Redirect both projections to unlock first. Agreement of projections
        # alone must not be enough to establish the abort obligation.
        changed = deepcopy(methods)
        _, spawn = changed[TRACK]
        pc = trace["path"][action]
        block = spawn["cleanup_effects"]["blocks"][pc]
        edge = spawn["boundaries"]["exit_flow"][0][pc]
        block["successors"] = edge["successors"] = [edge["normal"], unlock]
        edge["unwind"] = unlock
        reject("skipped guard on " + action, lambda: registration(changed), "wrong registration drop")

    changed = deepcopy(methods)
    _, spawn = changed[TRACK]
    guard, _ = trace["cleanup"]["insert"]
    spawn["cleanup_effects"]["blocks"][guard]["local"] += 1
    reject("wrong guard", lambda: registration(changed), "wrong registration drop")

    changed = deepcopy(methods)
    _, spawn = changed[TRACK]
    handoff = spawn["cleanup_effects"]["blocks"][trace["handoff"]]
    transfer = next(s for s in handoff["statements"] if s.get("dest") == [0])
    field, = transfer["value"]["fields"]
    field["copy"] = field.pop("move")
    reject("copied abort guard", lambda: registration(changed), "guard was not moved")
    return failures
