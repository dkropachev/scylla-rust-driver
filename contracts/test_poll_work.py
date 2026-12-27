"""Negative traces against the ordinary request compiler graphs."""

from copy import deepcopy

from poll_work import BODIES, BUDGETED, REVIEW, _budget, _frame, _select, _side_effects
from timeout_evidence import REVIEWED, ROLES, _drops


def check_poll_rejections(driver, live):
    units = {**_select(driver, ROLES, REVIEWED), **_select(driver, BODIES, REVIEW)}
    rejected = {}

    def reject(name, check, *args):
        try:
            check(*args)
        except ValueError as error:
            rejected[name] = str(error)
            return
        raise AssertionError("accepted " + name)

    # Change effects before the correspondence check. A source hash
    # mismatch cannot explain any of the rejections in this suite.
    _budget(units)
    for change in ("lost wake", "no debit"):
        poll = deepcopy(units["poll"])
        blocks = poll["effects"]["blocks"]
        if change == "lost wake":
            wake, = [b for b in blocks if b.get("callee") == "std::task::Waker::wake_by_ref"]
            wake["callee"] = "std::mem::drop"
        else:
            sub, = [s["value"] for b in blocks for s in b["statements"] if isinstance(s.get("value"), dict)
                    and s["value"].get("operation") == "SubWithOverflow"]
            sub["args"][1] = {"u8": 0}
        reject(change, _budget, {**units, "poll": poll})

    for role in sorted(BUDGETED):
        original, = units[role]["coroutines"]
        checked = _frame(role, original, units, live)
        state = checked["checkpoint"]
        (_, ready), = checked["cuts"]
        new, = [b["block"] for b in original["poll_blocks"] if b.get("callee") == BODIES["new"]]
        for tail, head in checked["backedges"]:
            for change, target in (("bypass", ready), ("reset", new)):
                frame = deepcopy(original)
                block = frame["poll_blocks"][tail]
                block["successors"][block["successors"].index(head)] = target
                if block.get("normal") == head:
                    block["normal"] = target
                reject(f"{role} {change} bb{tail}", _frame, role, frame, units, live)

        frame = deepcopy(original)
        frame["poll_blocks"][state["pending_return"]]["saved_variant"] = 0
        reject(role + " lost continuation", _frame, role, frame, units, live)
        frame = deepcopy(original)
        entry, = [s["drop_entry"] for s in frame["dispatch"]["states"] if s["variant"] == state["variant"]]
        frame["drop_blocks"][entry]["successors"] = [entry]
        reject(role + " cyclic drop", _frame, role, frame, units, live)
        if role == "fiber":
            frame = deepcopy(original)
            _, first, _ = _drops(frame, role)[0]
            frame["drop_blocks"][first]["drop_type"] = "QueryFut"
            reject("wrong checkpoint owner", _drops, frame, role)

    _side_effects(units)
    role = "await_schema_agreement_with_required_node"
    handler = deepcopy(units[role])
    frame, = handler["coroutines"]
    timer, = [b for b in frame["poll_blocks"] if b.get("callee") == "tokio::time::timeout"]
    inputs = timer["ownership"]["inputs"]
    inputs[1] = inputs[0]
    reject("wrong schema timeout child", _side_effects, {**units, role: handler})

    role = "read_node_schema_version"
    frame, = deepcopy(units[role]["coroutines"])
    (tail, _), = _frame(role, frame, units, live)["backedges"]
    start, = [b for b in frame["poll_blocks"] if b.get("callee") == "std::iter::IntoIterator::into_iter"]
    frame["poll_blocks"][tail]["successors"] = [start["block"]]
    reject("restart schema connection iterator", _frame, role, frame, units, live)

    role = "execute_raw_with_consistency"
    frame, = deepcopy(units[role]["coroutines"])
    checked = _frame(role, frame, units, live)
    (tail, _), = checked["backedges"]
    flag, = [s for s in frame["poll_blocks"][tail]["ownership"]["statements"]
             if s[0] == "assign" and s[2] == [["bool", True]]]
    guard, = [b for b in frame["poll_blocks"] if b["kind"] == "switch"
              and any(s[0] == "assign" and s[2] == [["read", flag[1]]] for s in b["ownership"]["statements"])]
    guard["cases"][0]["target"], guard["otherwise"] = guard["otherwise"], guard["cases"][0]["target"]
    reject("unlimited reprepare", _frame, role, frame, units, live)
    return rejected
