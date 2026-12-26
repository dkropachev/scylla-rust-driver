"""Normal MIR paths for slot registration, notification and teardown."""

from cpp_contracts.rust_frontend.synchronization import check_mutex_guards, check_order
from async_paths import speculation_paths, submission_paths

MODULE = "network::connection::stream_slots::"
SLOT = "call:" + MODULE + "StreamSlots::slot"
RELEASE = "call:" + MODULE + "StreamSlots::release"
ORDER = {
    "StreamSlots::slot": [("once-init", "return")],
    "StreamSlots::allocate": [(SLOT, "mutex-lock", "fence-seqcst", "once-read"),
                              ("once-read", "mutex-drop")],
    "StreamSlots::fail_all": [("once-init", "fence-seqcst", "return"),
                              ("once-init", "fence-seqcst", "mutex-lock"),
                              ("mutex-lock", "mutex-drop", "wake")],
    "StreamSlots::complete": [("once-read", "mutex-lock", "mutex-drop", "wake"),
                              ("mutex-lock", "mutex-drop", RELEASE)],
    "AllocatedStream::<'_>::poll_response": [(SLOT, "mutex-lock", "context-waker"),
                                            ("mutex-lock", "mutex-drop")],
    "AllocatedStream<'_> as std::ops::Drop>::drop": [(SLOT, "mutex-lock", "mutex-drop", RELEASE)],
}


def slot_order(inventory):
    checks, guards = [], []
    for method, sequences in ORDER.items():
        unit, = [u for u in inventory["profiles"][0]["definitions"]
                 if u["qualified_name"].endswith(MODULE + method)]
        graph = unit["source_receipt"]["effects"]
        if any("mutex-lock" in seq for seq in sequences):
            guards.append(dict(check_mutex_guards(graph), target_id=unit["target_id"],
                               unit_fingerprint=unit["unit_fingerprint"]))
        for sequence in sequences:
            result = check_order(unit["source_receipt"]["synchronization"], sequence,
                                 persistent=sequence[-1] == "mutex-lock")
            checks.append(dict(result, method=unit["qualified_name"], target_id=unit["target_id"],
                               unit_fingerprint=unit["unit_fingerprint"]))
    return {"scope": "normal MIR paths", "checks": checks, "guards": guards,
            "passed": all(c["status"] == "checked" for c in checks + guards)}


def launch_order(inventory):
    from cpp_contracts.rust_frontend.suspension import check_reservations

    def find(name):
        unit, = [u for u in inventory["profiles"][0]["definitions"]
                 if u["qualified_name"] == "scylla::policies::speculative_execution::" + name]
        return unit

    reserve = find("reserve_retry")
    execute = find("execute")
    frame, = execute["source_receipt"]["coroutines"]
    push, = {b["def_hash"] for b in frame["blocks"]
             if b.get("callee") == "futures::stream::FuturesUnordered::<Fut>::push"}
    result = check_reservations(frame, reserve["source_receipt"]["def_hash"], push, initial=1)
    paths = speculation_paths(frame)
    return dict(result, paths=paths, caller=execute["target_id"], reserve_target=reserve["target_id"],
                caller_fingerprint=execute["unit_fingerprint"], passed=result["status"] == "checked" and paths["passed"])


def completion_paths(inventory):
    """Compare all normal paths from the guarded take with the slot protocol."""
    units = inventory["profiles"][0]["definitions"]
    complete, = [u for u in units if u["qualified_name"] == "scylla::" + MODULE + "StreamSlots::complete"]
    default, = [u for u in units if u["qualified_name"] ==
                "scylla::<" + MODULE + "SlotState as std::default::Default>::default"]
    receipt = complete["source_receipt"]
    take = receipt["guarded_take"]
    constructor = default["source_receipt"]["constructor"]
    result = {"method": complete["target_id"], "method_fingerprint": complete["unit_fingerprint"],
              "default_fingerprint": default["unit_fingerprint"], "paths": [], "passed": False,
              "scope": "normal MIR paths after mem::take"}
    if (not take or not receipt["synchronization"] or not constructor
            or constructor != {"enum": MODULE + "SlotState", "variant": "Free"}
            or take["enum"] != constructor["enum"]):
        return dict(result, reason="missing guarded take or Free constructor")

    remove = MODULE + "OrphanageTracker::remove"
    release = MODULE + "StreamSlots::release"
    expected = {
        # (old tag, registered waker) -> (new tag, restored input, accepted, wakes, calls)
        ("Free", None): ("Free", True, False, 0, []),
        ("Ready", None): ("Ready", True, False, 0, []),
        ("Waiting", False): ("Ready", False, True, 0, []),
        ("Waiting", True): ("Ready", False, True, 1, []),
        ("Orphaned", None): ("Free", False, True, 0, [remove, release]),
    }
    observed = set()
    for path in take["paths"]:
        key = path["input"], path["registered"]
        observed.add(key)
        calls = [receipt["synchronization"][b].get("callee") for b in path["blocks"]]
        effects = [name for name in calls if name in (remove, release)]
        tag = path["write"] or constructor["variant"]
        actual = tag, path["restored"], path["result"], path["wakes"], effects
        result["paths"].append(dict(path, final=tag, effects=effects, passed=expected.get(key) == actual))
    result["passed"] = observed == expected.keys() and all(p["passed"] for p in result["paths"])
    return result


def request_paths(inventory):
    """Check both await stages of submission and the awaited response."""
    from cpp_contracts.rust_frontend.suspension import check_await_paths

    units = inventory["profiles"][0]["definitions"]

    def find(method):
        unit, = [u for u in units if u["qualified_name"].endswith(method)]
        return unit

    send = find("network::connection::RouterHandle::send_request")
    submit = find("network::connection::RouterHandle::submit")
    guard = find("network::connection::RouterGuard as std::ops::Drop>::drop")
    slots = find(MODULE + "StreamSlots::submit")
    frames = sorted(send["source_receipt"]["coroutines"], key=lambda f: len(f["def_path"]))
    observations = [check_await_paths(frame) for frame in frames]
    coverage = []
    for unit in units:
        for frame in unit["source_receipt"]["coroutines"]:
            checked = check_await_paths(frame)
            coverage.append({"frame": frame["def_path"], "status": checked["status"],
                             "states": len(checked["states"]), "reason": checked.get("reason")})
    report = {"scope": "MIR poll, saved state, cancellation and direct call observations",
              "target": send["target_id"], "fingerprint": send["unit_fingerprint"],
              "awaits": observations, "coverage": coverage, "passed": False}
    if len(frames) != 2 or any(r["status"] != "checked" for r in observations):
        return report
    report["paths"] = submission_paths(*frames)
    outer, inner = observations
    if len(outer["states"]) != 2 or len(inner["states"]) != 1:
        return report
    capacity, response = outer["states"]
    reserve, = inner["states"]
    sender = "tokio::sync::mpsc::Sender::<T>::"

    def calls(unit, callee):
        return any(d["kind"] == "internal" and d["target_id"] == callee["target_id"]
                   for d in unit["dependencies"])

    checks = {
        "routes": all(p["passed"] for p in report["paths"]),
        "capacity": capacity["lowered_type"].startswith("std::pin::Pin<std::boxed::Box<{async block@"),
        "permit": "tokio::sync::mpsc::Sender<" in reserve["lowered_type"]
                  and reserve["lowered_type"].endswith("::reserve()}"),
        "response": response["lowered_type"] == MODULE + "ResponseFuture<'_>",
        "handoff": calls(submit, slots) and calls(slots, find(MODULE + "StreamSlots::allocate")),
        "abort": calls(guard, find(MODULE + "StreamSlots::fail_all")),
    }
    for frame, method in zip(frames, ("try_reserve", "reserve")):
        graph = frame["blocks"]
        checks[method] = (graph[0].get("callee") == sender + method
                          and sum(b.get("def_hash") == submit["source_receipt"]["def_hash"] for b in graph) == 1)
    return dict(report, checks=checks, passed=all(checks.values()))


def shutdown_publication(inventory):
    """Use the slot/loop checks to identify both publication and observation sites."""
    from copy import deepcopy
    from cpp_contracts.rust_frontend.synchronization import publication_pair

    def graph(method):
        unit, = [u for u in inventory["profiles"][0]["definitions"]
                 if u["qualified_name"] == "scylla::" + MODULE + "StreamSlots::" + method]
        return unit["source_receipt"]["synchronization"]

    # The loop check binds filter_map to OnceLock::get on the segment list.
    # The slot check binds the call to get_or_init before returning the slot.
    register = (graph("allocate"), SLOT, "once-read")
    scan = (graph("fail_all"), "once-init", "call:std::iter::Iterator::filter_map")
    observed = publication_pair(register, scan)
    result = {"observed": observed, "mutations": {}, "passed": False}
    if observed["status"] != "conditional":
        return result
    for side, name in enumerate(("registration", "scan")):
        pair = deepcopy((register, scan))
        index = observed["sides"][side]["fence"]
        pair[side][0][index]["event"] = "fence-acqrel"
        result["mutations"][name] = publication_pair(*pair)
    result["passed"] = all(m["status"] == "violated" and m["counterexample"]
                           for m in result["mutations"].values())
    return result
