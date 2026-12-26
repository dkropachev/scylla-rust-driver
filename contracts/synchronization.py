"""Normal MIR paths for slot registration, notification and teardown."""

from cpp_contracts.rust_frontend.synchronization import check_order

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
    checks = []
    for method, sequences in ORDER.items():
        unit, = [u for u in inventory["profiles"][0]["definitions"]
                 if u["qualified_name"].endswith(MODULE + method)]
        for sequence in sequences:
            result = check_order(unit["source_receipt"]["synchronization"], sequence,
                                 persistent=sequence[-1] == "mutex-lock")
            checks.append(dict(result, method=unit["qualified_name"], target_id=unit["target_id"],
                               unit_fingerprint=unit["unit_fingerprint"]))
    return {"scope": "normal MIR paths", "checks": checks,
            "passed": all(c["status"] == "checked" for c in checks)}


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
    return dict(result, caller=execute["target_id"], reserve_target=reserve["target_id"],
                caller_fingerprint=execute["unit_fingerprint"], passed=result["status"] == "checked")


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
