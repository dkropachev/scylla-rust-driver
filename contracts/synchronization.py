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
