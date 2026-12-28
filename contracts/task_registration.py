"""Check guard ownership on the normal and exceptional registration paths."""

from cpp_contracts.shared.schema import canonical_digest

from async_paths import require
from connection_setup import HERE
from pool_paths import TASKS, stop_all
from session_paths import PUSH, TRACKER, registry_push
from setup_paths import ABORT_GUARD, LOCK_REGISTRY, TRACK, inspect

STOP = TASKS + "stop_all_no_wait"
METHODS = (TRACK, LOCK_REGISTRY, PUSH, STOP)
GUARD = "tokio_util::task::AbortOnDropHandle<()>"
LOCK = "std::sync::MutexGuard<'_, utils::background_tasks::Registry>"
STEPS = {
    TRACKER + "spawn": "joined",
    ABORT_GUARD + "new": "wrap",
    "std::ops::DerefMut::deref_mut": "access",
    ABORT_GUARD + "abort_handle": "borrow",
    PUSH: "insert",
}
PREMISES = ("After tracker spawn returns, guard construction cannot unwind. The abort handle targets "
            "that task. Dropping its guard requests abort. Mutex and guard destructors return. "
            "Compaction and allocation preserve prior live handles on unwind. "
            "No claim of executor service, task termination or process abort recovery.")
LAWS = {
    "normal": ("The returned task handle owns the guard for the registered task.", PREMISES,
               "≡ caller task", "≡ aborted task"),
    "unwind": ("On registry access, handle lookup or insertion unwind the guard requests abort before unlock.",
               PREMISES, "insertFailure task) ≡ aborted task", "insertFailure task) ≡ caller task"),
}


def registration(methods):
    effects = {name: row["cleanup_effects"] for name, (_, row) in methods.items()}
    for graph in effects.values():
        require(graph, "missing registration operands")
        for b in graph["blocks"]:
            if b.get("callee") in methods:
                require(b["def_hash"] == methods[b["callee"]][0], "different registry target")
    inspect(LOCK_REGISTRY, effects[LOCK_REGISTRY], ())
    inspect(TRACK, effects[TRACK], ())
    registry_push(effects[PUSH])
    stop_all(effects[STOP])

    # The symbolic normal path above binds all operands and observes both
    # outcomes of the stopped test. Join its blocks to the exit projection.
    key, row = methods[TRACK]
    blocks = effects[TRACK]["blocks"]
    flow, = row["boundaries"]["exit_flow"]
    sites = [c for c in row["boundaries"]["calls"] if c["body"] == 1]
    require(len(blocks) == len(flow) and len(sites) == sum(b["kind"] == "call" for b in blocks),
            "different registration projections")
    for pc, (b, edge) in enumerate(zip(blocks, flow)):
        require(pc == b["block"] and b["cleanup"] == edge["cleanup"] and b["successors"] == edge["successors"]
                and b.get("normal") == edge.get("normal"), "changed registration edges")
        if b["kind"] == "call":
            name = ("scylla::" if b["crate"] == "scylla" else "") + b["callee"]
            require(edge["kind"] == "call" and [(c["name"], c["target"]) for c in sites if c["block"] == pc]
                    == [(name, b["def_hash"])], "different registration call")

    by_call = {b["callee"]: b for b in blocks if b.get("callee") in STEPS}
    require(by_call.keys() == STEPS.keys()
            and sum(b.get("callee") in STEPS for b in blocks) == len(STEPS), "ambiguous registration steps")
    path = [by_call[name]["block"] for name in STEPS]
    require(all(not flow[pc]["cleanup"] for pc in path)
            and all(flow[a]["normal"] == b for a, b in zip(path, path[1:])), "changed registration order")
    joined, wrapped, *protected = path
    guard = blocks[wrapped]["dest"]
    lock = blocks[0]["dest"]
    require(blocks[0]["callee"] == LOCK_REGISTRY
            and blocks[wrapped]["args"] == [{"move": [blocks[joined]["dest"]]}],
            "guard did not consume the join handle")

    def drop(pc, local, ty, cleanup):
        b, edge = blocks[pc], flow[pc]
        require(b["kind"] == edge["kind"] == "drop" and edge["cleanup"] is cleanup
                and b["drop_type"] == edge["type"] == ty and b["local"] == local
                and edge["place"] == "_" + str(local), "wrong registration drop " + ty)
        if cleanup:
            require(not b.get("statements"), "changed guard cleanup operands")
            require(edge["unwind"] == "abort" and edge["successors"] == [edge["normal"]],
                    "changed registration cleanup continuation")
        return edge["normal"]

    # Preserve move semantics separately from the normal origin trace,
    # which deliberately treats copies and moves as the same origin.
    success = flow[path[-1]]["normal"]
    drop(success, lock, LOCK, False)
    moves = [s for s in blocks[success]["statements"] if "dest" in s]
    require(len(moves) == 3 and moves[0]["value"] == {"move": [guard]}
            and moves[2]["dest"] == [0] and all(after["value"]["fields"] == [{"move": before["dest"]}]
                                             for before, after in zip(moves, moves[1:])),
            "guard was not moved to caller")

    cleanup = {}
    for pc in protected:
        edge = flow[pc]
        failure = edge["unwind"]
        require(type(failure) is int and edge["successors"] == [edge["normal"], failure],
                "missing guarded unwind")
        unlock = drop(failure, guard, GUARD, True)
        drop(unlock, lock, LOCK, True)
        cleanup[STEPS[blocks[pc]["callee"]]] = [failure, unlock]
    require([i for i, edge in enumerate(flow) if edge.get("type") == GUARD]
            == sorted({pair[0] for pair in cleanup.values()}), "unexpected guard destruction")
    return dict(id=key, compiler={k: canonical_digest(r) for k, r in methods.values()},
                path={STEPS[blocks[pc]["callee"]]: pc for pc in path}, cleanup=cleanup, handoff=success)


def materialize(record):
    # Preserve the prefix completed before each failed call. The two
    # classified drops in its landing pad are the only remaining actions
    # affecting this guard and lock.
    traces = {}
    prefix = "joined task"
    for action in record["path"]:
        if action in record["cleanup"]:
            traces[action + "Failure"] = f"unlock (destroy ({prefix}))"
        if action != "joined":
            prefix = f"{action} ({prefix})"
    traces["success"] = f"unlock (transfer ({prefix}))"
    code = (HERE / "Registration.antt").read_text()
    require(code.count("-- MIR TRANSACTIONS") == 1, "missing registration projection")
    return code.replace("-- MIR TRANSACTIONS", "\n\n".join(
        f"abbrev {name} : ℕ → Trace\n{name} task = {body}" for name, body in traces.items()))
