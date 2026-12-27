"""Match pool decisions on ordinary rustc paths before projecting any model rows."""

from cpp_contracts.rust_frontend.effects import at, result, trace_effects
from cpp_contracts.rust_frontend.suspension import _await_paths, link_states, trace_poll_paths
from cpp_contracts.shared.schema import canonical_digest

from async_paths import require, yields
from setup_paths import CLONE, CONN, DEREF, MAP, NET, NONE, Path, mut, ref

POOL = "network::connection_pool::"
NODE = POOL + "NodeConnectionPool::"
WORK = POOL + "PoolRefiller::"
DROP = "<" + WORK[:-2] + " as std::ops::Drop>::drop"
TASKS = "utils::background_tasks::BackgroundTasks::"
STREAM = NET + "stream_slots::StreamSlots::"
ARC = "std::sync::Arc::<T, A>::"
VEC = "std::vec::Vec::<T, A>::"
SLICE = "core::slice::<impl [T]>::"
PUSH = "futures::stream::FuturesUnordered::<Fut>::push"
BOX = "futures::FutureExt::boxed"
SWAP = "arc_swap::ArcSwapAny::<T, S>::"
OPT = "option::Option::<T>::"
CLONED = "option::Option::<&T>::cloned"
NEW = "std::sync::Arc::<T>::new"
A, B = ("arg", 1), ("arg", 2)
OWNER = at(A, "*")
ZERO = ("usize", 0)
UNIT = ("return", "unit")


def some(value):
    return ("construct", "std::option::Option", "Some", value)


def paths(graph, count):
    trace = trace_effects(graph, stop_at_backedge=True)
    require(trace["status"] == "observed" and len(trace["paths"]) == count, "unexpected pool paths")
    return [Path(row) for row in trace["paths"]]


def closure(graph, parent):
    item, = graph["closures"]
    require(item["def_path"] == parent + "::{closure#0}", "wrong closure")
    return item["effects"]


def enqueue(p, queue, future):
    boxed = p.call("futures_util", BOX, future)
    _, event = p.next()
    require(event[:4] == ("call", "futures_util", PUSH, ref(OWNER, queue)), "wrong queue")
    value = event[4]
    while value[:2] == ("cast", "PointerCoercion(Unsize, Implicit)"):
        value = value[3]
    require(value == boxed, "wrong enqueued future")


def preparation(graph):
    """The final tag test in drop elaboration is independent of admission."""
    rows = set()
    outcome = at(B, ".result")
    request = at(B, ".requested_shard")
    current = at(OWNER, ".current_keyspace")
    pair = at(outcome, "Ok", 0)
    conn, receiver = at(pair, 0), at(pair, 1)
    decrement = ("call", "scylla", "observability::metrics::Metrics::dec_total_connections", ref(OWNER, ".metrics"))
    for p in paths(graph, 18):
        same = p.call("alloc", ARC + "ptr_eq", ref(B, ".sharding_generation"), ref(OWNER, ".sharding_generation"))
        fresh = p.branch(same, True, False)
        ok = p.branch(outcome, "Ok", "Err") == "Ok"
        # Unobserved later gates get their permissive value. Rejecting
        # this case must depend on the gate that actually failed.
        live = keyspace = True
        if not fresh:
            if ok or p.branch(at(outcome, "Err", 0), "Connection", "Keyspace") == "Keyspace":
                require(p.next()[1] == decrement, "unbalanced stale connection")
        elif not ok:
            p.call("scylla", WORK + "handle_setup_error", mut(OWNER), at(outcome, "Err", 0), request)
        else:
            error = p.call("scylla", CONN + "closed_error", ref(conn))
            live = p.branch(error, "Some", "None") == "None"
            if not live:
                require(p.next()[1] == decrement and
                        p.next()[1] == ("write", at(OWNER, ".had_error_since_last_refill"), True),
                        "missing failure accounting")
                if not p.branch(p.call("scylla", WORK + "is_filling", ref(OWNER)), True, False):
                    if p.branch(p.call("scylla", WORK + "is_empty", ref(OWNER)), True, False):
                        p.call("scylla", WORK + "update_shared_conns", mut(OWNER), some(at(error, "Some", 0)))
            elif p.branch(current, "Some", "None") == "Some":
                actual = p.core(OPT + "as_ref", ref(B, ".keyspace_name"))
                mismatch = p.core("cmp::PartialEq::ne", ref(actual), ref(some(ref(current, "Some", 0))))
                keyspace = not p.branch(mismatch, True, False)
                if not keyspace:
                    p.call("scylla", WORK + "start_setting_keyspace_for_connection", mut(OWNER), conn, receiver, request)
            else:
                keyspace = True
        # Consume all remaining effects. Compiler drop flags may re-test
        # the moved result tag, but must never publish or launch work.
        suffix = [e for _, e in p.events[p.index:]]
        require(all(e[0] == "drop" or e[:2] == ("branch", outcome) for e in suffix[:-1]),
                "unexpected effect after setup")
        prepared = ("return", some(("tuple", conn, receiver, request)))
        accepted = suffix[-1] == prepared
        require((accepted or suffix[-1] == ("return", NONE)) and accepted == (fresh and ok and live and keyspace),
                "premature or lost readiness")
        rows.add((fresh, ok, live, keyspace, accepted))
    require(len(rows) == 6, "incomplete preparation gates")
    return rows


def insertion(graph):
    rows = set()
    pair = at(result(0), "Some", 0)
    conn, receiver, request = (at(pair, i) for i in range(3))
    size = at(OWNER, ".pool_config", ".pool_size")
    for p in paths(graph, 5):
        out = p.call("scylla", WORK + "prepare_connection", mut(OWNER), B)
        if p.branch(out, "None", "Some") == "None":
            p.finish(UNIT)
            rows.add((False, "none", True, False))
            continue
        hint = p.core(OPT + "as_ref", ref(request))
        shard = p.call("scylla", WORK + "adopt_layout", mut(OWNER), ref(conn), hint)
        active = p.call("scylla", WORK + "active_connection_count", ref(OWNER))
        bucket = p.core("ops::IndexMut::index_mut", mut(OWNER, ".conns"), shard)
        policy = p.branch(size, "PerHost", "PerShard")
        used = active if policy == "PerHost" else p.call("alloc", VEC + "len", ref(bucket, "*"))
        limit = p.core("num::NonZero::<T>::get", at(size, policy, 0))
        room = p.branch(("Lt", used, limit), True, False)
        published = any(e[:3] == ("call", "scylla", WORK + "update_shared_conns") for _, e in p.events)
        if room:
            member = p.call("alloc", NEW, conn)
            weak = p.call("alloc", ARC + "downgrade", ref(member))
            callback = p.call("scylla", POOL + "wait_for_error", weak, receiver)
            enqueue(p, ".connection_errors", callback)
            p.call("alloc", VEC + "push", mut(bucket, "*"), member)
            p.call("scylla", WORK + "update_shared_conns", mut(OWNER), NONE)
            total = ("AddWithOverflow", active, ("usize", 1))
            require(p.next()[1] == ("assert", at(total, 1), False), "changed total")
            p.call("scylla", WORK + "trace_addition", ref(OWNER), shard, at(total, 0))
        else:
            aware = p.core(OPT + "is_some", ref(request))
            p.call("scylla", WORK + "handle_excess", mut(OWNER), shard, conn, receiver, aware)
        p.finish(UNIT)
        rows.add((True, policy, room, published))
    require(len(rows) == 5, "incomplete insertion gates")
    return rows


def removal(graph):
    name = WORK + "remove_member"
    predicate, = paths(closure(graph, name), 1)
    equal = predicate.call("alloc", ARC + "ptr_eq", ref(OWNER, 0, "*"), ref(B, "*"))
    predicate.finish(("return", equal))
    for p in paths(graph, 2):
        items = p.call("core", SLICE + "iter", ref(p.core(DEREF, ref(OWNER)), "*"))
        found = p.core("iter::Iterator::position", mut(items), ("closure", name + "::{closure#0}", ref(B, "*")))
        matched = p.branch(found, "Some", "None") == "Some"
        if matched:
            member = p.call("alloc", VEC + "swap_remove", mut(OWNER), at(found, "Some", 0))
            require(p.next()[1] == ("drop", member), "lost removed owner")
            p.call("scylla", "observability::metrics::Metrics::dec_total_connections", ref(("arg", 3), "*"))
        p.finish(("return", matched))


def live_filter(graph):
    p, = paths(graph, 1)
    member = p.core(DEREF, ref(B, "*", "*"))
    err = p.call("scylla", CONN + "closed_error", ref(member, "*"))
    live = p.core(OPT + "is_none", ref(err))
    require(p.next()[1] == ("drop", err), "lost router error")
    p.finish(("return", live))


def selection(graph):
    name = NODE + "choose_live"
    live_filter(closure(graph, name))
    for p in paths(graph, 3):
        length = p.call("core", SLICE + "len", ref(OWNER))
        case = p.branch(length, ZERO, ("usize", 1), ("otherwise", "usize", (0, 1)))
        if case == ZERO:
            p.finish(("return", NONE))
            continue
        start = ZERO
        if case[0] == "otherwise":
            rng = p.call("rand", "rand::rng")
            start = p.call("rand", "rand::Rng::random_range", mut(rng),
                           ("construct", "std::ops::Range", "Range", ZERO, length))
            require(p.next()[1] == ("drop", rng), "changed random draw")
        parts = p.call("core", SLICE + "split_at", ref(OWNER), start)
        after = p.call("core", SLICE + "iter", ref(parts, 1, "*"))
        order = p.core("iter::Iterator::chain", after, at(parts, 0))
        found = p.core("iter::Iterator::find", mut(order), ("closure", name + "::{closure#0}"))
        p.finish(("return", p.core(CLONED, found)))


def bulk(graph):
    name = NODE + "get_working_connections"
    outer, = paths(graph, 1)
    pick = outer.call("scylla", NODE + "with_live_connections", ref(OWNER), ("closure", name + "::{closure#0}"))
    outer.finish(("return", pick))
    body = closure(graph, name)
    live_filter(closure(body, name + "::{closure#0}"))
    p, = paths(body, 1)
    members = p.call("scylla", POOL + "PoolConnections::members", ref(B, "*"))
    live = p.core("iter::Iterator::filter", members, ("closure", name + "::{closure#0}::{closure#0}"))
    items = p.core("iter::Iterator::collect", p.core("iter::Iterator::cloned", live))
    empty = p.call("alloc", VEC + "is_empty", ref(items))
    p.finish(("return", p.call("core", "core::bool::<impl bool>::then_some", ("Not", empty), items)))


def snapshot(graph):
    for p in paths(graph, 4):
        owner = p.core(DEREF, ref(OWNER, ".conns"))
        saved = p.call("arc_swap", SWAP + "load_full", ref(owner, "*"))
        state = p.core(DEREF, ref(saved))
        kind = p.branch(at(state, "*"), "Ready", "Initializing", "Broken", "Closed")
        value = ref(state, "*", kind, 0)
        if kind == "Ready":
            selected = p.core("ops::FnOnce::call_once", B, ("tuple", value))
            answer = ("construct", "std::result::Result", "Ok", selected)
        else:
            error = ("construct", "errors::ConnectionPoolError", kind)
            if kind != "Initializing":
                error += (p.core(CLONE, value),)
            answer = ("construct", "std::result::Result", "Err", error)
        require(p.next()[1] == ("drop", saved), "wrong snapshot lifetime")
        if kind != "Ready":
            require(p.next()[1] == ("drop", B), "unexpected selection")
        p.finish(("return", answer))


def publication(graph):
    variants = set()
    for p in paths(graph, 5):
        events = p.path["events"]
        empty = p.call("scylla", WORK + "is_empty", ref(OWNER))
        if p.branch(empty, True, False):
            state = ("Broken", p.core("option::Option::<T>::unwrap", B))
        else:
            sharder = p.core(OPT + "as_ref", ref(OWNER, ".sharder"))
            sharded = p.branch(sharder, "Some", "None") == "Some"
            length = p.call("alloc", VEC + "len", ref(OWNER, ".conns"))
            if sharded:
                count = p.core("num::NonZero::<T>::get", at(sharder, "Some", 0, "*", ".nr_shards"))
                expected = ("cast", "u16 as usize", "usize", count)
            else:
                expected = events[p.index][1][2]
                require(expected[0] == "at" and expected[1][0] == "promoted", "wrong shape check")
            if not p.branch(("Eq", length, expected), True, False):
                require(not p.path["returned"] and events[-1][2].endswith("::assert_failed"), "shape mismatch")
                continue
            if sharded:
                data = ("Sharded", p.core(CLONE, ref(sharder, "Some", 0, "*")), p.core(CLONE, ref(OWNER, ".conns")))
            else:
                first = p.core("ops::Index::index", ref(OWNER, ".conns"), ZERO)
                data = ("NotSharded", p.core(CLONE, ref(first, "*")))
            state = ("Ready", ("construct", POOL + "PoolConnections", *data))
        new = p.call("alloc", NEW, ("construct", POOL + "MaybePoolConnections", *state))
        dst = p.core(DEREF, ref(OWNER, ".shared_conns"))
        old = p.call("arc_swap", SWAP + "swap", ref(dst, "*"), new)
        notify(p)
        previous = p.core("convert::AsRef::as_ref", ref(old))
        p.call("scylla", WORK + "emit_events", ref(OWNER), ref(previous, "*"))
        require(p.next()[1] == ("drop", old), "wrong old snapshot")
        if state[0] == "Ready":
            require(p.next()[1] == ("drop", B), "wrong error drop")
        p.finish(UNIT)
        variants.add(state[0] if state[0] == "Broken" else state[1][2])
    require(variants == {"Broken", "Sharded", "NotSharded"}, "missing publication")


def notify(p):
    signal = p.core(DEREF, ref(OWNER, ".pool_updated_notify"))
    p.call("tokio", "tokio::sync::Notify::notify_waiters", ref(signal, "*"))


def close(graph):
    p, = paths(graph, 1)
    dst = p.core(DEREF, ref(OWNER, ".shared_conns"))
    closed = ("construct", POOL + "MaybePoolConnections", "Closed",
              ("construct", "errors::SessionShutDownError", "SessionShutDownError"))
    p.call("arc_swap", SWAP + "store", ref(dst, "*"), p.call("alloc", NEW, closed))
    notify(p)
    active = p.call("scylla", WORK + "active_connection_count", ref(OWNER))
    excess = p.call("alloc", VEC + "len", ref(OWNER, ".excess_connections"))
    total = ("AddWithOverflow", active, excess)
    require(p.next()[1] == ("assert", at(total, 1), False), "wrong drop total")
    p.call("scylla", WORK + "decrement_total_connections", ref(OWNER), at(total, 0))
    p.finish(UNIT)


def connection_error(graph):
    p, = paths(graph, 1)
    handle = p.core(DEREF, ref(OWNER, ".router_handle"))
    error = p.call("scylla", STREAM + "closed_error", ref(handle, "*", ".streams"))
    p.finish(("return", p.core(OPT + "map", error, ("function", "errors::ConnectionError::BrokenConnection"))))


def closed_error(graph):
    p, = paths(graph, 1)
    cell = p.call("std", "std::sync::OnceLock::<T>::get", ref(OWNER, ".closed"))
    p.finish(("return", p.core(CLONED, cell)))


CHECKS = {
    WORK + "prepare_connection": preparation,
    WORK + "handle_ready_connection": insertion,
    WORK + "remove_member": removal,
    WORK + "update_shared_conns": publication,
    NODE + "choose_live": selection,
    NODE + "get_working_connections": bulk,
    NODE + "with_connections": snapshot,
    CONN + "closed_error": connection_error,
    STREAM + "closed_error": closed_error,
    DROP: close,
}


def captures(receipt, keyspace):
    """Every queued event carries the generation captured before its first poll."""
    frames = {c["def_hash"]: c for c in receipt["coroutines"]}
    observed = set()
    for p in paths(receipt["effects"], 1 if keyspace else 4):
        events = p.path["events"]
        _, boxed = p.events[-3]
        future = boxed[3]
        require(future[0] == "coroutine" and future[1] in frames, "wrong opening future")
        observed.add(future[1])
        slot = 4 if keyspace else 6 if len(future) == 9 else 3
        capture = future[2 + slot]
        require(capture[0] == "result" and events[capture[1]] ==
                ("call", "core", "std::" + CLONE, ref(OWNER, ".sharding_generation")), "foreign opening generation")
        if keyspace:
            require(future[3] == B and future[5] == ("arg", 3), "wrong USE owner")
        p.index = len(p.events) - 3
        enqueue(p, ".ready_connections", future)
        p.finish(UNIT)
        completion(frames[future[1]], {4: "use", 6: "aware", 3: "regular"}[slot])
    require(observed == frames.keys() and len(frames) == (1 if keyspace else 2), "missing opening")


def completion(frame, tag):
    links = _await_paths(frame, direct_drop=False)
    trace = trace_poll_paths(frame)
    require(links["status"] == "linked" and trace["status"] == "observed"
            and len(trace["paths"]) == 2, "unlinked pool completion")
    slots = [at(A, i) for i in range(7)]
    prefix = frame["def_path"] + "::{closure#"
    ends = set()
    for path in trace["paths"]:
        p = Path(path)
        if tag == "aware":
            p.call("scylla", "cluster::metadata::UntranslatedEndpoint::set_port", mut(slots[0]), slots[1])
            sharder = p.core(CLONE, ref(slots[3]))
            task = p.call("scylla", NET + "open_connection_to_shard_aware_port",
                          ref(slots[0]), slots[2], sharder, ref(slots[4]))
        elif tag == "regular":
            task = p.call("scylla", NET + "open_connection", ref(slots[0]), NONE, ref(slots[1]))
        elif tag == "use":
            request = p.call("scylla", CONN + "use_keyspace", ref(slots[1]), ref(slots[2]))
            task = p.call("tokio", "tokio::time::timeout", slots[0], request)
        else:
            task = slots[1]
        ready = p.poll(task, *yields(frame))
        ends.add(ready is not None)
        if ready is None:
            continue
        if tag == "disconnect":
            err = p.core("result::Result::<T, E>::unwrap_or_else", ready, ("closure", prefix + "0}"))
            event = ("construct", POOL + "BrokenConnectionEvent", "BrokenConnectionEvent", slots[0], err)
        else:
            keyspace = hint = NONE
            if tag == "use":
                timed = p.core(MAP, ready, ("closure", prefix + "0}", ref(slots[0])))
                flat = p.core("result::Result::<std::result::Result<T, E>, E>::flatten", timed)
                ready = p.core("result::Result::<T, E>::map", flat, ("closure", prefix + "1}", slots[1], slots[3]))
                check, = paths(frame["closures"][1]["effects"], 1)
                check.finish(("return", ("tuple", slots[0], slots[1])))
                generation, hint, keyspace = slots[4], slots[5], some(slots[2])
            else:
                generation = slots[6 if tag == "aware" else 3]
                if tag == "aware":
                    hint = some(("construct", POOL + "RequestedShard", "RequestedShard", slots[2], slots[3]))
                p.core("ops::Fn::call", ref(slots[5 if tag == "aware" else 2]), ("tuple", ref(ready)))
            kind = "Keyspace" if tag == "use" else "Connection"
            outcome = p.core(MAP, ready, ("function", POOL + "ConnectionSetupError::" + kind))
            event = ("construct", POOL + "OpenedConnectionEvent", "OpenedConnectionEvent",
                     generation, outcome, hint, keyspace)
        p.finish(("return", event))
    require(ends == {True, False}, "missing ready or pending")


def constructor(receipt):
    frame, = receipt["coroutines"]
    p, = paths(receipt["effects"], 1)
    p.finish(("return", ("coroutine", frame["def_hash"], A, B)))
    return frame


def stop_all(graph):
    for p in paths(graph, 2):
        registry = p.core(DEREF, ref(OWNER, ".registry"))
        lock = p.call("std", "std::sync::Mutex::<T>::lock", ref(registry, "*"))
        guard = p.core("result::Result::<T, E>::unwrap", lock)
        current = p.core("ops::DerefMut::deref_mut", mut(guard))
        require(p.next()[1] == ("write", at(current, "*", ".stopped"), True), "spawn still enabled")
        current = p.core("ops::DerefMut::deref_mut", mut(guard))
        handles = p.core("mem::take", mut(current, "*", ".handles"))
        require(p.next()[1] == ("drop", guard), "retained registry lock")
        it = p.core("iter::IntoIterator::into_iter", handles)
        next_handle = p.core("iter::Iterator::next", mut(it))
        if p.branch(next_handle, "Some", "None") == "Some":
            p.call("tokio", "tokio::task::AbortHandle::abort", ref(next_handle, "Some", 0))
            require(not p.path["changed"] and p.path["restart"] == next_handle[1], "wrong abort loop")
            p.finish(("drop", at(next_handle, "Some", 0)))
        else:
            require(p.next()[1] == ("drop", it), "wrong end of aborts")
            p.call("tokio_util", "tokio_util::task::TaskTracker::close", ref(OWNER, ".tracker"))
            p.finish(UNIT)


CHECKS[TASKS + "stop_all_no_wait"] = stop_all


def worker(frame):
    """Check cancellation dispatch, disconnect ownership and policy branches.

    Tokio select expansion is not interpreted here. Its branch mapping
    and surrounding loop are additionally bound by reviewed spans.
    """
    links = link_states(frame)
    require(links["status"] == "linked" and _await_paths(frame, direct_drop=False)["status"] == "linked",
            "unlinked refiller poll")
    saved, = links["states"]
    graph = frame["drop_blocks"]
    entries = {arm["value"]: arm["target"] for arm in graph[0]["cases"]}
    require(entries.keys() == {0, saved["variant"]} and entries[saved["variant"]] == saved["drop_entry"],
            "wrong cancellation dispatch")
    drops = {}
    for variant, pc in entries.items():
        seen, types = set(), []
        while pc not in seen:
            seen.add(pc)
            block = graph[pc]
            require(not block["cleanup"], "unexpected cleanup")
            if block["kind"] == "drop":
                types.append(block["drop_type"])
                pc = block["normal"]
            elif block["kind"] == "goto":
                pc, = block["successors"]
            else:
                break
        require(block["kind"] == "return" and types.count(WORK[:-2]) == 1, "worker not dropped")
        drops[str(variant)] = types

    blocks = frame["blocks"]

    def one(name):
        block, = [b for b in blocks if not b["cleanup"] and b.get("callee") == name]
        return block

    def assignments(block):
        return [s for s in block["facts"]["assignments"] if "dest" in s]

    def converge(start, destination):
        # All normal successors must reach this point, even with logging
        # enabled. Abort and unwind have their own destructor paths.
        visited = set()

        def walk(pc, trail):
            if pc == destination:
                return
            require(pc not in trail, "refill loop bypassed " + str(destination))
            if pc in visited:
                return
            visited.add(pc)
            block = blocks[pc]
            targets = [block["normal"]] if "normal" in block else block["successors"]
            require(targets and all(not blocks[n]["cleanup"] for n in targets), "lost refill continuation")
            for nxt in targets:
                walk(nxt, trail | {pc})

        walk(start, set())

    need = one(WORK + "need_filling")
    switch = blocks[need["normal"]]
    require(switch["facts"]["discr"] == {"move": need["facts"]["dest"]} and
            [case["value"] for case in switch["cases"]] == [0], "wrong refill gate")
    decision = blocks[switch["otherwise"]]
    flag, = assignments(decision)
    require(decision["facts"]["discr"] == {"move": flag["dest"]} and flag["value"]["copy"][1:] ==
            [".had_error_since_last_refill"], "wrong backoff flag")
    policy = "policies::reconnect::ReconnectPolicySession::"
    delay = one(policy + "get_delay")
    for block, name in ((decision["cases"][0]["target"], "on_successful_fill"), (decision["otherwise"], "on_fill_error")):
        update = blocks[block]
        require(decision["cases"][0]["value"] == 0 and update.get("callee") == policy + name
                and blocks[update["normal"]]["successors"] == [delay["block"]], "inverted backoff")
    add = one("std::ops::Add::add")
    amount, = assignments(add)
    require(amount["value"] == {"copy": delay["facts"]["dest"]} and
            add["facts"]["args"][1] == {"move": amount["dest"]}, "unused reconnect delay")
    schedule, wrapped, store, *_ = assignments(blocks[add["normal"]])
    require(schedule["value"]["variant"] == "ScheduledRefill" and
            schedule["value"]["fields"] == [{"move": add["facts"]["dest"]}] and
            wrapped["value"]["variant"] == "Some" and wrapped["value"]["fields"] == [{"move": schedule["dest"]}]
            and store["value"] == {"move": wrapped["dest"]}, "lost timer")
    timer, = paths(frame["closures"][2]["effects"], 1)
    timer.finish(("return", timer.call("tokio", "tokio::time::sleep_until", at(B, "*", ".when"))))
    start = one(WORK + "start_filling")
    require(assignments(start)[0]["value"] is False and
            assignments(start)[0]["dest"][1:] == [".had_error_since_last_refill"], "backoff not reset")
    # Every ready completion, even a discarded stale event, must
    # reconsider the timer once the last pending attempt has drained.
    absent, = [b for b in blocks if b.get("callee") == "std::option::Option::<T>::is_none"
               and assignments(b)[0]["value"] == {"ref": store["dest"]}]
    missing = blocks[absent["normal"]]
    require(missing["facts"]["discr"] == {"move": absent["facts"]["dest"]} and
            missing["otherwise"] == need["block"] and missing["cases"][0]["value"] == 0, "timer gate bypass")
    cleared, reset, *_ = assignments(blocks[start["normal"]])
    require(cleared["value"]["variant"] == "None" and reset["dest"] == store["dest"]
            and reset["value"] == {"move": cleared["dest"]}, "timer left armed")
    now, = [b for b in blocks if b.get("normal") == add["block"] and b.get("callee") == "tokio::time::Instant::now"]
    require(add["facts"]["args"][0] == {"move": now["facts"]["dest"]}, "wrong clock")
    converge(delay["block"], now["block"])
    ready = one(WORK + "handle_ready_connection")
    converge(ready["block"], absent["block"])
    converge(start["block"], absent["block"])
    require(blocks[ready["normal"]].get("callee") == WORK + "is_full", "missing fullness check")
    upgrade = one("std::sync::Weak::<T, A>::upgrade")
    event, weak = assignments(upgrade)
    tag, = assignments(blocks[upgrade["normal"]])
    require(weak["value"] == {"ref": [*event["dest"], ".connection"]} and
            tag["value"]["tag"] == upgrade["facts"]["dest"], "wrong weak callback")
    strong, = [a for b in blocks if not b["cleanup"] for a in assignments(b)
               if a["value"] == {"move": [*upgrade["facts"]["dest"], "Some", 0]}]
    remove = one(WORK + "remove_connection")
    _, owner, reference, error = assignments(remove)
    require(owner["value"] == {"ref": strong["dest"]} and reference["value"] == {"ref": [*owner["dest"], "*"]}
            and error["value"] == {"move": [*event["dest"], ".error"]} and remove["facts"]["args"][1:] ==
            [{"move": reference["dest"]}, {"move": error["dest"]}], "wrong disconnect owner")
    return dict(drops=drops, dispatch=saved, frame=canonical_digest(frame))
