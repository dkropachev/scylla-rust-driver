"""Check request ownership, worker registration and shutdown in rustc's dev graphs."""

from cpp_contracts.rust_frontend.effects import at, trace_effects
from cpp_contracts.rust_frontend.interference import async_constructor
from cpp_contracts.rust_frontend.suspension import _await_paths, trace_poll_paths
from cpp_contracts.shared.schema import canonical_digest

from async_paths import FRAME, require, yields
from completion_evidence import ENTRIES, METHODS, OTHER, SESSION, _admission
from poll_work import _graph
from pool_paths import B, OWNER, TASKS, UNIT, VEC, paths, stop_all
from setup_paths import CLONE, DEREF, LOCK_REGISTRY, Path, TRACK, inspect, mut, ref

GATE = "client::in_flight::InFlightRequests::"
GUARD = "client::in_flight::InFlightGuard"
TRACKER = "tokio_util::task::TaskTracker::"
PUSH = "utils::background_tasks::Registry::push"
CLONED = "<utils::background_tasks::BackgroundTasks as std::clone::Clone>::clone"
DROP = "<client::session::Session as std::ops::Drop>::drop"
ENTER = METHODS["enter_request"]
ADMIT = METHODS["admit"]
REQUESTS = {METHODS["batch_body" if name == "batch" else name] for name in (*ENTRIES, *OTHER)}
CLUSTER = "cluster::worker::Cluster::new"
WORKERS = ("cluster::worker::ClusterWorker::work", "cluster::metadata::worker::MetadataWorker::work")
LOCATOR = "cluster::state::ClusterState::calculate_new_locator"
PAGE = "client::pager::QueryPager::new_for_connection_execute_iter"
FETCH = "client::pager::PagingExecutor::fetch_next_page"
ROUTES = {
    GATE + "wait_idle": {"waiting", "complete"},
    TASKS + "stop_all": {"waiting", "complete"},
    SESSION + "shutdown": {"draining", "joining", "complete"},
    SESSION + "shutdown_forced": {"joining", "complete"},
    SESSION + "shutdown_timeout": {"timed", "forcing", "graceful", "forced"},
}


def admission(receipts):
    # Recheck every event, including the token dropped on the second rejection.
    _admission({k: receipts[METHODS[k]] for k in ("enter_request", "admit")})
    rows = []
    for path in trace_effects(receipts[ADMIT]["effects"])["paths"]:
        events = path["events"]
        checks = [e[2] for e in events if e[0] == "branch"]
        accepted = events[-1][1][2] == "Some"
        decision = "grant" if accepted else "withdraw" if len(checks) == 2 else "reject"
        rows.append((checks[0], checks[-1], decision))
    return sorted(rows)


def guard_paths(frame):
    """Explore each lowered poll/drop entry with zero or one owned guard.

    Paths include the tracing loop. Merging the same block and credit is
    sufficient since only guard drops and return variants affect this check.
    """
    linked = _await_paths(frame, direct_drop=False)
    require(linked["status"] == "linked", "unlinked request")
    layout = frame["layout"]
    guard, = [i for i, s in enumerate(layout["saved"]) if s["type"] == GUARD]
    poll = frame["poll_blocks"]
    drops = frame["drop_blocks"]
    resume, cancel = ({arm["value"]: arm["target"] for arm in blocks[0]["cases"]} for blocks in (poll, drops))
    first = poll[resume[0]]
    require(first.get("callee") == ENTER, "request bypassed admission")
    branch = poll[first["normal"]]
    test = poll[branch["normal"]]
    target = branch["ownership"]["term"]["dest"]
    require(branch["callee"] == "std::ops::Try::branch" and
            branch["ownership"]["inputs"] == [["move", first["ownership"]["term"]["dest"]]]
            and test["ownership"]["statements"][-1] == ["tag", test["ownership"]["inputs"][0][1],
                                                         [["read", target]]], "wrong admission result")
    ok, err = (poll[arm["target"]] for arm in test["cases"])
    require([arm["value"] for arm in test["cases"]] == [0, 1]
            and err.get("callee") == "std::ops::FromResidual::from_residual", "rejection lost")
    _, unpack, assign = ok["ownership"]["statements"][:3]
    root, tag, field = assign[1]
    require(unpack == ["assign", unpack[1], [["project", target]]] and
            assign == ["assign", [root, tag, field], [["move", unpack[1]]]]
            and layout["variants"][tag][field] == guard, "wrong saved guard")

    def explore(blocks, start, admitted):
        dropping = blocks is drops
        graph = _graph(blocks, resume=not dropping)
        todo, seen, exits, released = [(start, admitted)], set(), set(), set()
        while todo:
            pc, owns = todo.pop()
            if (pc, owns) in seen:
                continue
            seen.add((pc, owns))
            b = blocks[pc]
            require(b.get("callee") != ENTER, "second admission")
            if not admitted:
                require(b["kind"] != "poll" and not b.get("callee", "").startswith("client::"),
                        "rejected request started work")
            if b["kind"] == "drop" and b["drop_type"] == GUARD:
                base, variant, index = b["ownership"]["term"]["drop"]
                require(owns and base == (1 if dropping else root) and
                        layout["variants"][variant][index] == guard, "foreign or repeated release")
                released.add(pc)
                owns = False
            if b["kind"] == "return":
                pending = not dropping and b["result_variant"] == "Pending"
                require(owns == pending, "guard leaked or released early")
                if pending:
                    require(guard in layout["variants"][b["saved_variant"]], "missing suspended guard")
                exits.add(pc)
            todo.extend((i, owns) for i in graph[pc])
        require(exits and bool(released) == admitted, "missing release path")
        return dict(exits=sorted(exits), releases=sorted(released), states=len(seen))

    checks = dict(accepted=explore(poll, ok["block"], True), rejected=explore(poll, err["block"], False))
    for state in linked["states"]:
        v = state["variant"]
        checks[f"resume-{v}"] = explore(poll, resume[v], True)
        checks[f"cancel-{v}"] = explore(drops, cancel[v], True)
    return checks


def tracker(receipts):
    inspect(LOCK_REGISTRY, receipts[LOCK_REGISTRY]["effects"], ())
    inspect(TRACK, receipts[TRACK]["effects"], ())
    registry_push(receipts[PUSH]["effects"])
    stop_all(receipts[TASKS + "stop_all_no_wait"]["effects"])
    p, = paths(receipts[TASKS + "spawn_blocking"]["effects"], 1)
    job = p.call("tokio_util", TRACKER + "spawn_blocking", ref(OWNER, ".tracker"), B)
    p.finish(("return", job))
    p, = paths(receipts[CLONED]["effects"], 1)
    fields = [p.core(CLONE, ref(OWNER, field)) for field in (".registry", ".tracker")]
    p.finish(("return", ("construct", TASKS[:-2], "BackgroundTasks", *fields)))


def registry_push(push):
    # Compaction may discard only finished abort handles.
    closure, = push["closures"]
    require(closure["def_path"] == PUSH + "::{closure#0}", "wrong compaction predicate")
    predicate, = paths(closure["effects"], 1)
    done = predicate.call("tokio", "tokio::task::AbortHandle::is_finished", ref(B, "*"))
    predicate.finish(("return", ("Not", done)))
    handles = ref(OWNER, ".handles")
    for p in paths(push, 2):
        length = p.call("alloc", VEC + "len", handles)
        capacity = p.call("alloc", VEC + "capacity", handles)
        if p.branch(("Eq", length, capacity), True, False):
            p.call("alloc", VEC + "retain", mut(OWNER, ".handles"), ("closure", PUSH + "::{closure#0}"))
            size = p.call("alloc", VEC + "len", handles)
            p.call("alloc", VEC + "reserve", mut(OWNER, ".handles"), size)
        p.call("alloc", VEC + "push", mut(OWNER, ".handles"), B)
        p.finish(UNIT)


def registrations(receipts):
    # The two Cluster workers must go to the same local registry.
    blocks = async_constructor(receipts[CLUSTER])["blocks"]
    owners = []
    for name in WORKERS:
        launch, = [b for b in blocks if b.get("callee") == name]
        registered = blocks[launch["normal"]]
        args, future = registered["facts"]["args"]
        require(registered.get("callee") == TRACK and future == {"move": launch["facts"]["dest"]},
                "detached cluster worker")
        owner, = [a["value"]["ref"] for a in launch["facts"]["assignments"] if a.get("dest") == args["move"]]
        owners.append(owner)
    require(owners[0] == owners[1], "independent worker registry")
    page = async_constructor(receipts[PAGE])["blocks"]
    config, = [b for b in page if b.get("callee") == "network::connection::Connection::background_tasks"]
    launch = page[config["normal"]]
    receiver = launch["facts"]["args"][0]["move"]
    require(launch.get("callee") == TRACK and
            {"dest": receiver, "value": {"ref": [*config["facts"]["dest"], "*"]}} in launch["facts"]["assignments"],
            "untracked metadata pager")
    locator = async_constructor(receipts[LOCATOR])["blocks"][0]
    require(locator.get("callee") == TASKS + "spawn_blocking", "untracked blocking job")
    return dict(cluster=owners, pager=launch["block"], locator=locator["block"])


def close(p, owner):
    counter = p.core(DEREF, ref(owner, ".in_flight"))
    p.call("scylla", GATE + "close", ref(counter, "*"))


def last_drop(graph):
    p, = paths(graph, 1)
    close(p, OWNER)
    p.call("scylla", TASKS + "stop_all_no_wait", ref(OWNER, ".background_tasks"))
    p.finish(UNIT)


def logging(p):
    # The reviewed debug! sites add several paths but no driver operations.
    while p.index < len(p.events):
        _, e = p.events[p.index]
        if e[0] == "call" and (e[1] in {"tracing", "tracing_core"} or e[2] in {
                "std::cmp::PartialOrd::le", "std::ops::Fn::call", "std::fmt::Arguments::<'a>::from_str"}):
            p.next()
        elif e[0] == "branch" and isinstance(e[2], bool):
            p.next()
        else:
            return


def route(name, p, frame):
    owner = at(FRAME, 0, "*")
    gates = yields(frame)
    if name in (GATE + "wait_idle", TASKS + "stop_all"):
        if name == TASKS + "stop_all":
            p.call("scylla", TASKS + "stop_all_no_wait", ref(owner))
        wait = p.call("tokio_util", TRACKER + "wait", ref(owner, ".tracker"))
        if p.poll(wait, *gates) is None:
            return "waiting"
    elif name == SESSION + "shutdown_timeout":
        graceful = p.call("scylla", SESSION + "shutdown", ref(owner))
        deadline = p.call("tokio", "tokio::time::timeout", at(FRAME, 1), graceful)
        ready = p.poll(deadline, gates[0])
        if ready is None:
            return "timed"
        ok = p.branch(p.core("result::Result::<T, E>::is_ok", ref(ready)), True, False)
        if not ok:
            force = p.call("scylla", SESSION + "shutdown_forced", ref(owner))
            if p.poll(force, gates[1]) is None:
                return "forcing"
        p.finish(("return", ok))
        return "graceful" if ok else "forced"
    else:
        logging(p)
        close(p, owner)
        if name == SESSION + "shutdown":
            counter = p.core(DEREF, ref(owner, ".in_flight"))
            drain = p.call("scylla", GATE + "wait_idle", ref(counter, "*"))
            if p.poll(drain, gates[0]) is None:
                return "draining"
            logging(p)
        stop = p.call("scylla", TASKS + "stop_all", ref(owner, ".background_tasks"))
        if p.poll(stop, gates[-1]) is None:
            return "joining"
        logging(p)
    p.finish(UNIT)
    return "complete"


def shutdown(name, frame):
    trace = trace_poll_paths(frame)
    linked = _await_paths(frame, direct_drop=True)
    require(trace["status"] == "observed" and linked["status"] == "checked", "unlinked shutdown future")
    routes = [route(name, Path(path), frame) for path in trace["paths"]]
    require(set(routes) == ROUTES[name], "missing shutdown path")
    return dict(outcomes=sorted(set(routes)), paths=len(routes), trace=canonical_digest(trace),
                suspensions=canonical_digest(linked))


def shared_tracker(receipts, registrations):
    """Follow both clones from construction through ConnectionConfig to Cluster."""
    blocks = async_constructor(receipts[SESSION + "connect"])["blocks"]
    stores = {a["dest"][0]: a["value"] for b in blocks for a in b.get("facts", {}).get("assignments", [])
              if len(a.get("dest", [])) == 1}
    tasks, = [b for b in blocks if b.get("callee") == TASKS + "new"]
    gate, = [b for b in blocks if b.get("callee") == GATE + "new"]
    arc = blocks[gate["normal"]]
    require(arc["callee"] == "std::sync::Arc::<T>::new" and
            arc["facts"]["args"] == [{"move": gate["facts"]["dest"]}], "foreign admission counter")
    fields, = [v["fields"] for v in stores.values() if isinstance(v, dict) and v.get("variant") == "Session"]
    require(fields[5] == {"move": arc["facts"]["dest"]} and
            stores[fields[6]["move"][0]] == {"move": tasks["facts"]["dest"]}, "different session trackers")

    def clone(block):
        call = block["facts"]
        require(call["collection_impl"]["name"] == CLONED and
                call["collection_impl"]["def_hash"] == receipts[CLONED]["def_hash"], "wrong tracker clone")
        source, = [a["value"]["ref"] for a in call["assignments"] if a.get("dest") == call["args"][0]["move"]]
        return source, call["dest"]

    config, = [b for b in blocks if b.get("facts", {}).get("collection_impl", {}).get("name") == CLONED]
    owner, copy = clone(config)
    cluster, = [b for b in blocks if b.get("callee") == CLUSTER]
    config_arg = stores[cluster["facts"]["args"][1]["move"][0]]["move"][0]
    require(owner == tasks["facts"]["dest"] and stores[config_arg]["variant"] == "ConnectionConfig" and
            stores[config_arg]["fields"][-1] == {"move": copy}, "wrong connection registry")
    first = async_constructor(receipts[CLUSTER])["blocks"][0]
    field, copy = clone(first)
    require(field[1:] == [".background_tasks"] and {"dest": [field[0]], "value": {"move": [1, 1]}}
            in first["facts"]["assignments"] and copy == registrations["cluster"][0], "wrong cluster registry")


def response_errors(receipts):
    for role in ("cluster_refresh", "cluster_keyspace"):
        frame = async_constructor(receipts[METHODS[role]])
        require(len(frame["closures"]) == 2 and
                sum(b.get("callee") == "std::result::Result::<T, E>::map_err" for b in frame["blocks"]) == 2,
                "missing worker channel failure")
        for closure in frame["closures"]:
            path, = paths(closure["effects"], 1)
            require(path.path["events"][-1] ==
                    ("return", ("construct", "errors::SessionShutDownError", "SessionShutDownError")),
                    "wrong worker shutdown error")


PAGER = "client::pager::PagingExecutor::"
PAGES = PAGER + "query_remaining_pages"
SEND = "client::pager::slot_channel::SlotSender::<T>::send"


def pager(receipts):
    from cpp_contracts.rust_frontend.effects import result
    from paging_evidence import _worker, _worker_drops

    init, = paths(receipts[PAGER + "new"]["effects"], 1)
    events = init.path["events"]
    require(events[22:24] == (
        ("call", "scylla", SESSION + "get_in_flight_requests", ref(OWNER)),
        ("call", "core", "std::clone::Clone::clone", ref(result(22), "*")))
        and events[-1][1][-4] == result(23), "pager forked the admission counter")
    trace = trace_poll_paths(async_constructor(receipts[FETCH]))
    outcomes = set()
    for row in trace["paths"]:
        p = Path(row)
        owner = p.core(DEREF, ref(FRAME, 0, "*", ".in_flight"))
        token = p.call("scylla", ADMIT, ref(owner, "*"))
        checked = p.core("option::Option::<T>::ok_or", token,
                         ("construct", "errors::SessionShutDownError", "SessionShutDownError"))
        outcomes.add(p.propagate(checked) is not None)
    require(outcomes == {True, False}, "missing pager admission outcome")
    selected = {name: receipts[METHODS[name]] for name in ("query_pages", "prepared_pages")}
    selected.update(pages=receipts[PAGES], fetch_next=receipts[FETCH], send=receipts[SEND])
    return dict(paths=_worker(selected), cancellation=_worker_drops(selected))
