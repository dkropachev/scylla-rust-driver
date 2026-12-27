"""Check normal metadata paths and symbolic origins before deriving the finite replay cases."""

from cpp_contracts.rust_frontend.effects import at, result, trace_effects
from cpp_contracts.rust_frontend.interference import async_constructor
from cpp_contracts.rust_frontend.suspension import _await_paths, trace_poll_paths
from cpp_contracts.shared.schema import canonical_digest

from async_paths import FRAME, RESULT, Path, require, yields
from setup_paths import A, B, C, D, E, ARG, CLONE, DEREF, MAP, NONE, OWNER, finish, mut, ref

SESSION = "client::session::Session::"
STATE = "cluster::state::ClusterState::"
CLUSTER = "cluster::worker::Cluster::"
WORKER = "cluster::worker::ClusterWorker::"
META = "cluster::metadata::worker::"
FETCH = META + "MetadataWorker::"
UPDATE = "cluster::metadata::update::MetadataUpdate::"
RELOCATE = META + "Relocation::"
PLAN = META + "FetchPlan::"
SWAP = "arc_swap::ArcSwapAny::<T, S>::"
ARC = "std::sync::Arc::<T>::new"
ITER = "iter::Iterator::"
INTO = "iter::IntoIterator::into_iter"
OPT = "option::Option::<T>::"
FIND = "itertools::Itertools::find_or_first"
ERROR = "errors::SchemaAgreementError"
CHECK = SESSION + "check_schema_agreement_with_required_node"
WAIT = SESSION + "await_schema_agreement_with_required_node"
RETRY = SESSION + "retry_schema_agreement"
READ = SESSION + "read_node_schema_version"
QUERY = SESSION + "fetch_connection_schema_version"
POOLS = STATE + "iter_working_connections_per_node"
FULL = STATE + "new_updated"
PARTIAL = STATE + "new_with_partial_changes"
LOCATOR = STATE + "calculate_new_locator"
APPLY = WORKER + "apply_metadata_update"
STORE = WORKER + "update_cluster_state"
TAKEOVER = FETCH + "take_over_cc"
PUBLISH = FETCH + "publish_metadata"
MARK = RELOCATE + "note_fetch_completed"
SEND = "tokio::sync::oneshot::Sender::<T>::send"
UNIT = ("tuple",)
SELF = at(FRAME, "*")
R = result


def some(value):
    return ("construct", "std::option::Option", "Some", value)


def closure(parent, index, *captures):
    return ("closure", parent + "::{closure#" + str(index) + "}", *captures)


def capture(receipts):
    graphs, paths, report = {}, {}, {}

    def record(name, graph, count, coroutine):
        if coroutine:
            awaits = _await_paths(graph, direct_drop=False)
            require(awaits["status"] == "linked", "missing saved poll for " + name)
            trace = trace_poll_paths(graph, budget=30000)
        else:
            awaits = None
            trace = trace_effects(graph, stop_at_backedge=True, budget=30000)
        rows = trace["paths"]
        require(trace["status"] == "observed" and len(rows) == count, "wrong path coverage for " + name)
        paths[name] = rows
        graphs[name] = graph
        report[name] = dict(count=count, graph=canonical_digest(graph), awaits=awaits,
                            paths=[dict(blocks=p["blocks"], digest=canonical_digest(p)) for p in rows])

    for name, count in COUNTS.items():
        r = receipts[name]
        g = async_constructor(r) if r["is_async"] else r["effects"]
        record(name, g, count, r["is_async"])
        for c in g.get("closures", ()):
            key = c["def_path"]
            if key in CLOSURES:
                record(key, c["effects"], CLOSURES[key], False)
    nested, = [c for c in receipts[CHECK]["coroutines"] if c["def_hash"] != graphs[CHECK]["def_hash"]]
    record("per_node", nested, 2, True)
    require(CLOSURES.keys() <= paths.keys(), "missing metadata closure")
    return graphs, paths, report


def events(paths, key):
    return [p["events"] for p in paths[key]]


def single(paths, key):
    row, = events(paths, key)
    return row


def selector(name, index):
    return closure(name + "::{closure#0}", index)[1]


def one(paths, name, index):
    return single(paths, selector(name, index))


def calls(events, target):
    return [(i, e) for i, e in enumerate(events) if e[0] == "call" and e[2] == target]


def unique(events, target):
    selected = calls(events, target)
    require(len(selected) == 1, "expected one " + target)
    return selected[0]


def readers(paths):
    for name, field, op, args, out in (
        (CLUSTER + "get_state", ".state", "load_full", (), R(1)),
        (STORE, ".cluster_state", "store", (ARG,), "unit"),
    ):
        p = Path(paths[name][0])
        slot = p.core(DEREF, ref(SELF, field))
        p.call("arc_swap", SWAP + op, ref(slot, "*"), *args)
        p.finish(("return", out))
    require(single(paths, SESSION + "get_cluster_state") == (
        ("call", "scylla", CLUSTER + "get_state", ref(SELF, ".cluster")), ("return", R(0))),
        "reader did not pin the session state")
    for p in map(Path, paths[STATE + "get_token_endpoints_iter"]):
        mapping = p.core(DEREF, ref(SELF, ".keyspaces"))
        ks = p.call("scylla_cql_core", "scylla_cql::frame::response::result::TableSpec::<'a>::ks_name", ref(ARG, "*"))
        item = p.call("std", "std::collections::HashMap::<K, V, S, A>::get", ref(mapping, "*"), ref(ks, "*"))
        error = closure(STATE + "get_token_endpoints_iter", 0, ref(ARG, "*"))
        known = p.propagate(p.core(OPT + "ok_or_else", item, error))
        if known is not None:
            locator = p.call("scylla", STATE + "replica_locator", ref(SELF))
            keyspace = p.core(DEREF, ref(known, "*"))
            replicas = p.call("scylla", "routing::locator::ReplicaLocator::replicas_for_token",
                              ref(locator, "*"), ("arg", 3), ref(keyspace, "*", ".strategy"), NONE, ref(ARG, "*"))
            finish(p, p.core(INTO, replicas))


def construction(graphs, paths):
    for name in (FULL, PARTIAL):
        for p in map(Path, paths[name]):
            if name == FULL:
                old = p.core(DEREF, ref(OWNER, ".keyspaces"))
                resolved = p.call("scylla", STATE + "resolve_metadata_keyspaces", at(B, ".keyspaces"), ref(old, "*"))
                keys = p.call("alloc", ARC, resolved)
                previous = p.core(DEREF, ref(OWNER, ".topology"))
                pair = p.call("scylla", STATE + "calculate_new_topology", at(B, ".peers"),
                              ref(previous, "*", ".known_nodes"), ref(C, "*"), D)
                config = C
            else:
                parent = graphs[name]["def_path"]
                topology = p.core(OPT + "and_then", B, closure(parent, 0, ref(OWNER), ref(D, "*"), ref(E)))
                schema = p.core(OPT + "map", C, closure(parent, 1, ref(OWNER)))
                if p.branch(p.core(OPT + "is_none", ref(topology)), True, False):
                    if p.branch(p.core(OPT + "is_none", ref(schema)), True, False):
                        p.finish(("return", NONE))
                        continue
                pair = p.core(OPT + "unwrap_or_else", topology, closure(parent, 2, ref(OWNER)))
                keys = p.core(OPT + "unwrap_or_else", schema, closure(parent, 3, ref(OWNER)))
                config = D
            tablets = p.core(CLONE, ref(OWNER, ".locator", ".tablets"))
            old = p.core(DEREF, ref(OWNER, ".topology"))
            nodes = ref(pair, 0) if name == FULL else ref(p.core(DEREF, ref(pair, 0)), "*", ".known_nodes")
            resolved = p.core(DEREF, ref(keys))
            p.call("scylla", STATE + "perform_tablets_maintenance", mut(tablets), ref(old, "*", ".known_nodes"),
                   nodes, ref(resolved, "*"))
            future = p.call("scylla", LOCATOR, keys, at(pair, 1), tablets,
                            ref(config, "*", ".connection_config", ".background_tasks"))
            ready = p.poll(future, *yields(graphs[name]))
            if ready is None:
                continue
            if name == FULL:
                topology = p.call("alloc", ARC, p.call("scylla", "cluster::state::Topology::new", at(pair, 0)))
                cluster = p.core(OPT + "map", at(B, ".cluster_name"), ("function", "std::convert::From::from"))
            else:
                topology = at(pair, 0)
                cluster = p.core(CLONE, ref(OWNER, ".cluster_name"))
            state = ("construct", STATE[:-2], "ClusterState", topology, at(ready, 1), at(ready, 0), cluster)
            p.finish(("return", state if name == FULL else some(state)))
    require(one(paths, PARTIAL, 2)[0][3] == ref(OWNER, ".topology") and
            one(paths, PARTIAL, 2)[1][2:] == ("routing::locator::ReplicaLocator::ring", ref(OWNER, ".locator")) and
            one(paths, PARTIAL, 2)[-1] == ("return", ("tuple", R(0), R(4))) and
            one(paths, PARTIAL, 3)[0][3] == ref(OWNER, ".keyspaces"), "mixed partial snapshots")
    for p in map(Path, paths[LOCATOR]):
        task = p.call("scylla", "utils::background_tasks::BackgroundTasks::spawn_blocking", ref(D, "*"),
                      closure(graphs[LOCATOR]["def_path"], 0, A, B, C))
        ready = p.poll(task, *yields(graphs[LOCATOR]))
        if ready is not None:
            p.finish(("return", p.core("result::Result::<T, E>::unwrap", ready)))
    build = one(paths, LOCATOR, 0)
    require(build[0][3] == ref(A) and build[1][3] == ref(R(0), "*") and build[2][3] == R(1)
            and build[3][3] == R(2) and build[4][3] == B and build[5:] == (
                ("call", "scylla", "routing::locator::ReplicaLocator::new", R(4), R(3), C),
                ("return", ("tuple", R(5), A))), "locator and keyspaces differ")


def publication(paths):
    rows = set()
    changes = at(B, ".metadata_changes", "Some", 0)
    for path in paths[APPLY]:
        e = path["events"]
        require(e[1:3] == (("call", "core", "std::ops::Deref::deref", ref(OWNER, ".cluster_state")),
                           ("call", "arc_swap", SWAP + "load_full", ref(R(1), "*")))
                and len(calls(e, SWAP + "load_full")) == 1, "mixed base snapshots")
        stores, sends = calls(e, STORE), calls(e, SEND)
        require(len(stores) <= 1 and len(sends) <= 1 and (not sends or stores), "reply before publication")
        builders = calls(e, FULL) + calls(e, PARTIAL)
        if not builders:
            # The tracer enumerates both switch arms even when the value
            # is a literal None. A Some arm on that literal is infeasible.
            require(not stores or ("branch", NONE, "Some") in e, "published hints alone")
            continue
        (start, build), = builders
        full = build[2] == FULL
        inputs = (at(changes, "Full", ".metadata"),) if full else (
            at(changes, "Partial", 0, ".peers"), at(changes, "Partial", 0, ".schema"))
        require(e[start - 2] == ("call", "core", "std::ops::Deref::deref", ref(R(2))) and
                build[3:] == (ref(R(start - 2), "*"), *inputs, ref(OWNER, ".node_config"), R(start - 1)),
                "wrong metadata inputs")
        if not stores:
            continue
        idx, store = stores[0]
        ready = at(R(start + 4), "Ready", 0)
        require(e[start + 1][3] == R(start) and e[start + 4][2] == "futures::Future::poll"
                and e[start + 5] == ("branch", R(start + 4), "Ready"), "publication before ready")
        if full:
            index, wrap = unique(e, ARC)
            require(wrap[3:] == (ready,), "wrong full result")
            group = some(("tuple", R(index), at(changes, "Full", ".refresh_responses")))
        else:
            index, wrap = unique(e, "std::" + OPT + "map")
            require(wrap[3:] == (ready, ("closure", selector(APPLY, 3))), "wrong partial result")
            group = R(index)
        pair = at(group, "Some", 0)
        require(("branch", group, "Some") in e[:idx] and store[3:] == (mut(OWNER), at(pair, 0))
                and e[idx + 1] == ("call", "core", "std::" + INTO, at(pair, 1))
                and e[idx + 2] == ("call", "core", "std::" + ITER + "next", mut(R(idx + 1))),
                "wrong state or waiter origin")
        if sends:
            require(sends == [(idx + 4, ("call", "tokio", SEND, at(R(idx + 2), "Some", 0),
                                         ("construct", RESULT, "Ok", UNIT)))]
                    and path["restart"] == idx + 2, "wrong reply order or loop")
        rows.add((full, bool(sends)))
    require(rows == {(a, b) for a in (False, True) for b in (False, True)} and one(paths, APPLY, 3) == (
        ("call", "alloc", ARC, ARG), ("call", "alloc", "std::vec::Vec::<T>::new"),
        ("return", ("tuple", R(0), R(1)))), "wrong partial waiter list or incomplete publication")


def relocation(paths):
    require(set(events(paths, MARK)) == {
        (("branch", SELF, "InFlight"), ("write", at(SELF, "InFlight", ".outdated"), True), ("return", "unit")),
        (("branch", SELF, "Due"), ("return", "unit")),
        (("branch", SELF, "Idle"), ("return", "unit"))}, "lost relocation invalidation")
    require(any(e[-1] == ("return", some(("tuple", at(R(4), "Ready", 0), at(OWNER, "InFlight", ".outdated"))))
                for e in events(paths, RELOCATE + "wait")), "relocation lost outdated flag")
    require(single(paths, PLAN + "note_full_needed")[1] ==
            ("write", SELF, ("construct", META + "FetchPlan", "Full")), "did not force a full fetch")
    require(("write", at(SELF, "Partial", ".topology"), True) in
            next(e for e in events(paths, PLAN + "note_topology") if e[0][-1] == "Partial"), "missed topology hint")
    arm = closure(TAKEOVER, 0)[1]
    require(single(paths, arm)[0][2:] == (UPDATE + "merge_metadata", mut(ARG, "*"), A, NONE),
            "relocation answered an older request")
    rows = set()
    plan, metadata, flag = (("arg", i) for i in (4, 5, 6))
    for e in events(paths, TAKEOVER):
        stale = e[1][-1]
        require(e[1][:2] == ("branch", flag), "wrong stale test")
        if not stale:
            require(e[3][2:] == ("std::" + OPT + "is_some", ref(SELF, ".pending_request")) and
                    e[4][:2] == ("branch", R(3)), "wrong pending request")
        waiting = e[4][-1] if not stale else None
        refresh = [c[3:] for _, c in calls(e, PLAN + "note_full_needed")]
        publish = [c[3:] for _, c in calls(e, FETCH + "send_update")]
        require(refresh == ([(mut(plan),)] if stale or waiting else []) and
                publish == ([] if stale else [(mut(SELF), ("closure", arm, metadata))]),
                "stale relocation or lost refresh")
        for pending in ((True, False) if stale else (waiting,)):
            rows.add((stale, pending, "retry" if not publish else "publishAndRetry" if refresh else "publish"))
    require(len(rows) == 4, "missing relocation outcome")
    return sorted(rows)


def query(graphs, paths):
    for p in map(Path, paths[QUERY]):
        stmt = p.call("scylla", SESSION + "get_schema_version_statement", ref(OWNER))
        fut = p.call("scylla", "network::connection::Connection::query_unpaged", ref(B, "*"), ref(stmt, "*"))
        response = p.poll(fut, *yields(graphs[QUERY]))
        if response is None or (value := p.propagate(response)) is None:
            continue
        rows = p.call("scylla", "response::query_result::QueryResult::into_rows_result", value)
        parsed = p.propagate(p.core(MAP, rows, ("function", ERROR + "::TracesEventsIntoRowsResultError")))
        if parsed is not None:
            row = p.call("scylla", "response::query_result::QueryRowsResult::single_row", ref(parsed))
            uuid = p.propagate(p.core(MAP, row, ("function", ERROR + "::SingleRowError")))
            if uuid is not None:
                finish(p, at(uuid, 0))

    # Only a successful query may yield a version. Errors loop to the
    # next connection, storing at most the first of each error category.
    metadata_errors = []
    for p in map(Path, paths[READ]):
        it = p.core(INTO, B)
        conn = p.core(ITER + "next", mut(it))
        if p.branch(conn, "Some", "None") == "None":
            if p.branch(NONE, "Some", "None") == "Some":
                finish(p, at(NONE, "Some", 0), "Err")
            else:
                broken = p.core(OPT + "unwrap", NONE)
                finish(p, ("construct", "client::session::SchemaNodeResult", "BrokenConnection", broken))
            continue
        target = p.core(DEREF, ref(conn, "Some", 0))
        attempt = p.call("scylla", QUERY, ref(OWNER), ref(target, "*"))
        answer = p.poll(attempt, *yields(graphs[READ]))
        if answer is None:
            continue
        if p.branch(answer, "Ok", "Err") == "Ok":
            finish(p, ("construct", "client::session::SchemaNodeResult", "Success", at(answer, "Ok", 0)))
        else:
            error = at(answer, "Err", 0)
            branches = [e[-1] for _, e in p.events[p.index:] if e[0] == "branch"]
            if branches[:2] == ["RequestError", "RepreparedMetadataChanged"]:
                metadata_errors.append(branches[-1])
            if branches[:2] == ["RequestError", "BrokenConnectionError"]:
                error = at(error, "RequestError", 0, "BrokenConnectionError", 0)
            require(type(branches[-1]) is bool and p.path["restart"] == 1 and
                    p.path["changed"] == (((NONE, some(error)),) if branches[-1] else ()),
                    "wrong error stored by per-node retry")
    require(sorted(metadata_errors) == [False, True], "missing metadata mismatch retry path")


def participants(graphs, paths):
    completed, = (e for e in events(paths, POOLS) if len(e) == 16)
    require(completed[3][3] == ref(SELF, ".topology") and completed[4][3] == ref(R(3), "*", ".known_nodes")
            and completed[5][3:] == (R(4), closure(POOLS, 0)) and completed[6][3] == mut(R(5))
            and completed[7][2:] == (FIND, mut(R(6), "*"), ("function", "std::result::Result::<T, E>::is_ok"))
            and completed[11:] == (
                ("call", "core", "std::" + ITER + "filter_map", R(5), ("function", "std::result::Result::<T, E>::ok")),
                ("call", "core", "std::iter::once", at(R(9), "Continue", 0)),
                ("call", "core", "std::" + ITER + "chain", R(12), R(11)),
                ("call", "core", "std::" + ITER + "map", R(13), closure(POOLS, 1)),
                ("return", ("construct", RESULT, "Ok", R(14)))), "wrong working pools")
    require(one(paths, CHECK, 0) == (("return", ("coroutine", graphs["per_node"]["def_hash"],
            at(ARG, 0), at(SELF, 0, "*"), at(ARG, 1))),), "wrong per-host job")
    for p in map(Path, paths["per_node"]):
        fut = p.call("scylla", READ, ref(B, "*"), C)
        answer = p.poll(fut, *yields(graphs["per_node"]))
        if answer is not None:
            p.finish(("return", ("tuple", A, answer)))
    for index, candidate in ((1, ref(ARG, "*", "*", 0)), (5, ref(ARG))):
        require(one(paths, CHECK, index) == (
            ("call", "core", "std::cmp::PartialEq::eq", candidate, ref(SELF, 0, "*")), ("return", R(0))),
            "wrong required host or version comparison")
    require(one(paths, CHECK, 2) == (("return", at(ARG, 1)),), "lost node result")
    require(set(events(paths, selector(CHECK, 3))) == {
        (("branch", at(ARG, "*", "*"), variant), ("return", variant == "Success"))
        for variant in ("Success", "BrokenConnection")}, "wrong first version")
    reports = {}
    for e in events(paths, selector(CHECK, 4)):
        variant = e[0][2]
        require(e[0][:2] == ("branch", ARG) and
                e[-1] == ("return", some(at(ARG, "Success", 0)) if variant == "Success" else NONE),
                "skipped a participant or counted a broken pool")
        reports[variant] = e[-1][1] != NONE
    require(reports == {"Success": True, "BrokenConnection": False}, "missing participant class")


def broken_error(p, source):
    error = p.core(CLONE, ref(source, "BrokenConnection", 0))
    finish(p, ("construct", ERROR, "RequestError",
               ("construct", "errors::RequestAttemptError", "BrokenConnectionError", error)), "Err")


def iter_slice(p, values):
    slice_ref = p.core(DEREF, ref(values))
    return p.call("core", "core::slice::<impl [T]>::iter", ref(slice_ref, "*"))


def agreement(p, frame):
    snapshot = p.call("scylla", SESSION + "get_cluster_state", ref(OWNER))
    state = p.core(DEREF, ref(snapshot))
    pools = p.propagate(p.call("scylla", POOLS, ref(state, "*")))
    if pools is None:
        return "no-pool"
    parent = frame["def_path"]
    jobs = p.core(ITER + "map", pools, closure(parent, 0, ref(A)))
    joined = p.call("futures_util", "futures::future::join_all", jobs)
    answers = p.poll(joined, *yields(frame))
    if answers is None:
        return "pending"
    required = p.branch(C, "Some", "None") == "Some"
    if required:
        host = at(C, "Some", 0)
        match = p.core(ITER + "find", mut(iter_slice(p, answers)), closure(parent, 1, ref(host)))
        if p.branch(match, "Some", "None") == "None":
            finish(p, ("construct", ERROR, "RequiredHostAbsent", host), "Err")
            return "absent"
        chosen = at(match, "Some", 0, "*", 1)
        if p.branch(chosen, "Ok", "Err") == "Err":
            finish(p, p.core(CLONE, ref(chosen, "Err", 0)), "Err")
            return "required-error"
        response = at(chosen, "Ok", 0)
        if p.branch(response, "Success", "BrokenConnection") == "BrokenConnection":
            broken_error(p, response)
            return "required-broken"
    prefix = "required-" if required else "optional-"
    results = p.core(ITER + "map", p.core(INTO, answers), closure(parent, 2))
    values = p.propagate(p.call("itertools", "itertools::Itertools::try_collect", results))
    if values is None:
        return prefix + "failed"
    first = p.call("itertools", FIND, iter_slice(p, values), closure(parent, 3))
    picked = at(p.core(OPT + "unwrap", first), "*")
    if p.branch(picked, "Success", "BrokenConnection") == "BrokenConnection":
        broken_error(p, picked)
        return prefix + "no-version"
    local = at(picked, "Success", 0)
    versions = p.core(ITER + "filter_map", p.core(INTO, values), closure(parent, 4))
    same = p.core(ITER + "all", mut(versions), closure(parent, 5, ref(local)))
    finish(p, p.call("core", "core::bool::<impl bool>::then_some", same, local))
    return prefix + "compared"


def timeout(p, frame):
    parent = frame["def_path"]
    check = closure(parent, 0, ref(OWNER), ref(B, "*"), ref(C))
    delay = closure(parent, 1, ref(OWNER))
    inner = p.call("scylla", RETRY, check, delay, mut(NONE))
    limit = at(OWNER, ".schema_agreement_timeout")
    outcome = p.poll(p.call("tokio", "tokio::time::timeout", limit, inner), *yields(frame))
    if outcome is None:
        return "pending"
    if p.branch(outcome, "Ok", "Err") == "Ok":
        result = at(outcome, "Ok", 0)
        tag = p.branch(result, "Ok", "Err")
        finish(p, at(result, tag, 0), tag)
        return "inner-" + tag
    some_failure = p.branch(NONE, "None", "Some") == "Some"
    if some_failure and p.branch(at(NONE, "Some", 0), "Ok", "Err") == "Err":
        finish(p, at(NONE, "Some", 0, "Err", 0), "Err")
        return "transient"
    finish(p, ("construct", ERROR, "Timeout", limit), "Err")
    return "splitVote" if some_failure else "noAttempt"


def retry(p, frame):
    charge, check, pause = yields(frame)
    budget = p.call("scylla", "utils::poll_budget::PollBudget::new")
    if p.poll(p.call("scylla", "utils::poll_budget::PollBudget::charge", mut(budget)), charge) is None:
        return "budget"
    invoke = "ops::FnMut::call_mut"
    result = p.poll(p.core(invoke, mut(A), UNIT), check)
    if result is None:
        return "pending"
    # Ignore the optional tracing call sequence, but no intervening writes.
    while p.events[p.index][1][:2] != ("branch", result):
        _, e = p.next()
        require((e[0] == "branch" and type(e[2]) is bool) or
                (e[0] == "call" and e[1] in ("core", "tracing", "tracing_core")), "unexpected retry effect")
    if p.branch(result, "Ok", "Err") == "Ok":
        version = at(result, "Ok", 0)
        if p.branch(version, "Some", "None") == "Some":
            finish(p, at(version, "Some", 0))
            return "agreed"
        stored = ("construct", RESULT, "Ok", UNIT)
    else:
        err = at(result, "Err", 0)
        decide = p.call("scylla", SESSION + "classify_schema_check_error", ref(err))
        if p.branch(decide, "Break", "Continue") == "Break":
            finish(p, err, "Err")
            return "fatal"
        stored = ("construct", RESULT, "Err", err)
    require(p.next()[1] == ("write", at(C, "*"), some(stored)), "lost last failure")
    if p.poll(p.core(invoke, mut(B), UNIT), pause) is not None:
        require(p.index == len(p.events) and p.path["restart"] == 1 and not p.path["changed"], "wrong retry edge")
    return "splitVote" if stored[2] == "Ok" else "transient"


def wrappers(graphs, paths):
    for inner in (WAIT, CHECK):
        name = inner.removesuffix("_with_required_node")
        for p in map(Path, paths[name]):
            guard = p.propagate(p.call("scylla", SESSION + "enter_request", ref(OWNER)))
            if guard is not None:
                task = p.call("scylla", inner, ref(OWNER), ref(guard), NONE)
                done = p.poll(task, *yields(graphs[name]))
                if done is not None:
                    p.finish(("return", done))

    name = CLUSTER + "refresh_metadata"
    send, reply = yields(graphs[name])
    for p in map(Path, paths[name]):
        chan = p.call("tokio", "tokio::sync::oneshot::channel")
        request = ("construct", "cluster::metadata::update::RefreshRequest", "RefreshRequest", at(chan, 0))
        task = p.call("tokio", "tokio::sync::mpsc::Sender::<T>::send", ref(OWNER, ".refresh_channel"), request)
        for i, (future, suspend) in enumerate(((task, send), (at(chan, 1), reply))):
            ready = p.poll(future, suspend)
            if ready is None:
                break
            outcome = p.propagate(p.core(MAP, ready, ("closure", selector(name, i))))
            if outcome is None:
                break
            if i:
                p.finish(("return", outcome))
    for i in (0, 1):
        require(one(paths, name, i)[-1] == ("return", ("construct", "errors::SessionShutDownError",
                                                        "SessionShutDownError")), "wrong refresh shutdown error")
    for p in map(Path, paths[PUBLISH]):
        pending = p.core(OPT + "take", mut(SELF, ".pending_request"))
        channel = p.core(OPT + "map", pending, closure(PUBLISH, 0))
        sent = p.call("scylla", FETCH + "send_update", mut(SELF), closure(PUBLISH, 1, ARG, channel))
        tag = "Continue" if p.branch(sent, "Ok", "Err") == "Ok" else "Break"
        p.finish(("return", ("construct", "std::ops::ControlFlow", tag, UNIT)))
    require(single(paths, closure(PUBLISH, 0)[1]) == (("return", at(ARG, ".response_chan")),)
            and single(paths, closure(PUBLISH, 1)[1]) == (
                ("call", "scylla", UPDATE + "merge_metadata", mut(ARG, "*"), A, B), ("return", R(0))),
            "lost explicit refresh channel")


def worker(receipts):
    # Follow actual normal successors of the FetchOutcome match. Cut
    # paths at a publish, forced refresh or return to the worker.
    cc = async_constructor(receipts[FETCH + "work_on_cc"])
    blocks = cc["blocks"]

    def site(name):
        block, = [b for b in blocks if b.get("callee") == name]
        return block

    def local(block, operand):
        target = operand["move"]
        value, = [a["value"] for a in block["facts"]["assignments"] if a.get("dest") == target]
        return value

    mark = site(MARK)
    wait = site(RELOCATE + "wait")
    require(local(mark, mark["facts"]["args"][0]) == local(wait, wait["facts"]["args"][0]),
            "fetch invalidated another relocation")
    candidate = site("cluster::metadata::cc_establisher::ControlConnectionEstablisher::apply_relocation")
    takeover = site(TAKEOVER)
    saved = local(takeover, takeover["facts"]["args"][-1])["copy"]
    origin, = [a["value"]["copy"] for a in candidate["facts"]["assignments"] if a.get("dest") == saved]
    require(origin[1:] == ["Some", 0, 1], "dropped relocation flag")

    def branches(index, expected):
        b = blocks[index]
        facts = b["facts"]
        tag = local(b, facts["discr"])
        require(tuple(v["name"] for v in tag["variants"]) == expected and
                [c["value"] for c in b["cases"]] == [v["tag"] for v in tag["variants"]],
                "wrong metadata discriminant")
        return {v["name"]: c["target"] for v, c in zip(tag["variants"], b["cases"])}

    def ends(start):
        pending, seen, out = [start], set(), set()
        while pending:
            i = pending.pop()
            if i in seen:
                continue
            seen.add(i)
            b = blocks[i]
            target = b.get("callee")
            if target in (PUBLISH, FETCH + "send_update", PLAN + "note_full_needed"):
                out.add(target)
            elif b["kind"] == "return":
                out.add("return")
            elif b["kind"] != "unreachable":
                require(not b["cleanup"] and b["kind"] != "suspend", "unfinished fetch handling")
                pending.extend([b["normal"]] if "normal" in b else b["successors"])
        return out

    checked = {}
    for aspect, start in branches(mark["normal"], ("Full", "Topology", "ClientRoutes", "Schema")).items():
        success = PUBLISH if aspect == "Full" else FETCH + "send_update"
        fail = "return" if aspect == "Full" else PLAN + "note_full_needed"
        cases = branches(start, ("Ok", "Err"))
        if aspect in ("Schema", "ClientRoutes"):
            cases["Ok"] = branches(cases["Ok"], ("None", "Some"))["Some"]
        for tag, expected in (("Ok", success), ("Err", fail)):
            targets = ends(cases[tag])
            require(targets == {expected}, "wrong " + aspect + " " + tag + " outcome " + str(targets))
            checked[aspect + "/" + tag] = expected
    for name in (FETCH + "work_on_cc", FETCH + "work_without_cc", WORKER + "work"):
        require(_await_paths(async_constructor(receipts[name]), direct_drop=False)["status"] == "linked",
                "missing worker repoll " + name)
    return checked


def partial_updates(paths):
    # A partial topology fetch replaces all peers, including when the
    # slot already contains a full fetch with outstanding reply channels.
    apply = "cluster::metadata::update::PartialMetadataChanges::merge_peers"
    require(single(paths, apply) == (("drop", at(SELF, ".peers")), ("write", at(SELF, ".peers"), some(ARG)),
                                     ("return", "unit")), "lost partial peer list")
    for p in map(Path, paths[UPDATE + "merge_topology_update"]):
        slot = p.call("scylla", UPDATE + "slot_mut", mut(SELF))
        changes = at(slot, "*", ".metadata_changes")
        if p.branch(changes, "Some", "None") == "None":
            new = p.core("default::Default::default")
            p.call("scylla", apply, mut(new), ARG)
            partial = ("construct", "cluster::metadata::update::MetadataChanges", "Partial", new)
            require(p.next()[1] == ("drop", changes) and p.next()[1] == ("write", changes, some(partial)),
                    "wrong new peer list")
        else:
            held = at(changes, "Some", 0)
            if p.branch(held, "Partial", "Full") == "Partial":
                value = p.call("scylla", apply, mut(held, "Partial", 0), ARG)
                p.finish(("return", value))
                continue
            peers = at(held, "Full", ".metadata", ".peers")
            require(p.next()[1] == ("drop", peers) and p.next()[1] == ("write", peers, ARG),
                    "full fetch lost later topology")
        p.finish(("return", "unit"))

    # A keyspace error requests a retry. An event already in the plan
    # takes precedence, including an explicit drop.
    for name in ("handle_metadata_keyspace_errors", "handle_partial_fetch_keyspace_errors"):
        for p in map(Path, paths[FETCH + name]):
            source = p.call("std", "std::collections::HashMap::<K, V, S, A>::iter", ref(ARG, "*", ".keyspaces"))
            item = p.core(ITER + "next", mut(p.core(INTO, source)))
            if p.branch(item, "Some", "None") == "None":
                p.finish(("return", "unit"))
                continue
            value = at(item, "Some", 0, 1, "*")
            if "partial" in name:
                value = at(value, "Present", 0) if p.branch(value, "Present", "Absent") == "Present" else None
            if value is not None and p.branch(value, "Ok", "Err") == "Err":
                key = p.core(CLONE, ref(item, "Some", 0, 0, "*"))
                p.call("scylla", PLAN + "note_keyspace_err", mut(SELF), key)
            require(p.path["restart"] == 2 and p.index == len(p.events), "skipped keyspace retry")
    e = single(paths, META + "SchemaFetchRequest::note_error")
    require(e[0][3:] == (mut(SELF, ".keyspaces"), ARG) and
            e[1][2:] == ("std::collections::hash_map::Entry::<'a, K, V, A>::or_insert", R(0),
                          ("construct", "cluster::metadata::fetching::LastKeyspaceChange", "Altered")),
            "keyspace retry displaced an event")


def inspect(graphs, paths):
    partial_updates(paths)
    wrappers(graphs, paths)
    readers(paths)
    construction(graphs, paths)
    publication(paths)
    decisions = relocation(paths)
    query(graphs, paths)
    participants(graphs, paths)
    require(one(paths, WAIT, 0) == (("call", "scylla", CHECK, ref(SELF, 0, "*"), ref(SELF, 1, "*"),
                                    at(SELF, 2, "*")), ("return", R(0))) and
            one(paths, WAIT, 1) == (("call", "tokio", "tokio::time::sleep", at(SELF, 0, "*", ".schema_agreement_interval")),
                                    ("return", R(0))), "wrong retry arguments")
    classes = {}
    for name, check, expected in (
        (CHECK, agreement, {"no-pool", "pending", "absent", "required-error", "required-broken"} |
         {a + b for a in ("required-", "optional-") for b in ("failed", "no-version", "compared")}),
        (WAIT, timeout, {"pending", "inner-Ok", "inner-Err", "transient", "splitVote", "noAttempt"}),
        (RETRY, retry, {"pending", "budget", "agreed", "fatal", "splitVote", "transient"}),
    ):
        observed = [check(Path(p), graphs[name]) for p in paths[name]]
        require(set(observed) == expected, "missing " + name + " decision")
        classes[name] = observed
    return dict(takeover=decisions, agreement=classes)


COUNTS = {
    FETCH + "handle_metadata_keyspace_errors": 3, FETCH + "handle_partial_fetch_keyspace_errors": 4,
    META + "SchemaFetchRequest::note_error": 1, UPDATE + "merge_topology_update": 3,
    "cluster::metadata::update::PartialMetadataChanges::merge_peers": 1,
    PUBLISH: 2, CLUSTER + "refresh_metadata": 5, SESSION + "await_schema_agreement": 3, SESSION + "check_schema_agreement": 3,
    CLUSTER + "get_state": 1, SESSION + "get_cluster_state": 1, STORE: 1, APPLY: 92,
    STATE + "get_token_endpoints_iter": 2, FULL: 2, PARTIAL: 5, LOCATOR: 2,
    PLAN + "note_topology": 2, PLAN + "note_full_needed": 1, MARK: 3, RELOCATE + "wait": 6,
    TAKEOVER: 5, CHECK: 11, WAIT: 6, RETRY: 26, READ: 44, QUERY: 5, POOLS: 3,
}
CLOSURES = {
    selector(CLUSTER + "refresh_metadata", 0): 1, selector(CLUSTER + "refresh_metadata", 1): 1,
    closure(PUBLISH, 0)[1]: 1, closure(PUBLISH, 1)[1]: 1,
    **{selector(CHECK, i): n for i, n in enumerate((1, 1, 1, 2, 2, 1))},
    selector(WAIT, 0): 1, selector(WAIT, 1): 1, selector(PARTIAL, 2): 1, selector(PARTIAL, 3): 1,
    selector(LOCATOR, 0): 1, selector(APPLY, 3): 1, closure(TAKEOVER, 0)[1]: 1,
}


def mutations(graphs, paths):
    """Mutate a compiler path in isolation, without consulting source hashes."""
    failures = {}

    def reject(label, method, change, reason):
        for n, path in enumerate(paths[method]):
            old = path["events"]
            edited = change(old)
            if edited is None:
                continue
            altered = list(paths[method])
            altered[n] = dict(path, events=edited)
            try:
                inspect(graphs, {**paths, method: altered})
            except ValueError as exc:
                require(reason in str(exc), f"wrong failure for {label}: {exc}")
                failures[label] = dict(method=method, blocks=path["blocks"], reason=str(exc),
                                       before=canonical_digest(old), after=canonical_digest(edited))
                return
            raise AssertionError("accepted " + label)
        raise AssertionError("unexercised " + label)

    def modify(target, transform):
        def change(events):
            for i, event in enumerate(events):
                if target(event):
                    return (*events[:i], transform(event), *events[i+1:])
        return change

    def rename(old, new):
        return modify(lambda e: e[0] == "call" and e[2] == old, lambda e: (*e[:2], new, *e[3:]))

    reject("hide-metadata-change", READ,
           modify(lambda e: e[0] == "branch" and e[-1] == "RepreparedMetadataChanged",
                  lambda e: (*e[:-1], "RepreparedIdChanged")), "missing metadata mismatch retry path")
    reject("ignore-dissent", CHECK, rename("std::" + ITER + "all", "std::" + ITER + "any"),
           "unexpected arguments or call")
    reject("accept-wrong-host", selector(CHECK, 1), rename("std::cmp::PartialEq::eq", "std::cmp::PartialEq::ne"),
           "wrong required host")
    reject("discard-version", selector(CHECK, 4),
           modify(lambda e: e[0] == "return" and e[1] != NONE, lambda e: ("return", NONE)), "skipped a participant")
    reject("mix-snapshots", FULL, modify(lambda e: e[0] == "call" and e[2] == LOCATOR,
                                         lambda e: (*e[:4], at(OWNER, ".locator", ".ring"), *e[5:])),
           "unexpected arguments or call")
    reject("drop-old-schema", selector(PARTIAL, 3),
           modify(lambda e: e[0] == "call", lambda e: (*e[:3], ref(OWNER, ".topology"))), "mixed partial snapshots")
    reject("discard-keyspace-event", META + "SchemaFetchRequest::note_error",
           modify(lambda e: e[0] == "call" and e[2].endswith("or_insert"),
                  lambda e: (*e[:2], "insert", *e[3:])), "keyspace retry displaced an event")
    reject("late-relocation", MARK, modify(lambda e: e[0] == "write", lambda e: (*e[:-1], False)),
           "lost relocation invalidation")
    reject("lost-topology", PLAN + "note_topology",
           modify(lambda e: e[0] == "write", lambda e: (*e[:-1], False)), "missed topology hint")
    reject("ignore-timeout", WAIT, rename("tokio::time::timeout", "tokio::time::sleep"), "unexpected arguments")
    reject("discard-last-failure", RETRY, modify(lambda e: e[0] == "write", lambda e: (*e[:-1], NONE)),
           "lost last failure")
    reject("ignore-fetch-error", PUBLISH, modify(lambda e: e[0] == "branch" and e[-1] == "Err",
                                                  lambda e: (*e[:-1], "Ok")), "unexpected path suffix")

    def early(events):
        if calls(events, FULL) and calls(events, SEND):
            store, _ = unique(events, STORE)
            send, _ = unique(events, SEND)
            return (*events[:store], events[send], *events[store:send], *events[send + 1:])

    reject("reply-before-store", APPLY, early, "wrong state or waiter origin")
    return failures
