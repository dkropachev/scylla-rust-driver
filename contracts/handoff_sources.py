"""Interprocedural checks between prepared paging, routing, retries and the pool."""

from hashlib import sha256

from cpp_contracts.rust_frontend.coverage import DependencyGraph
from cpp_contracts.rust_frontend.effects import at, result, trace_effects
from cpp_contracts.rust_frontend.refinement import rust_source
from cpp_contracts.shared.schema import canonical_digest

from async_paths import FRAME, Path, require, yields
from attempt_consistency import _Inputs, _dest
from execution_limits import NAMES, SUPPORTED
from poll_work import _select
from pool_paths import NODE
from prepared_evidence import PREP
from timeout_evidence import ROLES, ROOT, _paths

PAGE = NAMES["prepared_pages"]
ITER = "std::iter::Iterator::"
TARGET = "client::execution::NodeAttemptTarget"
PLAN = "policies::load_balancing::plan::Plan::<'a>::new"
TOKEN = PREP + "extract_partition_key_and_calculate_token"
POOL = NODE + "connection_for_shard"
SELECTED = {
    **{k: NAMES[k] for k in ("execute_iter", "prepared_pages", "session_page", "fiber",
                             "fetch_next", "execute_raw_with_consistency", "wrapper")},
    "node": ROLES["node"], "lookup": ROLES["lookup"], "pool": POOL, "token": TOKEN,
    "target": TARGET + "::<'a>::new", "serialize": PREP + "serialize_values",
}
EXTRA = {
    "target": "763fa642112d4957483617743769c871ee717b39da3e4d1dece78eb2ccbb0907",
    "token": "72d9e6ab35a7bbe6a4942e2e8355cef5adac3965372d96c9cdc89b1964a24ded",
    "serialize": "dc42eaf928d3ce7675fd7564cb8baa548002a2a857ba950b1580537d946603e0",
    "pool": "833b6bc972dd76bedf43f488589b5460f0f3c720a537d954ed3393c719a1616d",
}


def check_entry(unit):
    outer, inner = unit["coroutines"]
    flow = _Inputs(outer)
    wrapped = flow.call(NAMES["outer"])
    task = flow.definition(flow.origin(wrapped["facts"]["args"][1])[0])
    require(task["coroutine"] == inner["def_hash"] and
            flow.inputs(task["captures"]) == [(1, 0), (1, 2), (1, 1)], "pager captures changed")
    routes = []
    for path in _paths(inner):
        p = Path(path)
        session = ("ref", at(FRAME, 0, "*"))
        token = p.propagate(p.call("scylla", "client::session::Session::enter_request", session))
        if token is None:
            routes.append("closed")
            continue
        stmt = p.core("convert::Into::into", at(FRAME, 2))
        row = p.propagate(p.call("scylla", SELECTED["serialize"], ("ref", stmt), ("ref", at(FRAME, 1))))
        if row is None:
            routes.append("rejected")
            continue
        call = p.call("scylla", PAGE, ("ref", token), session, stmt, row)
        wait, = yields(inner)
        answer = p.poll(call, wait)
        if answer is not None:
            p.finish(("return", answer))
        routes.append("pending" if answer is None else "ready")
    require(sorted(routes) == ["closed", "pending", "ready", "rejected"], "missing execution route")
    return routes


def route_token(unit):
    eager, _, worker, _ = unit["coroutines"]
    flow = _Inputs(eager)
    calculate = flow.call(TOKEN)
    unzip = flow.call("std::option::Option::<(T, U)>::unzip")
    require(flow.inputs(calculate["facts"]["args"]) == [(1, 2), (1, 3)] and
            flow.inputs(unzip["facts"]["args"]) == [(*_dest(calculate), "Ok", 0)],
            "routing used another binding")
    _, fields = flow.record("policies::load_balancing::RoutingInfo")
    pair, index = flow.origin(fields[2])
    require(index == 0 and flow.origin(flow.definition(pair)["tuple"][0]) == (*_dest(unzip), 1),
            "incorrect partition token")
    launch = flow.call("tokio::spawn")
    capture = flow.definition(flow.origin(launch["facts"]["args"][0])[0])
    later = _Inputs(worker)
    _, fields = later.record("policies::load_balancing::RoutingInfo")
    root, slot = later.origin(fields[2])
    require(root == 1 and capture["coroutine"] == worker["def_hash"]
            and flow.origin(capture["captures"][slot]) == (pair, index),
            "worker changed the partition token")
    return dict(calculate=calculate["block"], token_field=slot, worker=worker["def_hash"])


def one(graph):
    paths = trace_effects(graph)
    require(paths["status"] == "observed", "opaque target constructor")
    path, = paths["paths"]
    return path["events"]


def plan(units):
    page, _ = units["session_page"]["coroutines"]
    flow = _Inputs(page)

    def args(block):
        return flow.inputs(block["facts"]["args"])

    base = flow.call(PLAN)
    filtered = flow.call(ITER + "filter")
    stable = flow.call("std::iter::IntoIterator::into_iter")
    chain = flow.call(ITER + "chain")
    mapped = flow.call(ITER + "map")
    execute = flow.call(NAMES["wrapper"])
    require(args(base)[1] == (1, 2) and args(filtered)[0] == _dest(base)
            and args(stable) == [_dest(flow.call("std::option::Option::<T>::map"))]
            and args(chain) == [_dest(stable), _dest(filtered)]
            and args(mapped)[0] == _dest(chain) and args(execute)[1] == _dest(mapped), "different attempt plan")
    mapper = flow.definition(args(mapped)[1][0])
    closure, = [c for c in page["closures"] if c["def_path"] == mapper["closure"]]
    require(one(closure["effects"]) == (
        ("call", "scylla", SELECTED["target"], ("ref", at(("arg", 2), 0, "*")), at(("arg", 2), 1)),
        ("return", result(0))) and one(units["target"]["effects"]) == (
        ("return", ("construct", TARGET, "NodeAttemptTarget", FRAME, ("arg", 2))),), "wrong node or shard")
    return dict(plan=base["block"], mapper=closure["def_path"], execute=execute["block"])


def checkout(units):
    get, = units["node"]["coroutines"]
    wait, = yields(get)
    branches = []
    for path in _paths(get):
        p = Path(path)
        node = p.core("ops::Deref::deref", ("ref", at(FRAME, 0, "*", ".node", "*")))
        lookup = p.call("scylla", ROLES["lookup"], ("ref", at(node, "*")), at(FRAME, 0, "*", ".shard"))
        ready = p.poll(lookup, wait)
        if ready is not None:
            p.finish(("return", ready))
        branches.append("pending" if ready is None else "ready")
    lookup, = units["lookup"]["coroutines"]
    for path in _paths(lookup):
        p = Path(path)
        pool = p.propagate(p.call("scylla", "cluster::node::Node::get_pool", ("ref", at(FRAME, 0, "*"))))
        if pool is not None:
            found = p.call("scylla", POOL, ("ref", at(pool, "*")), at(FRAME, 1))
            p.finish(("return", found))
        branches.append("unavailable" if pool is None else "checkout")
    require(sorted(branches) == ["checkout", "pending", "ready", "unavailable"], "missing checkout route")
    return branches


def transfer(fiber):
    """Both tracing arms must dispatch the exact Arc used to record the coordinator."""
    frame, = fiber["coroutines"]
    flow = _Inputs(frame)
    get = flow.call("client::execution::AttemptTarget::get_connection")
    coord = flow.call("client::execution::AttemptTarget::coordinator")
    node = (*_dest(flow.call(ITER + "next")), "Some", 0)
    ready = [b for b in flow.blocks if b.get("callee") == "futures::Future::poll"]
    require(len(ready) == 4, "unexpected attempt poll")
    poll = ready[1]
    pin, = [b for b in flow.blocks if b.get("callee") == "std::pin::Pin::<Ptr>::new_unchecked"
            and _dest(b) == flow.origin(poll["facts"]["args"][0])]
    into, = [b for b in flow.blocks if b.get("callee") == "std::future::IntoFuture::into_future"
             and _dest(b) == flow.origin(pin["facts"]["args"][0])]
    selected = (*_dest(poll), "Ready", 0, "Ok", 0)
    require(flow.inputs(get["facts"]["args"]) == [node] and flow.inputs(into["facts"]["args"]) == [_dest(get)]
            and flow.inputs(coord["facts"]["args"]) == [node, selected], "checkout and coordinator disagree")
    attempts = []
    for b in flow.blocks:
        if b.get("callee") == "std::ops::Fn::call" and b["source"]["begin"]["file"] == "scylla/src/client/execution.rs":
            receiver, arguments = flow.inputs(b["facts"]["args"])
            arg = flow.definition(arguments[0])["tuple"][0]
            require(receiver == (1, 0, ".run_once") and flow.origin(arg) == selected, "wrong attempt connection")
            attempts.append(b["block"])
    require(len(attempts) == 2, "missing tracing branch")
    return dict(get=get["block"], poll=poll["block"], coordinator=coord["block"], attempts=attempts)


def sources(driver, profile):
    config = driver["profiles"][0]["configuration"]
    invocation, = [i for i in profile["invocations"].values() if i["crate_name"] == "scylla"]
    require(profile["id"] == "dev" and invocation["features"] == ["default"] and
            all(config[k] == invocation[k] for k in ("crate_name", "features", "target_triple", "mir_stage", "cfg",
                "overflow_checks", "debug_assertions", "pointer_width", "panic", "opt_level")),
            "incompatible workspace and standalone builds")
    receipts = _select(driver, SELECTED, SUPPORTED | EXTRA)
    projections = {}
    for role, name in SELECTED.items():
        u, = [u for u in driver["profiles"][0]["definitions"] if u["source_receipt"]["def_path"] == name]
        src = rust_source(driver, u)
        receipts[role] = u["source_receipt"]
        qualified = "scylla::" + name
        key, = [k for k, r in profile["definitions"].items() if r["name"] == qualified]
        row = profile["definitions"][key]
        begin = u["source"]["begin"]
        path = begin["file"]
        data = (ROOT / path).read_bytes()
        body = data.replace(b"\r\n", b"\n")[begin["offset"]:u["source"]["end"]["offset"]]
        require(u["qualified_name"] == qualified and begin == row["source"]["begin"]
                and sha256(data).hexdigest() == invocation["inputs"]["<workspace>/" + path]
                and sha256(body).hexdigest() == src["source_sha256"], "incompatible source for " + qualified)
        projections[role] = dict(id=key, name=qualified, compiler=src["def_hash"],
                                 receipt=canonical_digest(receipts[role]), body=src["body_sha256"])
    graph = DependencyGraph(profile)
    reached = graph.closure([projections["execute_iter"]["id"]])
    require(all(p["id"] in reached for p in projections.values()), "missing prepared page dependency")
    by_path = {r["def_path"]: r["def_hash"] for r in receipts.values()}
    for r in receipts.values():
        for graph in [r["effects"], *r["coroutines"]]:
            for b in (graph or {}).get("blocks", ()):
                if b.get("callee") in by_path:
                    require(b["def_hash"] == by_path[b["callee"]], "mismatched call target")
    return dict(definitions=projections, entry=check_entry(receipts["execute_iter"]),
                partition=route_token(receipts["prepared_pages"]), plan=plan(receipts),
                checkout=checkout(receipts), transfer=transfer(receipts["fiber"]))


SERIAL = "scylla_cql_core::frame::types::Consistency::is_serial"


def serial_law(spec, source, contract):
    """Resolve names against the actual compiler projection, including repr tags."""
    parameter, = source["parameter_projections"]
    tags = {v["name"]: v["tag"] for v in parameter["variants"]}
    require(spec["name"] == SERIAL and spec["success"] == "True exactly for Serial and LocalSerial."
            and spec["mode"] == "synchronous" and spec["return_shape"] == "bool"
            and spec["errors"] is None and spec["effects"] == [] and spec["progress_if"] == ["local"]
            and parameter["shared"] and not parameter["exclusive"] and not source["mutable_parameters"]
            and len(tags) == len(parameter["variants"]) == len(set(tags.values()))
            and parameter["bindings"][0]["name"] == "self.tag"
            and contract["outcomes"]["panics"] == "forbidden" and contract["modifies"] == [{"op": "empty-footprint"}]
            and not contract["raw_clauses"]["requires"], "unsupported serial operation law")
    clause, = contract["ensures"]
    require(clause["op"] == "==" and clause["left"]["name"] == "result"
            and clause["right"]["op"] == "||", "unexpected serial return")
    for side, variant in (("left", "Serial"), ("right", "LocalSerial")):
        test = clause["right"][side]
        require(test["op"] == "==" and test["left"]["op"] == "to-math"
                and test["left"]["value"]["op"] == "symbol" and test["left"]["value"]["name"] == "self.tag"
                and test["right"]["op"] == "literal" and test["right"]["value"] == tags[variant],
                "serial contract uses the wrong discriminant")
    return dict(covers=canonical_digest(spec), source_outcome="conditional", assumptions=spec["progress_if"])
