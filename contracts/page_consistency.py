"""Follow the first and background page callbacks back into the checked request runner."""

from cpp_contracts.rust_frontend.effects import at, result, trace_effects
from cpp_contracts.shared.schema import canonical_digest

from async_paths import require
from attempt_consistency import EXECUTE, OPTION, QUERY, _Inputs, _dest
from execution_limits import NAMES, SUPPORTED
from poll_work import _select
from timeout_evidence import ROLES

EXECUTOR = "client::pager::PagingExecutor::"
SHARED = ("query_pages", "prepared_pages", "pages", "session_page", "fetch_next", "pager", "wrapper", "fiber", EXECUTE)
EXTRA = {
    "query_first_page": "f4a991ba57e732501e95581663f3f190e5f20a96969e2b3cc9bf65376bd1fee7",
    "process_first_page": "8bebcca5a6b8b71e64bec6342ac4118167b9369573bd61a2d94088fb1a578274",
    "process_next_page": "fa5c0ebd209d0add8cff92e0c9135f7c29f598b8a6ce40a3e3fe905018738a89",
}


def _units(driver):
    names = {k: NAMES[k] for k in SHARED}
    names.update({k: EXECUTOR + k for k in EXTRA})
    names[QUERY] = ROLES[QUERY]
    return _select(driver, names, {**SUPPORTED, **EXTRA})


def _settings(graph):
    """PagingExecutor owns the initial profile snapshot for its whole lifetime."""
    fallback, = graph["closures"]
    route, = trace_effects(fallback["effects"])["paths"]
    require(route["events"] == (
        ("call", "scylla", ROLES["get_default_execution_profile_handle"], ("ref", at(("arg", 1), 0, "*"))),
        ("return", ("ref", at(result(0), "*")))), "wrong pager default")
    path, = trace_effects(graph)["paths"]
    events = path["events"]
    stmt = at(("arg", 2), "*")
    option = ("call", "core")
    deref = (*option, "std::ops::Deref::deref", ("ref", result(2)))
    require(events[:3] == (
        (*option, OPTION + "as_ref", ("ref", at(stmt, ".execution_profile_handle"))),
        (*option, OPTION + "unwrap_or_else", result(0), ("closure", fallback["def_path"], ("ref", at(("arg", 1), "*")))),
        ("call", "scylla", ROLES["access"], ("ref", at(result(1), "*"))),
    ), "wrong pager profile")
    require(events[8:12] == (
        (*option, OPTION + "as_ref", ("ref", at(stmt, ".retry_policy"))), deref,
        (*option, OPTION + "unwrap_or", result(8), ("ref", at(result(9), "*", ".retry_policy"))),
        (*option, "std::clone::Clone::clone", ("ref", at(result(10), "*"))),
    ), "wrong pager retry policy")
    for i, field in ((17, ".consistency"), (19, ".serial_consistency")):
        require(events[i:i+2] == (deref, (*option, OPTION + "unwrap_or", at(stmt, field), at(result(i), "*", field))),
                "wrong pager consistency selection")
    ret, value = events[-1]
    require(ret == "return" and value[:3] == ("construct", EXECUTOR[:-2], "PagingExecutor")
            and value[6] == ("cast", "PointerCoercion(Unsize, Implicit)",
                             "std::sync::Arc<dyn policies::retry::retry_policy::RetryPolicy>", result(11))
            and value[9:12] == (at(stmt, ".is_idempotent"), result(18), result(20)), "wrong pager snapshot")


def _call(flow, unit):
    b = flow.call(unit["def_path"])
    require(b["def_hash"] == unit["def_hash"], "different page callee")
    return b


def _captures(frame, value, body):
    closure, = [c for c in frame["closures"] if c["def_path"] == value["closure"]]
    run = _Inputs(closure)
    future = run.definition(0)
    require(future["coroutine"] == body["def_hash"], "different page attempt")
    return run.inputs(future["captures"])


def _entry(units, role):
    """The worker inherits the original executor and configuration, including serial None."""
    first, direct, worker, later = units[role]["coroutines"]
    flow = _Inputs(first)
    new = _call(flow, units["pager"])
    require(flow.inputs(new["facts"]["args"]) == [(1, 1), (1, 2, ".config")], "wrong statement for pager")
    executor = _dest(new)
    levels = [(*executor, field) for field in (".consistency", ".serial_consistency")]
    spawn = flow.call("tokio::spawn")
    task = flow.definition(flow.origin(spawn["facts"]["args"][0])[0])
    require(task["coroutine"] == worker["def_hash"], "wrong worker")
    inherited = flow.inputs(task["captures"])
    for frame, child, method in ((first, direct, "query_first_page"), (worker, later, "pages")):
        current = _Inputs(frame)
        route, fields = current.record("policies::load_balancing::RoutingInfo")
        args = current.inputs(_call(current, units[method])["facts"]["args"])
        callback = current.definition(args[4 if frame is first else 2][0])

        def captured(value):
            if frame is first:
                return value
            require(len(value) == 2 and value[0] == 1, "worker replaced an inherited value")
            return inherited[value[1]]

        require(captured(args[0]) == executor and args[3] == (route,)
                and [captured(v) for v in current.inputs(fields[:2])] == levels, "different page routing levels")
        prepared = role == "prepared_pages"
        index = 2 if prepared else 1
        require(captured(current.origin(callback["captures"][index])) == levels[1], "different page serial phase")
        captures = _captures(frame, callback, child)
        body = _Inputs(child)
        if prepared:
            record, fields = body.record("network::connection::ExecuteArgs")
            execute = _call(body, units[EXECUTE])
            require(body.origin(execute["facts"]["args"][1]) == (record,), "wrong page execute arguments")
            inputs = body.inputs(fields[-5:-3])
        else:
            query = _call(body, units[QUERY])
            inputs = body.inputs(query["facts"]["args"][2:4])
        require(all(len(v) == 2 and v[0] == 1 for v in inputs)
                and [captures[v[1]] for v in inputs] == [(3,), (1, index)], "page changed attempt consistency")
    return [direct["def_hash"], later["def_hash"]]


def _per_page(units):
    """Every page restarts from the snapshot. No prior attempt's regular level is reused."""
    remaining, = units["pages"]["coroutines"]
    loop = _Inputs(remaining)
    call = _call(loop, units["fetch_next"])
    require(loop.inputs(call["facts"]["args"]) == [(1, 0), (1, 3), (1, 2), (1, 4)], "worker changed request")
    processed = {}
    for role, route, callback, update in (("query_first_page", 3, 4, "process_first_page"),
                                          ("fetch_next", 1, 2, "process_next_page")):
        frame, = units[role]["coroutines"]
        flow = _Inputs(frame)
        sends = [b for b in flow.blocks if b.get("callee") == NAMES["session_page"]]
        require(len(sends) == 2 and not any(len(k) > 1 for k in flow.writes), "unexpected page update")
        for send in sends:
            args = send["facts"]["args"]
            require(send["def_hash"] == units["session_page"]["def_hash"]
                    and flow.inputs([args[0], args[2], args[4]]) == [(1, 0), (1, route), (1, callback)],
                    "page skipped the executor")
        _call(flow, units[update])
        paths = trace_effects(units[update]["effects"])["paths"]
        writes = {e[1] for p in paths for e in p["events"] if e[0] == "write"}
        require(writes == {at(("arg", 1), "*", field) for field in (".paging_state", ".stable_coordinator")},
                "page result overwrote the next request settings")
        processed[role] = len(paths)
    page, body = units["session_page"]["coroutines"]
    flow = _Inputs(page)
    params, fields = flow.record("client::execution::RequestExecutionParams")
    require(flow.inputs(fields[:3]) == [(1, 0, name) for name in (".is_idempotent", ".consistency", ".serial_consistency")],
            "page did not start at the configured consistency")
    policy = flow.origin(fields[3])
    loan, = [b for b in flow.blocks if b.get("callee") == "std::convert::AsRef::as_ref" and _dest(b) == policy]
    require(flow.inputs(loan["facts"]["args"]) == [(1, 0, ".retry_policy")], "different page policy")
    request, fields = flow.record("client::execution::Request")
    callback = flow.definition(flow.origin(fields[2])[0])
    wrapper = _call(flow, units["wrapper"])
    require(flow.origin(fields[0]) == (params,) and flow.origin(wrapper["facts"]["args"][0]) == (request,)
            and flow.origin(callback["captures"][0]) == (1, 4), "page bypassed the request runner")
    captures = _captures(page, callback, body)
    call = _Inputs(body)
    receiver, inputs = call.inputs(call.call("std::ops::Fn::call")["facts"]["args"])
    regular = call.origin(call.definition(inputs[0])["tuple"][1])
    require(receiver == (1, 0) and captures[0] == (1, 0) and regular == (1, 2) and captures[2] == (3,),
            "page callback lost the attempt level")
    # This applies to the plain runner and each speculative child.
    _, plain, speculative = units["wrapper"]["coroutines"]
    for frame in (plain, speculative):
        flow = _Inputs(frame)
        context, fields = flow.record("client::execution::ExecuteRequestContext")
        fiber = _call(flow, units["fiber"])
        require(flow.definition(flow.origin(fields[0])[0]) == {"type": "std::option::Option", "variant": "None",
                                                               "fields": []}
                and flow.origin(fiber["facts"]["args"][2]) == (context,), "page reused a retry session")
    return processed


def inspect_pages(driver, limits):
    units = _units(driver)
    sources = {k: canonical_digest(v) for k, v in units.items()}
    require(limits["passed"] and limits["binding"]["source_revision"] == driver["source_revision"]
            and all(limits["binding"]["sources"][k] == sources[k] for k in SHARED), "different page limit checks")
    _settings(units["pager"]["effects"])
    return dict(sources=sources, limits=canonical_digest(limits), processed=_per_page(units),
                builders={k: _entry(units, k) for k in ("query_pages", "prepared_pages")})
