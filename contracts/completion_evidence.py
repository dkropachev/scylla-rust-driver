"""Reduce ordinary public request MIR to typed exits and finite await sequences."""

from functools import lru_cache
from itertools import product

from cpp_contracts.rust_frontend.effects import at, result, trace_effects
from cpp_contracts.rust_frontend.refinement import rust_source
from cpp_contracts.rust_frontend.suspension import _await_paths, trace_poll_paths
from cpp_contracts.shared.schema import canonical_digest

from async_paths import FRAME, RESULT, require, yields
from execution_limits import ENTRIES, NAMES, SUPPORTED, _entry
from poll_work import BODIES, REVIEW, _backedges, _graph, _reachable, _segments, _select
from timeout_evidence import REVIEWED, ROLES, ROOT, SESSION


CACHE = "client::caching_session::CachingSession::<S>::"
CACHED = ("execute_unpaged", "execute_iter", "execute_single_page", "batch",
          "prepare_batch", "add_prepared_statement")
OTHER = ("get_tracing_info", "await_schema_agreement", "check_schema_agreement", "refresh_metadata")
PUBLIC = (*ENTRIES, *OTHER, *("cache_" + k for k in CACHED))
RESPONSE = "response::request_response::NonErrorQueryResponse::"

# The limits and poll checks own the timer, runner, wire loops and schema
# retry loop. Use the same definitions at their public call sites.
METHODS = {
    "admit": "client::in_flight::InFlightRequests::try_enter",
    **{k: SESSION + k for k in (*OTHER, "enter_request", "unpaged_prepared_result", "do_query_iter",
                                "do_query_single_page", "do_query_iter_without_values", "prepare_nongeneric",
                                "prepare_on_all", "try_getting_tracing_info")},
    **{"cache_" + k: CACHE + k for k in (*CACHED, "add_prepared_statement_owned", "publish")},
    **{k: NAMES[k] for k in (*ENTRIES, "query_pages", "prepared_pages", "wire_batch")},
    **{k: ROLES[k] for k in ("query", "do_query_unpaged", "execute", "run_request", "wrapper", "fiber",
                             "prepare_raw", "execute_raw_with_consistency", "query_raw_with_consistency",
                             "send_request", "send_keyspace_request", "keyspace_acquire")},
    **{k: BODIES[k] for k in ("session_page", "outer", "batch_body", "router", "spec",
                               "handle_response_side_effects", "handle_set_keyspace_response",
                               "handle_auto_await_schema_agreement", "do_use_keyspace", "do_refresh_metadata",
                               "cluster_keyspace", "cluster_refresh", "await_schema_agreement_with_required_node",
                               "check_schema_agreement_with_required_node", "retry_schema_agreement",
                               "read_node_schema_version", "fetch_connection_schema_version", "internal_query")},
    "wire_prepare": ROLES["prepare"],
    "bind": "statement::prepared::PreparedStatement::serialize_values",
    "convert": RESPONSE + "into_query_result_and_paging_state",
    "batch_result": RESPONSE + "into_query_result",
    "page": "client::pager::PagingExecutor::query_first_page",
    "process": "client::pager::PagingExecutor::process_first_page",
    "pager_result": "client::pager::QueryPager::new_from_first_page",
}
# Reviewed source spans constrain macros, closures, collection operations
# and synchronous callees whose bodies the effects interpreter cannot inline.
REVIEWED_BODIES = {
    **REVIEWED, **REVIEW, **SUPPORTED, "wire_prepare": REVIEWED["prepare"],
    "admit": "2d4501f52d92f8a911f04a82cbfe9b48feda878aa46bf1b19e8a2c9cb0e5cb40",
    "get_tracing_info": "36324d20d6f539f55c26cd52faa198f9b6e63d2f9f502057ec7bff82e4a0b85f",
    "await_schema_agreement": "a2111f1c10210119d5fbdaf06425622ab96ca7cd14c455e53e410aa1cb8d2142",
    "check_schema_agreement": "3fae414435bd98ea7efab19fcb8498f7f7976268594bfc02f0a8dad5720f59b6",
    "refresh_metadata": "32eab58f66f9dc4d06094274a898f487d6cfa62f9ebda316e1a65dc411919e52",
    "enter_request": "727b2b8339324cfe00a42943b923f6871cb0b1926f1cbbc57be39f5be4d85c45",
    "unpaged_prepared_result": "bceb0c518c9e13d862a01270219a76d470cd4b214e6cd87090f1d6d040e33c21",
    "do_query_iter": "055650f448eaa31d6e50e5deb6e2546f746be6c8eaaf636463216c253463c7da",
    "do_query_single_page": "15b63c06651b562c25d63b15ac3d445662e572896419a87d6e78f13535b79879",
    "do_query_iter_without_values": "b6a50c00a24ae6c7ccb57cec0a646042d0bb3de96e6e6a8b237fed6e8917322c",
    "prepare_nongeneric": "f73c1d4c13697612af83e1c51fd0463114a2928d1bb5125b69295e21ce5017b9",
    "prepare_on_all": "3c58076b5aa52475b7b7a9c2ec68c84992cb04a1f09d30876654b7e187b8fca2",
    "try_getting_tracing_info": "bc2f83e0134983f19f800cb99ad9a18870d4c22f492dc31a6a0b17617bbe0fd0",
    "cache_execute_unpaged": "5de5ca9b700b1dc12929d12107eb42e875f0146179fad9c9c59a60b9df0fed38",
    "cache_execute_iter": "a49c9f8a97885956ba5409ff5af86a3af015c5dfaad36cb3fabffbfcde28331c",
    "cache_execute_single_page": "544f7fbe56e649bc4a411cc3cabecb68aa3b4daa72ba15b3ccd43761f42bca4c",
    "cache_batch": "ddfe3e93aae60bb67c0dd57c2a103d0f28e483168d05322b6890029b114da1e1",
    "cache_prepare_batch": "d172baf5762a566ee3cd552f70bf92b5980f43c7457e159c78ae7e44021b6467",
    "cache_add_prepared_statement": "4a77db4f2b462bc61e4073778d6c8d04c08894d7259fb851945e291ddb51e55e",
    "cache_add_prepared_statement_owned": "31c88fcb1ea768d7eb4dd24c93c15be411ad76bed606351a0840ce496873f882",
    "cache_publish": "0d9d8b2c0cc26d011b8859220065599fe715bd82ff6a3f35c17ef927e357d7c7",
    "bind": "dc42eaf928d3ce7675fd7564cb8baa548002a2a857ba950b1580537d946603e0",
    "convert": "5b0b36391aab724f8d8c7c73026ba6b33a2772b2defafb8270b22961645768c7",
    "batch_result": "32ed8e15c31379217210c91f59fe7225d8955b3fcf9c23ee73af67348ac9a748",
    "page": "f4a991ba57e732501e95581663f3f190e5f20a96969e2b3cc9bf65376bd1fee7",
    "process": "8bebcca5a6b8b71e64bec6342ac4118167b9369573bd61a2d94088fb1a578274",
    "pager_result": "82a8c04459c6797948098aba7cfaeb79ce6ee8b2f45d0ce4f9f327145e13259b",
}


# Successful paths projected to operations, before expanding the children.
# A residual can terminate a sequence early. Check join members separately.
FLOWS = {
    "query_unpaged": ("enter_request do_query_unpaged",),
    "query_single_page": ("enter_request do_query_single_page",),
    "query_iter": ("enter_request do_query_iter",),
    "execute_unpaged": ("enter_request bind execute unpaged_prepared_result",),
    "execute_bound_unpaged": ("enter_request execute unpaged_prepared_result",),
    "execute_single_page": ("enter_request bind execute",),
    "execute_bound_single_page": ("enter_request execute",),
    "execute_iter": ("enter_request bind prepared_pages",),
    "execute_bound_iter": ("enter_request prepared_pages",),
    "batch": ("batch_body outer",),
    "batch_body": ("enter_request run_request batch_result", "enter_request run_request mock"),
    "prepare": ("enter_request prepare_nongeneric",),
    "prepare_batch": ("enter_request try_join_all",),
    "prepare_batch.item": ("", "prepare_nongeneric"),
    "use_keyspace": ("enter_request do_use_keyspace",),
    "do_query_unpaged": ("query finished",),
    "do_query_single_page": ("query",),
    "query": ("run_request convert",),
    "execute": ("run_request convert",),
    "query.item": ("query_raw_with_consistency", "wire_prepare bind execute_raw_with_consistency"),
    "execute.item": ("execute_raw_with_consistency",),
    "batch_body.item": ("wire_batch",),
    "do_query_iter": ("do_query_iter_without_values", "prepare_nongeneric bind prepared_pages"),
    "do_query_iter_without_values": ("query_pages",),
    "query_pages": ("page pager_result",),
    "prepared_pages": ("page pager_result",),
    "query_pages.item": ("query_raw_with_consistency",),
    "prepared_pages.item": ("execute_raw_with_consistency",),
    "page": ("session_page mock", "session_page process"),
    "session_page": ("wrapper",),
    "pager_result": ("", "handle_set_keyspace_response mock", "handle_auto_await_schema_agreement mock"),
    "run_request": ("wrapper", "wrapper handle_response_side_effects"),
    "handle_response_side_effects": ("handle_set_keyspace_response handle_auto_await_schema_agreement",),
    "handle_set_keyspace_response": ("", "do_use_keyspace"),
    "handle_auto_await_schema_agreement": ("", "await_schema_agreement_with_required_node",
                                           "await_schema_agreement_with_required_node do_refresh_metadata"),
    "do_use_keyspace": ("cluster_keyspace",),
    "do_refresh_metadata": ("cluster_refresh",),
    "await_schema_agreement_with_required_node": ("retry_schema_agreement timeout",),
    "check_schema_agreement_with_required_node": ("join_all",),
    "check_schema_agreement_with_required_node.item": ("read_node_schema_version",),
    "read_node_schema_version": ("", "fetch_connection_schema_version"),
    "fetch_connection_schema_version": ("internal_query",),
    "prepare_nongeneric": ("prepare_on_all", "prepare_on_all prepare_on_all"),
    "prepare_on_all": ("join_all",),
    "prepare_on_all.item": ("prepare_raw",),
    "get_tracing_info": ("enter_request try_getting_tracing_info",),
    "try_getting_tracing_info": ("do_query_unpaged do_query_unpaged",),
    "refresh_metadata": ("enter_request do_refresh_metadata",),
    "await_schema_agreement": ("enter_request await_schema_agreement_with_required_node",),
    "check_schema_agreement": ("enter_request check_schema_agreement_with_required_node",),
    "cache_add_prepared_statement": ("cache_add_prepared_statement_owned",),
    "cache_add_prepared_statement_owned": ("", "prepare cache_publish"),
    "cache_execute_unpaged": ("cache_add_prepared_statement_owned execute_unpaged",),
    "cache_execute_single_page": ("cache_add_prepared_statement_owned execute_single_page",),
    "cache_execute_iter": ("cache_add_prepared_statement_owned execute_iter",),
    "cache_batch": ("batch", "cache_prepare_batch batch"),
    "cache_prepare_batch": ("try_join_all",),
    "cache_prepare_batch.item": ("", "cache_add_prepared_statement"),
}
RECURS = {
    "prepare_on_all": ("std::iter::Iterator::next", "joined replies"),
    "read_node_schema_version": ("std::iter::Iterator::next", "snapshot connections"),
    "get_tracing_info": ("std::iter::Iterator::next", "trace fetch range"),
}


def _exits(frame, role):
    """Check the lowered graph too, including each resumed and drop entry."""
    links = _await_paths(frame, direct_drop=False)
    require(links["status"] == "linked", f"unlinked poll in {role}")
    blocks = frame["poll_blocks"]
    graph = _graph(blocks, resume=True)
    ready, pending = set(), set()
    for i in graph:
        b = blocks[i]
        if b["kind"] == "return":
            if b["result_variant"] == "Ready":
                require(b["saved_variant"] == 1 and not b["successors"], f"wrong Ready in {role}")
                ready.add(i)
            else:
                pending.add(i)
    require(ready and pending == {s["pending_return"] for s in links["states"]},
            f"missing Ready or wrong Pending in {role}")
    for case in blocks[0]["cases"]:
        if case["value"] not in (1, 2):
            require(_reachable(graph, case["target"]) & ready, f"no return after resume in {role}")
    back = _backedges(graph)
    measure = None
    if role in RECURS:
        target, measure = RECURS[role]
        require(len(back) == 1 and blocks[back[0][1]].get("callee") == target, f"changed recurrence in {role}")
    else:
        require(not back, f"unranked cycle in {role}")
    drop = _graph(frame["drop_blocks"])
    require(any(frame["drop_blocks"][i]["kind"] == "return" for i in drop), "missing cancellation return")
    return dict(ready=sorted(ready), pending=sorted(pending), rank=measure, cuts=back,
                segment=_segments(graph, back), drop=_segments(drop), links=canonical_digest(links))


def _classify(events, role):
    label, value = events[-1]
    if label == "suspend":
        return "pending"
    require(label == "return", "unknown public exit")
    if value[:2] == ("construct", RESULT):
        require(value[2] in ("Ok", "Err"), "unknown Result tag")
        return value[2]
    if value[0] == "result":
        origin = events[value[1]]
        if origin[:3] == ("call", "core", "std::ops::FromResidual::from_residual"):
            require(any(e[0] == "branch" and e[2] == "Break" and origin[3] == at(e[1], "Break", 0)
                        for e in events), "wrong propagated error")
            return "Err"
        require(origin[0] == "call" and origin[2] in {
            METHODS["unpaged_prepared_result"], "std::result::Result::<T, E>::map_err",
            "std::result::Result::<T, E>::and_then"}, "unknown conversion")
        return "mapped"
    if value[0] == "tuple" and role == "check_schema_agreement_with_required_node.item":
        value = value[2]  # (host_id, read result) in the schema join
    require(any(e[0] == "branch" and e[2] == "Ready" and value == at(e[1], "Ready", 0)
                for e in events), "not the polled result")
    return "forwarded"


def _calls(events, index):
    calls = []
    for i, e in enumerate(events):
        if e[0] != "call":
            continue
        target = e[2]
        if target in index:
            calls.append(index[target])
        elif target.endswith("::mock_empty"):
            calls.append("mock")
        elif target.endswith("::finished"):
            calls.append("finished")
        elif target in ("futures::future::join_all", "futures::future::try_join_all",
                        "tokio::time::timeout", "tokio::time::sleep"):
            calls.append(target.rsplit("::", 1)[1])
        if target == METHODS["enter_request"]:
            require(i == 0 and e[3:] == (("ref", at(FRAME, 0, "*")),)
                    and events[1] == ("call", "core", "std::ops::Try::branch", result(0))
                    and events[2][:2] == ("branch", result(1)), "admission does not guard the request")
    return tuple(calls)


def _awaited(events, index, selected, role):
    """Match each IntoFuture and poll back to this path's child constructor."""
    children = [result(i) for i, e in enumerate(events) if e[0] == "call"
                and e[2] in index and selected[index[e[2]]]["is_async"]]
    consumed = []

    def origin(value):
        require(value[0] == "result" and events[value[1]][0] == "call", "not a constructed child")
        return events[value[1]]

    for i, e in enumerate(events):
        if e[:3] != ("call", "core", "std::future::IntoFuture::into_future"):
            continue
        require(events[i+1:i+4] == (
            ("call", "core", "std::pin::Pin::<Ptr>::new_unchecked", ("mut", result(i))),
            ("call", "core", "std::future::get_context", ("arg", 2)),
            ("call", "core", "futures::Future::poll", result(i+1), ("mut", at(result(i+2), "*"))),
        ) and events[i+4][:2] == ("branch", result(i+3)) and events[i+4][2] in ("Ready", "Pending"),
                f"wrong child poll in {role}")
        child = e[3]
        call = origin(child)
        if call[2] == "std::future::poll_fn":
            closure = call[3]
            if role == "try_getting_tracing_info":
                pair = closure[-1]
                require(pair[0] == "mut" and pair[1][0] == "tuple" and len(pair[1]) == 3, "wrong trace join")
                for member in pair[1][1:]:
                    done = origin(member)
                    require(done[2] == "tokio::macros::support::maybe_done", "wrong joined future")
                    consumed.append(done[3])
                continue
            pin = origin(closure[-1])
            require(pin[2] == "std::pin::pin_new_unchecked_in_helper" and pin[3][0] == "mut"
                    and pin[3][1][:3] == ("construct", "std::pin::PinMacroHelper", "PinMacroHelper"),
                    "different pinned tracing child")
            child = pin[3][1][3]
        elif call[2] in ("std::boxed::Box::<T>::pin", "tokio::time::timeout"):
            child = call[-1]
        elif call[2] in ("futures::future::join_all", "futures::future::try_join_all"):
            mapping = origin(call[3])
            require(mapping[2] == "std::iter::Iterator::map" and mapping[-1][0] == "closure",
                    "join was not built from mapped children")
            continue
        elif call[2] == "tokio::time::sleep" and role == "get_tracing_info":
            continue
        elif role == "batch" and call[2] == METHODS["outer"]:
            consumed.append(call[4])
        consumed.append(child)
    require(consumed == children, f"unawaited or substituted child in {role}")


def _paths(role, frame, selected):
    observation = _exits(frame, role)
    index = {v: k for k, v in METHODS.items()}
    for b in frame["blocks"]:
        if b.get("callee") in index:
            require(b["def_hash"] == selected[index[b["callee"]]]["def_hash"], "different compiler target")
    trace = trace_poll_paths(frame)
    require(trace["status"] == "observed", f"opaque {role} poll")
    expected = {tuple(s.split()) for s in FLOWS[role]}
    ready, pending, exits, repeats = set(), set(), {}, []
    for row in trace["paths"]:
        events = row["events"]
        _awaited(events, index, selected, role)
        calls = _calls(events, index)
        if "restart" in row:
            require(role in RECURS, f"unexpected backedge in {role}")
            if role == "get_tracing_info":
                require(calls == ("enter_request", "try_getting_tracing_info", "sleep"), "missing trace delay")
            repeats.append(canonical_digest(row))
            continue
        outcome = _classify(events, role)
        if outcome == "pending":
            pending.add(events[-1][1])
            continue
        require(any(s[:len(calls)] == calls for s in expected), f"unexpected {role} route {calls}")
        exits.setdefault(outcome, []).append(dict(calls=calls, blocks=row["blocks"], trace=canonical_digest(row)))
        if outcome != "Err":
            ready.add(calls)
    require(ready == expected and pending == set(yields(frame)) and bool(repeats) == (role in RECURS),
            f"missing {role} return or await {expected ^ ready}")
    if any(s and s[0] == "enter_request" for s in expected):
        require(any(row["calls"] == ("enter_request",) for row in exits.get("Err", [])),
                f"missing admission rejection in {role}")
    return dict(observation, exits=exits, repeats=repeats, calls=sorted(ready))


def _frame(role, unit):
    name = role.split(".")[0]
    frames = sorted(unit["coroutines"], key=lambda f: len(f["def_path"]))
    if name in ENTRIES and name != "batch":
        frames = frames[1:]  # _entry checked the owner and exact public duration wrapper
    if role.endswith(".item"):
        # The first page and background pages have distinct closures. The
        # first page closure is outside the spawned task's coroutine.
        return frames[2] if name in ("query_pages", "prepared_pages") else frames[1]
    return frames[0]


def _admission(units):
    def paths(role):
        trace = trace_effects(units[role]["effects"])
        require(trace["status"] == "observed", "opaque admission")
        return {row["events"] for row in trace["paths"]}

    require(paths("enter_request") == {(
        ("call", "core", "std::ops::Deref::deref", ("ref", at(FRAME, "*", ".in_flight"))),
        ("call", "scylla", METHODS["admit"], ("ref", at(result(0), "*"))),
        ("call", "core", "std::option::Option::<T>::ok_or", result(1),
         ("construct", "errors::SessionShutDownError", "SessionShutDownError")),
        ("return", result(2)),
    )}, "wrong admission failure")
    owner = ("ref", at(FRAME, "*", ".tracker"))
    tracker = "tokio_util::task::TaskTracker::"
    check = ("call", "tokio_util", tracker + "is_closed", owner)
    prefix = (check, ("branch", result(0), False), ("call", "tokio_util", tracker + "token", owner), check)
    option = ("construct", "std::option::Option")
    none = ("return", (*option, "None"))
    guard = ("construct", "client::in_flight::InFlightGuard", "InFlightGuard", result(2))
    require(paths("admit") == {
        (check, ("branch", result(0), True), none),
        (*prefix, ("branch", result(3), True), ("drop", result(2)), none),
        (*prefix, ("branch", result(3), False), ("return", (*option, "Some", guard))),
    }, "changed shutdown race")


def _results(bundle):
    """Reconcile the public surface and Result types with the API inventory."""
    selected = {}
    for line in (ROOT / "contracts/public_selectors.tsv").read_text().splitlines():
        family, owner, methods, shape = line.split("\t")
        if family not in ("Session", "CachingSession") or not shape.startswith("async "):
            continue
        for method in methods.split():
            name = method.split("!")[0]
            if name not in ("connect", "shutdown", "shutdown_forced", "shutdown_timeout"):
                selected[owner.removeprefix("scylla::") + "::" + name] = shape.removeprefix("async ")
    require({METHODS[k] for k in PUBLIC} == selected.keys(), "missing public request method")
    entries = {}
    for unit in bundle["profiles"][0]["units"]:
        path = unit["source_receipt"]["def_path"]
        if path in selected:
            require(unit["result_type"]["source_type"] == selected[path]
                    and "std::result::Result<" in selected[path], "different public result")
            entries[path] = selected[path]
    require(entries == selected, "unselected public method")
    return {k: entries[METHODS[k]] for k in PUBLIC}


def _expand(paths):
    """Inline the finite caller-side sequences. Keep one arbitrary join
    member and the two trace siblings. An error may cut any prefix short.
    The wrapper is a boundary, so its speculative children stay inside it.
    """
    @lru_cache(None)
    def expand(name):
        if name not in paths:
            return ((name,),)
        result_paths = set()
        for calls in paths[name]["calls"]:
            parts = [expand(name + ".item" if c in ("join_all", "try_join_all") else c) for c in calls]
            for combination in product(*parts):
                result_paths.add(tuple(item for part in combination for item in part))
        return tuple(sorted(result_paths))

    return {name: expand(name) for name in PUBLIC}


def inspect_completion(bundle, inventory):
    require(bundle["source_revision"] and bundle["source_revision"] == inventory["source_revision"]
            and bundle["source_dirty"] is False and inventory["source_dirty"] is False
            and bundle["profiles"][0]["id"] == "rust-dev", "expected clean ordinary build")
    units = _select(inventory, METHODS, REVIEWED_BODIES)
    definitions = {u["source_receipt"]["def_path"]: u for u in inventory["profiles"][0]["definitions"]}
    sources = {name: rust_source(inventory, definitions[path]) for name, path in METHODS.items()}
    results = _results(bundle)
    _admission(units)
    outer = {k: _entry(units[k], err) for k, err in ENTRIES.items()}
    paths = {}
    for role in FLOWS:
        frame = _frame(role, units[role.split(".")[0]])
        paths[role] = _paths(role, frame, units)
    synchronous = {name: _segments(_graph(units[name]["effects"]["blocks"]))
                   for name in ("bind", "convert", "batch_result", "process", "cache_publish")}
    return sources, dict(results=results, outer=outer, frames=paths, synchronous=synchronous,
                         routes=_expand(paths))
