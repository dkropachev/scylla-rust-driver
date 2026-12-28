"""Bind the deadline wrapper and the drop route of each unpaged attempt."""

from hashlib import sha256
from pathlib import Path

from cpp_contracts.rust_frontend.effects import at, result, trace_effects
from cpp_contracts.rust_frontend.frame import check_frame
from cpp_contracts.rust_frontend.inventory import internal_call_sites
from cpp_contracts.rust_frontend.refinement import rust_source
from cpp_contracts.rust_frontend.suspension import _await_paths, trace_poll_paths
from cpp_contracts.shared.schema import canonical_digest

from async_paths import FRAME, Path as PollPath, require, yields

ROOT = Path(__file__).resolve().parents[1]
SESSION = "client::session::Session::"
PROFILE = "client::execution_profile::"
REQUEST = "client::execution::Request::<'a, F>::"
CONNECTION = "network::connection::Connection::"
ROLES = {
    "wrapper": REQUEST + "run_request_no_side_effects",
    "fiber": REQUEST + "run_request_speculative_fiber",
    "shared": "<&client::execution::SharedPlan<I> as std::iter::Iterator>::next",
    "select": "client::execution::RequestExecutionParams::<'a>::new_for_session_apis",
    "default": PROFILE + "defaults::request_timeout",
    "builder": PROFILE + "ExecutionProfileBuilder::build",
    "profile": PROFILE + "ExecutionProfileBuilder::request_timeout",
    "access": PROFILE + "ExecutionProfileHandle::access",
    "map": "errors::RequestError::into_execution_error",
    "node": "<client::execution::NodeAttemptTarget<'_> as client::execution::AttemptTarget>::get_connection",
    "lookup": "cluster::node::Node::connection_for_shard",
    **{k: SESSION + k for k in ("query_unpaged", "do_query_unpaged", "execute_unpaged", "query",
                                "execute", "run_request", "get_default_execution_profile_handle")},
    "keyspace_acquire": "network::connection::stream_slots::KeyspaceOrder::acquire",
    **{k: CONNECTION + k for k in ("send_keyspace_request", "send_request", "query_raw_with_consistency", "prepare",
                                   "prepare_raw", "reprepare", "update_tablets_from_response",
                                   "execute_raw_with_consistency")},
}
for kind, name in [("query", "statement::unprepared::Statement::"),
                   ("execute", "statement::prepared::PreparedStatement::")]:
    ROLES[kind + "_profile"] = name + "get_execution_profile_handle"
    ROLES[kind + "_timeout"] = name + "set_request_timeout"

# Restrict the source adapter to reviewed implementations. In particular the
# extractor does not inline the profile fallback, async closures or Elapsed
# handler. Do not accept extra code before or after a matching expression.
REVIEWED = {
    "wrapper": "40400a0a0804e421f05b929c19d5e67223bec6afb7ded4527642bcedb30df1a3",
    "fiber": "4da28f943a137cd24db6a85dc0b680620084f08d4cc7a4a2ea32be33dec43caf",
    "shared": "1c2e8e5e357abb2b93ce795854bed0c7493800682d2c78c40be6ae6f0b45a935",
    "select": "a91a6fd81f067feed091ebb75c4fb0d1c329cce0b09a183ff6016d9186b9674e",
    "default": "672f3c3d56a3741c5311a5a1d715e3a3a353ba968cde0fc21023da8c687504a4",
    "builder": "e8442bcf11011d0317b068e4f5d17121ccc104f4a1d17c221455d4e82980bc09",
    "profile": "40597c8d2701ce59be63a8ddb32c5b9d58b5189724f0f396ccaa885dbdf3dc5e",
    "access": "3c2b803955f85b2497c566803cff17ea13d58d28ef73483f5abd1444fd8b8dab",
    "map": "4e19f96f05d52e25247fa4ebc260b1c266d8e96d0ca4f52481cb366857be5baf",
    "node": "c06f3ac60ccf34109dde523d0c284b90eea7630483d2b7f278a962913ac846be",
    "lookup": "315989d21dd5de66b3fc65ab32e2bbd07df552892c40cc4af4c64ff51ac3911d",
    "query_unpaged": "447aef81c02df29f0710818959937ffb18b46603446fbcaaf0edbaa726e7fd9a",
    "do_query_unpaged": "3b7241d853ace9d039aff3ad501d58c51cf5aa9b50cf50540f25efa8391b3524",
    "execute_unpaged": "6bc8d8e85bb91e38406e6e73bb1694b7e7c951840525b03858f8f9ad08d730ed",
    "query": "87ed1a67c5f113aed595644a255350412991e09e0aefdb38e5090135b324f468",
    "execute": "74a5a7e30fbf0e984d6a90b4880a57e215806b1da8b4b3447c80490d4e8fdc40",
    "run_request": "94d6aba7eb71d01f21031128ca14cbad22f473326577917a1eea5ff9bb401c7c",
    "get_default_execution_profile_handle": "fef65fd073b12b4de2840622cd8f8e6c0cace2bb41e9ec9a45189322f315f952",
    "send_request": "f5f9035e1c80b2b88243c8dccdf5d744e2d3dc6750b2a25f6defd007175ba8ef",
    "query_raw_with_consistency": "bf609edd724fca1f634e559ebd4c0b71ea3410900654b43c05770e949e363d9e",
    "prepare": "b2f83ef9c6b72412c0210fe33ca7f1ed0e09bdc03c705bf8d52193ac520479c9",
    "prepare_raw": "c5281b06dda4990d283a5ba06abf55e77210159b18484bd5deb2857013e6d950",
    "send_keyspace_request": "959f6aad446e998b26242b3c9207d9d27502cc61e5701dbf1136250be0bcaf1b",
    "keyspace_acquire": "6979192b786bd8a577f57c21338712f012c735b72868cd6ca2a97a5d6804c8dd",
    "reprepare": "7bc4f772613be1ed83893e021d59ababbedfcde8e1c8f4ec797ed0df3022b67e",
    "update_tablets_from_response": "025b5b833825eca24a9c9c58f62d2f12a34b457cef267ef486266b5c5495e43e",
    "execute_raw_with_consistency": "1f3b709b4c76ba2be77dc7ec7669f497bc9b252731f0d60fd011a0e8bb082871",
    "query_profile": "60208c74ed3f45f994036dc1fe878feaa5eb6ee3b1200f75f1b5703f61d56c15",
    "query_timeout": "99ecb00dfb9ca95a6c0ad08737acb6cfb85e2ae3be587a4cfa08f20c64237c8a",
    "execute_profile": "60208c74ed3f45f994036dc1fe878feaa5eb6ee3b1200f75f1b5703f61d56c15",
    "execute_timeout": "99ecb00dfb9ca95a6c0ad08737acb6cfb85e2ae3be587a4cfa08f20c64237c8a"
}
TRACE_MACRO = "a08e3fd49c9505cd8787af8f2adcc960fed7489a4235d955839bde77e034cd00"



def _selection(text):
    """The constructor has no scalar effects graph. Match its entire body."""
    body = text.split("{", 1)[1].rsplit("}", 1)[0]
    expected = """
        let is_idempotent = statement_config.is_idempotent;
        let consistency = statement_config .consistency .unwrap_or(execution_profile.consistency);
        let serial_consistency = statement_config .serial_consistency .unwrap_or(execution_profile.serial_consistency);
        let retry_policy = statement_config .retry_policy .as_deref() .unwrap_or(execution_profile.retry_policy.as_ref());
        let load_balancing_policy = statement_config .load_balancing_policy .as_deref()
            .unwrap_or(execution_profile.load_balancing_policy.as_ref());
        let request_timeout = statement_config .request_timeout .or(execution_profile.request_timeout);
        let history_listener = statement_config.history_listener.as_deref();
        let speculative_policy = execution_profile.speculative_execution_policy.as_deref();
        Self {
            is_idempotent, consistency, serial_consistency, retry_policy, load_balancing_policy,
            metrics_and_speculative_policy: Some((metrics, speculative_policy)),
            request_timeout, history_listener, request_kind,
        }
    """
    require(body.split() == expected.split(), "wrong statement or profile fallback")


def _closure(frame, path):
    closure, = [c for c in frame["closures"] if c["def_path"] == path and c["parent_hash"] == frame["def_hash"]]
    return closure


def _elapsed(frame):
    """Track the handler's duration capture through every tracing branch."""
    closure = _closure(frame, frame["def_path"] + "::{closure#2}")
    pending = [(0, {}, ())]
    paths = []
    while pending:
        index, values, prefix = pending.pop()
        block = closure["blocks"][index]
        require(index not in prefix and not block["cleanup"], "divergent elapsed handler")
        path = (*prefix, index)
        facts = block["facts"]
        for op in facts["assignments"]:
            if "clear" in op:
                values.pop(op["clear"], None)
                continue
            dest, = op["dest"]
            expr = op["value"]
            value = None
            if type(expr) is dict:
                if expr == {"copy": [1, 1]}:
                    value = "duration-ref"
                elif "copy" in expr and expr["copy"][1:] == ["*"] and values.get(expr["copy"][0]) == "duration-ref":
                    value = "duration"
                elif "move" in expr and len(expr["move"]) == 1:
                    value = values.pop(expr["move"][0], None)
                elif "fields" in expr:
                    field, = expr["fields"]
                    src, = field["move"]
                    value = (expr["type"], expr["variant"], values.pop(src, None))
            values[dest] = value
        if block["kind"] == "return":
            require(values.get(0) == ("std::result::Result", "Err",
                                      ("errors::RequestError", "RequestTimeout", "duration")),
                    "wrong elapsed payload")
            paths.append(path)
            continue
        if block["kind"] == "call":
            values.pop(facts["dest"][0], None)
            targets = [block["normal"]]
        else:
            require(block["kind"] in ("goto", "switch"), "unexpected elapsed branch")
            targets = block["successors"]
        pending.extend((target, values.copy(), path) for target in targets)
    require(paths, "no elapsed return")
    return dict(handler=closure["def_hash"], paths=paths)


def _select(bundle):
    profile, = [p for p in bundle["profiles"] if p["status"] == "extracted"]
    require(bundle["source_revision"] and bundle["source_dirty"] is False
            and profile["configuration"]["crate_name"] == "scylla", "expected clean ordinary scylla")
    units = {}
    for role, name in ROLES.items():
        unit, = [u for u in profile["units"] if u["source_receipt"]["def_path"] == name]
        begin, end = (unit["source"][key] for key in ("begin", "end"))
        path = (ROOT / begin["file"]).resolve()
        require(path.is_relative_to(ROOT / "scylla/src") and begin["file"] == end["file"],
                "not a driver definition")
        data = path.read_bytes().replace(b"\r\n", b"\n")[begin["offset"]:end["offset"]]
        if role == "select":
            _selection(data.decode())
        require(sha256(data).hexdigest() == unit["freshness"]["source_fingerprint"] == REVIEWED[role],
                "unsupported source for " + role)
        units[role] = unit
    text = (ROOT / "scylla/src/observability/driver_tracing.rs").read_text()
    _, body = text.split("macro_rules! await_in_span {")
    macro, _ = body.split("pub(crate) use await_in_span;")
    require(sha256(macro.encode()).hexdigest() == TRACE_MACRO, "unsupported tracing poll")
    return units


def _paths(frame):
    report = trace_poll_paths(frame)
    require(report["status"] == "observed" and report["paths"], "missing MIR paths")
    return report["paths"]


def _wrapper(path, frame, runner):
    """Follow the duration, child, Pin, Context, result, history and return."""
    params = at(FRAME, 0, "*", ".params")
    closure = frame["def_path"] + "::{closure#"
    history = path.core("option::Option::<T>::map", at(params, ".history_listener"),
                        ("closure", closure + "0}"))
    future = ("coroutine", runner["def_hash"], ("ref", at(FRAME, 0, "*")),
              at(FRAME, 1), ("ref", history))
    field = at(params, ".request_timeout")
    option = path.branch(field, "Some", "None")
    wrapped, direct = yields(frame)
    if option == "Some":
        duration = at(field, "Some", 0)
        future = path.call("tokio", "tokio::time::timeout", duration, future)
    value = path.poll(future, wrapped if option == "Some" else direct)
    if value is None:
        return option, "pending"
    if option == "Some":
        handler = ("closure", closure + "2}", ("ref", at(FRAME, 0)), ("ref", duration))
        value = path.core("result::Result::<T, E>::unwrap_or_else", value, handler)
    route = "no-history"
    if path.branch(history, "Some", "None") == "Some":
        pair = at(history, "Some", 0)
        route = path.branch(value, "Ok", "Err")
        method = "success" if route == "Ok" else "error"
        error = [] if route == "Ok" else [("ref", at(value, "Err", 0))]
        path.call("scylla", "observability::history::HistoryListener::log_request_" + method,
                  ("ref", at(pair, 0, "*")), at(pair, 1), *error)
    path.finish(("return", value))
    return option, route


def _session(units):
    """Trace the selected profile into both arms of await_in_span!."""
    evidence = {}
    for role, child in (("query_unpaged", "do_query_unpaged"), ("do_query_unpaged", "query"),
                        ("execute_unpaged", "execute"), ("query", "run_request"),
                        ("execute", "run_request"), ("run_request", "wrapper")):
        bodies = units[role]["source_receipt"]["coroutines"]
        if role in ("query_unpaged", "execute_unpaged"):
            # The public duration guard owns the admitted operation. Bind
            # that exact child before checking the inner runner timeout.
            outer, frame = sorted(bodies, key=lambda f: len(f["def_path"]))
            for row in _paths(outer):
                first = row["events"][0]
                require(first[:3] == ("call", "scylla", "client::limits::ExecutionLimits::run")
                        and first[4][:2] == ("coroutine", frame["def_hash"]), "outer timeout bypass")
        else:
            frame = min(bodies, key=lambda f: len(f["def_path"]))
        if child == "run_request":
            fallback = frame["def_path"] + ("::{closure#0}" if role == "query" else "::{closure#1}")
            route, = trace_effects(_closure(frame, fallback)["effects"])["paths"]
            require(route["events"] == (
                ("call", "scylla", ROLES["get_default_execution_profile_handle"], ("ref", at(FRAME, 0, "*"))),
                ("return", ("ref", at(result(0), "*")))), "different profile fallback")
        routes = []
        for path in _paths(frame):
            events = path["events"]
            calls = [(i, e) for i, e in enumerate(events) if e[:3] == ("call", "scylla", ROLES[child])]
            if not calls:
                require(role in ("query_unpaged", "execute_unpaged", "execute")
                        and events[-1][0] == "return", "unexpected unpaged bypass")
                continue  # admission, serialization or partition-key failure
            (index, call), = calls
            if child in ("query", "execute"):
                require(call[-1] == ("construct", "client::execution::RequestPaging", "Unpaged"),
                        "wrong paging mode")
            if child == "run_request":
                i, = [i for i, e in enumerate(events) if e[:3] == ("call", "scylla", ROLES[role + "_profile"])]
                statement, session = at(FRAME, 2, "*"), at(FRAME, 0, "*")
                require(events[i][3:] == (("ref", statement),)
                        and events[i + 1] == ("call", "core", "std::option::Option::<T>::unwrap_or_else",
                                              result(i), ("closure", fallback, ("ref", session)))
                        and events[i + 2] == ("call", "scylla", ROLES["access"], ("ref", at(result(i+1), "*")))
                        and events[i + 4] == ("call", "core", "std::ops::Deref::deref", ("ref", result(i+2)))
                        and events[i + 5] == ("call", "scylla", ROLES["select"],
                                              ("ref", at(statement, ".config")), ("ref", at(result(i+4), "*")),
                                              ("ref", at(session, ".metrics")), at(FRAME, 6))
                        and call[-1][0] == "ref" and call[-1][1][:4] == (
                            "construct", "client::execution::Request", "Request", result(i+5)),
                        "different request parameters")
            if child == "wrapper":
                require(call[3:] == (("ref", at(FRAME, 3, "*")), ("mut", result(1)))
                        and events[index + 1] == ("call", "core", "std::future::IntoFuture::into_future", result(index)),
                        "session does not await this request")
            routes.append(canonical_digest(path))
        require(routes and internal_call_sites(units[role], units[child]), "missing session path")
        evidence[role] = routes
    return evidence


# From the fiber's QueryFut through each possible wire operation. None of
# these intermediates owns a detached task. Follow the *first* normal drop
# from each state before destruction of other locals.
NESTED = {
    "fiber": ("tracing::Span", "impl futures::Future", "QueryFut", "std::pin::PinMacroHelper<QueryFut>"),
    "query": ("::query_raw_with_consistency()", "::prepare()", "::execute_raw_with_consistency()"),
    "execute": ("::execute_raw_with_consistency()",),
    "query_raw_with_consistency": ("Connection::send_request<",),
    "prepare": ("Connection::prepare_raw()",), "reprepare": ("Connection::prepare_raw()",),
    "prepare_raw": ("Connection::send_keyspace_request<",),
    "send_keyspace_request": ("KeyspaceOrder::acquire()", "::reserve()", "stream_slots::ResponseFuture<"),
    "keyspace_acquire": ("Semaphore::acquire_many_owned()",),
    "execute_raw_with_consistency": ("RouterHandle::send_request()", "::update_tablets_from_response()",
                                     "::reprepare<"),
    "send_request": ("RouterHandle::send_request()",),
}


def _drops(frame, role):
    report = _await_paths(frame, direct_drop=False)
    require(report["status"] == "linked", "unlinked await in " + role)
    blocks = frame["drop_blocks"]
    drops = []
    for row, state, expected in zip(report["states"], frame["dispatch"]["states"], NESTED[role], strict=True):
        pin, variant = row["pin"], state["variant"]
        block = blocks[state["drop_entry"]]
        seen = set()
        while block["kind"] == "goto":
            require(block["block"] not in seen and not block["cleanup"], "divergent cancellation")
            seen.add(block["block"])
            target, = block["successors"]
            block = blocks[target]
        if role == "fiber" and variant == 3:
            # No attempt is in flight at a checkpoint. Charge borrows the
            # counter and needs no drop. The first owner is the target span,
            # addressed through a shared field of another suspension.
            field = block["field"]
            require(not pin["needs_drop"] and pin["type"] == "utils::poll_budget::Charge<'_>"
                    and pin["variant"] == variant and block["kind"] == "drop" and not block["cleanup"]
                    and block["drop_type"] == expected
                    and block["ownership"]["term"]["drop"] == [1, block["variant"], field]
                    and frame["layout"]["variants"][block["variant"]][field]
                    in frame["layout"]["variants"][variant],
                    "wrong cancellation at checkpoint")
            drops.append((variant, block["block"], block["drop_type"]))
            continue
        require(block["kind"] == "drop" and not block["cleanup"] and block["variant"] == variant == pin["variant"]
                and expected in block["drop_type"]
                and block["ownership"]["term"]["drop"] == [1, variant, block["field"]],
                "missing child drop in " + role)
        if role == "fiber" and variant == 6:
            # Tracing polls a borrowed pin. The owned QueryFut is the
            # PinMacroHelper local next to the non-owning PollFn.
            require(not pin["needs_drop"] and "PollFn" in pin["type"], "unexpected tracing owner")
        else:
            require(pin["needs_drop"] and block["field"] == pin["field"] and block["drop_type"] == pin["type"],
                    "wrong cancellation field")
        drops.append((variant, block["block"], block["drop_type"]))
    return drops


def inspect_timeout(bundle):
    units = _select(bundle)
    frames = dict(zip(("wrapper", "runner", "generator"),
                      sorted(units["wrapper"]["source_receipt"]["coroutines"], key=lambda f: len(f["def_path"])),
                      strict=True))
    sources = {name: rust_source(bundle, unit) for name, unit in units.items()}
    routes = {}
    for path in _paths(frames["wrapper"]):
        mode, branch = _wrapper(PollPath(path), frames["wrapper"], frames["runner"])
        routes.setdefault(mode, {})[branch] = dict(blocks=path["blocks"], digest=canonical_digest(path))
    require(routes.keys() == {"Some", "None"} and
            all(cases.keys() == {"pending", "no-history", "Err", "Ok"} for cases in routes.values()),
            "incomplete deadline paths")
    awaits = {}
    for role, frame in frames.items():
        sources["frame." + role] = rust_source(bundle, units["wrapper"], frame)
        checked = check_frame(frame)
        require(checked["status"] == "checked", checked.get("reason"))
        awaits[role] = [row["lowered_type"] for row in checked["awaits"].values()]
    timed, plain = awaits["wrapper"]
    spec, single = awaits["runner"]
    generated, = awaits["generator"]
    require(timed == "tokio::time::Timeout<" + plain + ">" and "async block@" in plain
            and "policies::speculative_execution::execute<" in spec
            and all("::run_request_speculative_fiber<" in name for name in (single, generated)),
            "unexpected wrapped runner or speculative children")
    drops = {role: _drops(max(units[role]["source_receipt"]["coroutines"], key=lambda f: len(f["def_path"])), role)
             for role in NESTED}
    return units, frames, sources, dict(routes=routes, awaits=awaits, drops=drops, session=_session(units),
                                      elapsed=_elapsed(frames["wrapper"]))
