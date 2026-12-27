"""Track builder settings through one ArcSwap load into every session request."""

from hashlib import sha256

from cpp_contracts.rust_frontend.effects import at, result
from cpp_contracts.shared.schema import canonical_digest

import attempt_consistency as attempts
import page_consistency as pages
from async_paths import FRAME, RESULT, require
from attempt_consistency import OPTION, PREPARED, STATEMENTS, _Inputs, _dest
from execution_limits import NAMES, SUPPORTED
from poll_work import _select
from speculation_refinement import _events
from timeout_evidence import PROFILE, ROLES, ROOT, SESSION, _paths, _selection

CONFIG = "client::session::SessionConfig::"
BUILDER = "client::session_builder::GenericSessionBuilder::"
FIELDS = ("request_timeout", "consistency", "serial_consistency", "load_balancing_policy",
          "retry_policy", "speculative_execution_policy")
DEFAULTS = ("Some(Duration::from_secs(30))", "Consistency::LocalQuorum",
            "Some(SerialConsistency::LocalSerial)", "Arc::new(load_balancing::DefaultPolicy::default())",
            "Arc::new(DefaultRetryPolicy::new())", "None")
ARG = ("arg", 2)
RECEIVER = at(FRAME, "*")
CORE = ("call", "core")
DEREF = (*CORE, "std::ops::Deref::deref")


class Definitions:
    """Exact source expressions for bodies without supported scalar effects."""

    def __init__(self, inventory, metrics):
        profile = inventory["profiles"][0]
        configuration = profile["configuration"]
        features = ["default", "metrics"] if metrics else ["default"]
        require(inventory["source_revision"] and inventory["source_dirty"] is False
                and profile["id"] == ("rust-dev-metrics" if metrics else "rust-dev") and profile["status"] == "extracted"
                and configuration["crate_name"] == "scylla" and configuration["features"] == features,
                "expected clean ordinary scylla build with " + str(features))
        self.units = {u["source_receipt"]["def_path"]: u for u in profile["definitions"]}
        self.digests = {}

    def source(self, path):
        unit = self.units[path]
        start, end = [unit["source"][key] for key in ("begin", "end")]
        file = (ROOT / start["file"]).resolve()
        require(file.is_relative_to(ROOT / "scylla/src") and start["file"] == end["file"], "wrong definition")
        data = file.read_bytes().replace(b"\r\n", b"\n")[start["offset"]:end["offset"]]
        require(sha256(data).hexdigest() == unit["freshness"]["source_fingerprint"], "stale " + path)
        self.digests[path] = unit["receipt_sha256"]
        return data.decode()

    def body(self, path, expected):
        # Only used for complete, comment- and literal-free expressions.
        source = self.source(path)
        body = source.split("{", 1)[1].rsplit("}", 1)[0]
        require("".join(body.split()) == "".join(expected.split()), "unsupported body of " + path)

    def effects(self, path, *expected):
        self.source(path)
        require(_events(self.units[path]["source_receipt"]["effects"]) == {expected}, "wrong effects at " + path)


def _builder(defs):
    profile = PROFILE + "ExecutionProfile::"
    handle = PROFILE + "ExecutionProfileHandle::"
    builder = PROFILE + "ExecutionProfileBuilder::"
    empty = ("construct", "std::option::Option", "None")
    defs.effects(profile + "builder",
                 ("return", ("construct", builder[:-2], "ExecutionProfileBuilder", *[empty for _ in FIELDS])))
    fields = ""
    copies = ""
    for name, default in zip(FIELDS, DEFAULTS, strict=True):
        defs.body(PROFILE + "defaults::" + name, default)
        arg = "timeout" if name == "request_timeout" else name
        defs.body(builder + name, f"self.{name} = Some({arg}); self")
        fields += f"{name}: self.{name}.unwrap_or_else(defaults::{name}),"
        clone = ".clone()" if name.endswith("_policy") else ""
        copies += f"{name}: Some(self.{name}{clone}),"
    defs.body(builder + "build", "ExecutionProfile(Arc::new(ExecutionProfileInner {" + fields + "}))")
    defs.body(PROFILE + "ExecutionProfileInner::to_builder", "ExecutionProfileBuilder {" + copies + "}")
    defs.body(profile + "to_builder", "self.0.to_builder()")
    defs.body(profile + "new_from_inner", "Self(Arc::new(inner))")
    defs.body(profile + "into_handle", "ExecutionProfileHandle(Arc::new((ArcSwap::new(self.0), None)))")
    defs.body(profile + "into_handle_with_label", "ExecutionProfileHandle(Arc::new((ArcSwap::new(self.0), Some(label))))")
    defs.body(handle + "pointee_to_builder", "self.0.0.load().to_builder()")
    defs.body(handle + "access", "self.0.0.load_full()")
    require(any(dep["qualified_name"] == "arc_swap::arc_swap::ArcSwapAny::<T, S>::load_full"
                for dep in defs.units[handle + "access"]["dependencies"]), "unresolved profile load")
    defs.effects(handle + "map_to_another_profile",
                 (*DEREF, ("ref", at(RECEIVER, 0))),
                 ("call", "arc_swap", "arc_swap::ArcSwapAny::<T, S>::store",
                  ("ref", at(result(0), "*", 0)), at(ARG, 0)), ("return", result(1)))


def _configure(driver, defs):
    _builder(defs)
    defs.body(BUILDER + "<client::session_builder::DefaultMode>::new",
              "SessionBuilder {config: SessionConfig::new(), kind: PhantomData,}")
    defs.body(BUILDER + "<K>::default_execution_profile_handle",
              "self.config.default_execution_profile_handle = profile_handle; self")
    defs.body(BUILDER + "<K>::build", "Session::connect(self.config.clone()).await")
    defs.body(SESSION + "get_default_execution_profile_handle", "&self.default_execution_profile_handle")
    defs.body(SESSION + "get_metrics_priv", "Arc::clone(&self.metrics)")
    defaults = PROFILE + "defaults::<impl std::default::Default for " + PROFILE + "ExecutionProfileInner>::default"
    defs.body(defaults, "Self {" + "".join(f"{f}: {f}()," for f in FIELDS) + "}")
    names = {"validate": CONFIG + "validate", "new": NAMES["new"], "connect": NAMES["connect"]}
    units = _select(driver, names, {**SUPPORTED,
                    "validate": "cadd3950d909dbbdd9f80b9c791f5a0a8b36236b239694196047d054b9fc34a2"})
    require("default_execution_profile_handle:ExecutionProfile::new_from_inner(Default::default()).into_handle(),"
            in "".join(defs.source(names["new"]).split()), "wrong session defaults")
    validation = defs.source(names["validate"])
    require(validation.index("if self.known_nodes.is_empty()") < validation.index("EmptyKnownNodesList")
            < validation.index("if self.keepalive_interval == Some(Duration::ZERO)")
            < validation.index("NewSessionError::IllegalConfig") < validation.index("Ok(())"), "wrong validation")
    frame, = units["connect"]["coroutines"]
    routes = set()
    for path in _paths(frame):
        events = path["events"]
        require(events[:2] == (("call", "scylla", names["validate"], ("ref", at(FRAME, 0))),
                               (*CORE, "std::ops::Try::branch", result(0))), "skipped validation")
        if events[2] == ("branch", result(1), "Break"):
            require(tuple(e for e in events[3:] if e[0] != "drop-site") == ((*CORE, "std::ops::FromResidual::from_residual", at(result(1), "Break", 0)),
                                   ("return", result(3))), "invalid session admitted")
            routes.add("reject")
        elif events[-1][0] == "return" and events[-1][1][:3] == ("construct", RESULT, "Ok"):
            require(events[2] == ("branch", result(1), "Continue")
                    and events[-1][1][3][5] == at(FRAME, 0, ".default_execution_profile_handle"),
                    "wrong session handle")
            routes.add("admit")
    require(routes == {"reject", "admit"}, "missing validation branch")
    return {key: canonical_digest(unit) for key, unit in units.items()}


def _statement(defs):
    listener = ("cast", "PointerCoercion(Unsize, Implicit)",
                "std::sync::Arc<dyn observability::history::HistoryListener>", ARG)
    bound = "statement::bound::BoundStatement::"
    prepared = ("mut", at(RECEIVER, ".prepared"))
    for name in ("request_timeout", "load_balancing_policy", "history_listener", "tracing"):
        field = at(RECEIVER, ".config", "." + name)
        drop = [("drop", field)] if name in ("history_listener", "load_balancing_policy") else []
        value = ("construct", "std::option::Option", "Some", listener) if name == "history_listener" else ARG
        for prefix in STATEMENTS.values():
            defs.effects(prefix + "set_" + name, *drop, ("write", field, value), ("return", "unit"))
        defs.effects(bound + "set_" + name,
                     ("call", "scylla", PREPARED + "set_" + name, prepared,
                      listener if name == "history_listener" else ARG), ("return", "unit"))
    for prefix in STATEMENTS.values():
        defs.effects(prefix + "remove_history_listener",
                     (*CORE, OPTION + "take", ("mut", at(RECEIVER, ".config", ".history_listener"))),
                     ("return", result(0)))
    defs.effects(bound + "remove_history_listener",
                 ("call", "scylla", PREPARED + "remove_history_listener", prepared), ("return", result(0)))
    return attempts._settings({k: v["source_receipt"] for k, v in defs.units.items()})


def _pager(units):
    graph = units["pager"]["effects"]
    pages._settings(graph)
    events, = _events(graph)
    deref = (*DEREF, ("ref", result(2)))
    stmt = at(ARG, "*")
    clone = ("function", "std::clone::Clone::clone")
    require(events[4:8] == (
        (*CORE, OPTION + "as_ref", ("ref", at(stmt, ".load_balancing_policy"))), deref,
        (*CORE, OPTION + "unwrap_or", result(4), ("ref", at(result(5), "*", ".load_balancing_policy"))),
        (*CORE, clone[1], ("ref", at(result(6), "*"))),
    ) and events[12:17] == (
        deref, (*CORE, OPTION + "as_ref", ("ref", at(result(12), "*", ".speculative_execution_policy"))),
        (*CORE, OPTION + "map", result(13), clone), deref,
        (*CORE, OPTION + "or", at(stmt, ".request_timeout"), at(result(15), "*", ".request_timeout")),
    ) and events[21] == ("call", "scylla", SESSION + "get_metrics_priv", ("ref", RECEIVER))
        and events[24:26] == ((*CORE, OPTION + "as_ref", ("ref", at(stmt, ".history_listener"))),
                              (*CORE, OPTION + "map", result(24), clone)), "wrong pager fallback")
    value = events[-1][1]
    require(value[5][-1] == result(7) and value[7:9] == (result(14), result(16))
            and value[12:15] == (result(21), result(23), result(25)), "wrong retained pager fields")
    flow = _Inputs(units["session_page"]["coroutines"][0])
    _, fields = flow.record("client::execution::RequestExecutionParams")

    def loan(value, method, field):
        call, = [b for b in flow.blocks if b.get("callee") == method and _dest(b) == flow.origin(value)]
        require(flow.inputs(call["facts"]["args"]) == [(1, 0, "." + field)], "page changed " + field)

    loan(fields[4], "std::convert::AsRef::as_ref", "load_balancing_policy")
    pair = flow.definition(flow.origin(fields[5])[0])
    require(pair["variant"] == "Some", "missing page metrics")
    metrics, spec = flow.definition(flow.origin(pair["fields"][0])[0])["tuple"]
    loan(spec, OPTION + "as_deref", "speculative_policy")
    loan(fields[7], OPTION + "as_deref", "history_listener")
    require(flow.inputs([metrics, fields[6]]) == [(1, 0, ".metrics"), (1, 0, ".request_timeout")]
            and flow.definition(flow.origin(fields[8])[0])["variant"] == "Automatic", "wrong page metrics or timer")
    return dict(loop=pages._per_page(units), routes={k: pages._entry(units, k) for k in ("query_pages", "prepared_pages")})


def inspect_profile(driver, defs, units):
    _selection(defs.source(ROLES["select"]))
    entries = {}
    for role in ("query", "execute", "batch_body"):
        frames = units[role]["coroutines"]
        entries[role] = attempts._entry(frames, role, units)
        flow = _Inputs(frames[0])
        select = flow.call(ROLES["select"])
        metrics, kind = flow.inputs(select["facts"]["args"][2:])
        require(metrics == (1, 0, ".metrics") and (flow.definition(kind[0])["variant"] == "Unpaged"
                if role == "batch_body" else kind == (1, 6)), "wrong session metrics")
    paged = pages._units(driver)
    return dict(configuration=_configure(driver, defs), setters=_statement(defs), entries=entries,
                pager=_pager(paged), pages={k: canonical_digest(v) for k, v in paged.items()})


def inspect_kinds(driver):
    """Only a caller chooses the manual versus unpaged counter family."""
    names = {p + "_" + k: SESSION + p + "_" + k
             for p in ("do_query", "execute", "execute_bound") for k in ("unpaged", "single_page")}
    units = _select(driver, names, {**SUPPORTED,
                    "do_query_single_page": "15b63c06651b562c25d63b15ac3d445662e572896419a87d6e78f13535b79879"})
    for key, unit in units.items():
        kind = "Manual" if key.endswith("single_page") else "Unpaged"
        target = ROLES["query" if key.startswith("do_query") else "execute"]
        frame, = [f for f in unit["coroutines"] if any(b.get("callee") == target for b in f["blocks"])]
        flow = _Inputs(frame)
        value, = flow.origin(flow.call(target)["facts"]["args"][-1])
        require(flow.definition(value) == dict(type="client::execution::RequestPaging", variant=kind, fields=[]),
                "wrong request kind " + key)
    return {key: canonical_digest(unit) for key, unit in units.items()}


def inspect_control(driver, defs):
    """The internal fixed-connection pager never uses a Session default."""
    from poll_work import BODIES, REVIEW
    names = {
        "control": "cluster::control_connection::ControlConnection::query_iter",
        "timeout": "cluster::control_connection::MetadataRequestTimeouts::clientside",
        "connection": "network::connection::Connection::execute_iter",
        "executor": "client::pager::QueryPager::new_for_connection_execute_iter",
        "single_page": BODIES["single_page"], "fetch": BODIES["fetch"],
    }
    units = _select(driver, names, {**REVIEW,
        "control": "e4a111585af4d166f091df0f70ff802945f6179ea411dc031a580cbfe90ca139",
        "timeout": "5ed1abddf98ccf6209652eaf2894a62986876ae3618384a1bd0e8619299d6fa8",
        "connection": "1b0a21215f46ebee2caebc42cd48ca98890e8286436a5866c87bcfb27346fe4e",
        "executor": "adb72a1260bac0f92fc871568822b9f44fb12f13e63e258835419ced8472057b",
    })
    defs.body(PREPARED + "get_request_timeout", "self.config.request_timeout")
    first = units["executor"]["coroutines"][0]
    flow = _Inputs(first)
    getter = flow.call(PREPARED + "get_request_timeout")
    timeout = flow.call(OPTION + "or_else")
    supplied, fallback = flow.inputs(timeout["facts"]["args"])
    mapper = flow.definition(fallback[0])
    closure, = [c for c in first["closures"] if c["def_path"] == mapper["closure"]]
    prefix = (("call", "scylla", PREPARED + "get_execution_profile_handle", ("ref", at(FRAME, 0, "*"))),
              (*CORE, "std::ops::Try::branch", result(0)))
    require(flow.inputs(getter["facts"]["args"]) == flow.inputs(mapper["captures"]) == [(1, 0)]
            and supplied == _dest(getter) and _events(closure["effects"]) == {
                (*prefix, ("branch", result(1), "Break"),
                 (*CORE, "std::ops::FromResidual::from_residual", at(result(1), "Break", 0)), ("return", result(3))),
                (*prefix, ("branch", result(1), "Continue"),
                 ("call", "scylla", ROLES["access"], ("ref", at(result(1), "Continue", 0, "*"))),
                 (*DEREF, ("ref", result(3))), ("drop", result(3)), ("return", at(result(4), "*", ".request_timeout"))),
            }, "wrong control connection timeout")
    _, stored = flow.record("client::pager::SingleConnectionPagingExecutor")
    require(flow.inputs(stored[-3:]) == [(1, 3), (1, 4), _dest(timeout)], "lost fixed settings")
    page = _Inputs(units["single_page"]["coroutines"][0])
    param, fields = page.record("client::execution::RequestExecutionParams")
    request, args = page.record("client::execution::Request")
    policy = page.call("policies::retry::fallthrough::FallthroughRetryPolicy::new")
    require(page.inputs(fields[1:4]) == [(1, 0, ".consistency"), (1, 0, ".serial_consistency"), _dest(policy)]
            and page.origin(fields[6]) == (1, 0, ".request_timeout")
            and all(page.definition(page.origin(fields[i])[0]) == dict(type="std::option::Option", variant="None",
                    fields=[]) for i in (5, 7)) and page.origin(args[0]) == (param,)
            and page.origin(page.call(ROLES["wrapper"])["facts"]["args"][0]) == (request,),
            "wrong fixed connection observer or policy")
    return {key: canonical_digest(unit) for key, unit in units.items()}
