"""Bind session ceilings to the ordinary requests, their fibers and the orphan monitor."""

from pathlib import Path

from cpp_contracts.rust_frontend.effects import at, result
from cpp_contracts.rust_frontend.frame import check_frame
from cpp_contracts.rust_frontend.suspension import _await_paths
from cpp_contracts.shared.schema import canonical_digest
from cpp_contracts.verification.temporal import ProgressClaim, verify_progress_model

from async_paths import FRAME, RESULT, Path as PollPath, require, yields
from poll_work import BODIES, REVIEW, _graph, _reachable, _select
from speculation_refinement import _events
from timeout_evidence import REVIEWED, ROLES, SESSION, _paths

HERE = Path(__file__).parent
LIMITS = "client::limits::ExecutionLimits"
BUDGET = "client::limits::AttemptBudget"
ENTRIES = {
    **dict.fromkeys(("query_unpaged", "query_single_page", "execute_unpaged", "execute_bound_unpaged",
                     "execute_single_page", "execute_bound_single_page", "batch"), "ExecutionError"),
    **dict.fromkeys(("query_iter", "execute_iter", "execute_bound_iter"), "PagerExecutionError"),
    "prepare": "PrepareError", "prepare_batch": "PrepareError", "use_keyspace": "UseKeyspaceError",
}
NAMES = {
    **{name: SESSION + name for name in ENTRIES},
    **{k: ROLES[k] for k in ("query", "execute", "fiber", "execute_raw_with_consistency", "wrapper")},
    **{k: BODIES[k] for k in ("outer", "batch_body", "session_page", "pages", "fetch_next")},
    "wire_batch": BODIES["batch"],
    "factory": LIMITS + "::attempts",
    "admit": BUDGET + "::admit",
    "clone": "<" + BUDGET + " as std::clone::Clone>::clone",
    "default": "<" + LIMITS + " as std::default::Default>::default",
    "new": "client::session::SessionConfig::new",
    "builder": "client::session_builder::GenericSessionBuilder::<K>::execution_limits",
    "connect": SESSION + "connect",
    "pager": "client::pager::PagingExecutor::new",
    "prepared_pages": "client::pager::QueryPager::new_for_prepared_statement",
    "query_pages": "client::pager::QueryPager::new_for_unprepared_statement_without_values",
    "pager_timeout": "client::session::pager_timeout",
}
# Bound opaque calls (notably async closures), derived traits and builder
# fields to reviewed bodies. Fingerprints alone do not establish a limit.
SUPPORTED = {
    **REVIEWED, **REVIEW, "batch": REVIEW["session_batch"], "wire_batch": REVIEW["batch"],
    "query_single_page": "92ec9469dd536b17d0cd5adeaddf4165d2a1c457b34a99958961d3bdfca8213a",
    "query_iter": "54d7527419f8b262d9274ee473478f49e6e9a5796d637512d222f174e6b889d7",
    "execute_single_page": "e8a51325c4d976a158cf2b4d7b80a0903a0fcebb8d758ea48764d94a411f0d91",
    "execute_bound_single_page": "c3107f390cdb2e5eb46f2a92c0a2349e447362a5b94e7d4c7e2829c055bd8b42",
    "execute_bound_unpaged": "534c2151ef0689d8816253c6da18d87612493e8ff815ecc91c2feaa9a846ef5b",
    "execute_iter": "85842acf27294e165bd611f6cd5845ec032505057143e71029ff027e2cd96152",
    "execute_bound_iter": "d0f8633934fc8f25362a54ad71d9914d9144655a6c2701f62007a1590921a236",
    "prepare": "ef22770b77e619ebb2e3ab13a3e5bec3b5a85cf36b5a4b7ba70db335d06d7458",
    "prepare_batch": "db537d4ed8b10572f15fec8fdf1e676d1180075a4848693640580d51137c398f",
    "use_keyspace": "0dca1a8ce234904442103392338cb2e033ac48ca49633fb6402cfaea0be1f93f",
    "factory": "b0b7d7abd866447d410ed2042f6a04c1b534e3fa56a3f5e4fa4f7997839b31a8",
    "admit": "b65be00c66b156c12ab8120861f63e04883e863c1a7b7003685d08b0d29d1ce6",
    "clone": "5779f32fab00c2aae390fe9f63877444b90eb7c12cca5e8903f7c02d2759f9db",
    "default": "21b111cbfe6e8fca2d181c43f53ad548b22e38aca955b9824706a504b0a07a2d",
    "new": "d6c9173db5ae92cb36fc59523144ea2a312322a033695c9f860fbc4626094d37",
    "builder": "6b0d7b9d566f898fd7f20217f6bb52799330dcdae2b2de0a081897106bcf61d8",
    "connect": "53afc5a4e3f748ddffb16d887764ee2d44e91719ac24fc8cea587f022c96b102",
    "prepared_pages": "ecf956ac46d57d406422cf4d4618ac7a985dbb036d3d3e66187cb03a83b41260",
    "query_pages": "3e094b0992549617e906c3ed695da180df5554c371a70dfd0431fc30502e4034",
    "pager": "f7ddfa46a90f694a967d12ccfb5666182cb6910d30fb3ae9df9883acab4e6f54",
    "pager_timeout": "f98d98623e6b310c60f9029b8be8eaee77095edb3e766668387f64e067ff5396",
}
SOURCE = at(FRAME, 0, "*", ".execution_limits")
PREFIX = ("construct", "client::execution::Request", "Request")


def _frame(unit):
    return min(unit["coroutines"], key=lambda f: len(f["def_path"]))


def _config(units):
    default = ("call", "core", "std::default::Default::default")
    require(_events(units["default"]["effects"]) == {(
        default, default, default,
        ("return", ("construct", LIMITS, "ExecutionLimits", result(0), result(1), result(2))),
    )}, "non-default limit")
    paths = _events(units["pager"]["effects"])
    require(paths and all(p[-1][1][3] == at(FRAME, "*", ".execution_limits") for p in paths),
            "pager lost the session policy")
    limits = at(FRAME, 0, ".execution_limits")
    complete = 0
    for path in _paths(_frame(units["connect"])):
        calls = [e for e in path["events"] if e[:3] == ("call", "scylla", "cluster::worker::Cluster::new")]
        for call in calls:
            config = call[4]
            require(config[:3] == ("construct", "network::connection::ConnectionConfig", "ConnectionConfig")
                    and config[15] == at(limits, ".orphan_lifetime"), "orphan retirement bypass")
        last = path["events"][-1]
        if last[0] == "return" and last[1][:3] == ("construct", RESULT, "Ok"):
            session = last[1][3]
            require(len(calls) == 1 and session[:4] == ("construct", SESSION[:-2], "Session", limits),
                    "wrong session limits")
            complete += 1
    require(complete, "no successful session path")


def _counter(units):
    factory = units["factory"]["effects"]
    inner, = factory["closures"]
    require(_events(factory) == {(
        ("call", "core", "std::option::Option::<T>::map", at(FRAME, ".max_retries"),
         ("closure", inner["def_path"])),
        ("return", ("construct", BUDGET, "AttemptBudget", result(0))),
    )}, "wrong retry option")
    add = ("AddWithOverflow", result(0), ("u64", 1))
    require(_events(inner["effects"]) == {(
        ("call", "core", "std::convert::From::from", ("arg", 2)), ("assert", at(add, 1), False),
        ("call", "std", "std::sync::Mutex::<T>::new", at(add, 0)),
        ("call", "alloc", "std::sync::Arc::<T>::new", result(2)), ("return", result(3)),
    )}, "wrong initial credit")
    field = at(FRAME, "*", 0)
    head = (
        ("branch", field, "Some"),
        ("call", "core", "std::ops::Deref::deref", ("ref", at(field, "Some", 0))),
        ("call", "std", "std::sync::Mutex::<T>::lock", ("ref", at(result(1), "*"))),
        ("call", "core", "std::result::Result::<T, E>::unwrap", result(2)),
        ("call", "core", "std::ops::Deref::deref", ("ref", result(3))),
    )
    empty = ("Eq", at(result(4), "*"), ("u64", 0))
    debit = ("SubWithOverflow", at(result(6), "*"), ("u64", 1))
    unlock = ("drop", result(3))
    require(_events(units["admit"]["effects"]) == {
        (("branch", field, "None"), ("return", True)),
        (*head, ("branch", empty, True), unlock, ("return", False)),
        (*head, ("branch", empty, False),
         ("call", "core", "std::ops::DerefMut::deref_mut", ("mut", result(3))),
         ("assert", at(debit, 1), False), ("write", at(result(6), "*"), at(debit, 0)),
         unlock, ("return", True)),
    }, "credit changed outside a successful locked debit")


def _construct(unit, dispatch):
    routes = []
    for row in _paths(_frame(unit)):
        events = row["events"]
        calls = [e for e in events if e[:3] == ("call", "scylla", dispatch)]
        if not calls:
            continue  # input error
        call, = calls
        i, = [i for i, e in enumerate(events) if e[:3] == ("call", "scylla", NAMES["factory"])]
        loan = call[3 if dispatch == NAMES["wrapper"] else -1]
        require(events[i][3:] == (SOURCE,) and loan[0] == "ref" and loan[1][:3] == PREFIX
                and loan[1][6] == result(i), "request uses a different counter")
        routes.append(canonical_digest(row))
    require(routes, "no dispatch with limits")
    return routes


def _outer(frame):
    """Direct await or one Timeout owning the same future across all repolls."""
    timed = at(FRAME, 0, ".max_request_duration")
    plain, wrapped = yields(frame)
    cases = set()
    for row in _paths(frame):
        path = PollPath(row)
        option = path.branch(timed, "None", "Some")
        future = at(FRAME, 1)
        if option == "Some":
            duration = at(timed, "Some", 0)
            future = path.call("tokio", "tokio::time::timeout", duration, future)
        value = path.poll(future, wrapped if option == "Some" else plain)
        cases.add((option, value is not None))
        if value is not None:
            if option == "Some":
                handler = ("closure", frame["def_path"] + "::{closure#0}", ("ref", at(FRAME, 2)), ("ref", duration))
                value = path.core("result::Result::<T, E>::unwrap_or_else", value, handler)
            path.finish(("return", value))
    require(cases == {(x, y) for x in ("None", "Some") for y in (True, False)}, "incomplete deadline split")
    blocks = frame["poll_blocks"]
    graph = _graph(blocks, resume=True)
    timer, = [b["block"] for b in blocks if b.get("callee") == "tokio::time::timeout"]
    starts = {case["value"]: case["target"] for case in blocks[0]["cases"]}
    require(timer in _reachable(graph, starts[0]) and timer not in _reachable(graph, blocks[timer]["normal"])
            and all(timer not in _reachable(graph, starts[v]) for v in (3, 4)), "deadline reset after entry")
    checked = check_frame(frame)
    require(checked["status"] == "checked", "missing repeated poll or cancellation")
    direct, guarded = [row["lowered_type"] for row in checked["awaits"].values()]
    require(guarded == "tokio::time::Timeout<" + direct + ">", "wrong timer child")
    return dict(direct=direct, guarded=guarded, timer=timer)


def _entry(unit, error):
    frame, *children = sorted(unit["coroutines"], key=lambda f: len(f["def_path"]))
    require(_await_paths(frame, direct_drop=False)["status"] == "linked", "missing session repoll")
    suspend, = yields(frame)
    constructor = NAMES["pager_timeout"] if error == "PagerExecutionError" else "errors::" + error + "::RequestTimeout"
    handler = ("cast", "PointerCoercion(ReifyFnPointer(Safe), Implicit)",
               "fn(std::time::Duration) -> errors::" + error, ("function", constructor))
    outcomes = set()
    for row in _paths(frame):
        path = PollPath(row)
        if unit["def_path"] == NAMES["batch"]:
            child = path.call("scylla", NAMES["batch_body"], ("ref", at(FRAME, 0, "*")),
                              ("ref", at(FRAME, 1, "*")), at(FRAME, 2))
        else:
            child = row["events"][0][4]
            require(child[:3] == ("coroutine", children[0]["def_hash"], at(FRAME, 0)), "wrong admitted child")
        future = path.call("scylla", NAMES["outer"], SOURCE, child, handler)
        value = path.poll(future, suspend)
        outcomes.add(value is not None)
        if value is not None:
            path.finish(("return", value))
    require(outcomes == {True, False}, "missing session return or suspension")
    return constructor


def _pages(units):
    frame = _frame(units["pages"])
    require(_await_paths(frame, direct_drop=False)["status"] == "linked", "unlinked page fetch")
    handler, = frame["closures"]

    def timeout(arg):
        return ("construct", "client::pager::NextPageError", "RequestFailure",
                ("construct", "errors::RequestError", "RequestTimeout", arg))

    require(_events(handler["effects"]) == {(("return", timeout(("arg", 2))),)}
            and _events(units["pager_timeout"]["effects"]) == {
                (("return", ("construct", "errors::PagerExecutionError", "NextPageError", timeout(FRAME))),)
            }, "wrong page timeout error")
    checkpoint, suspend, *_ = yields(frame)
    outcomes = set()
    for row in _paths(frame):
        events = row["events"]
        fetch = [i for i, e in enumerate(events) if e[:3] == ("call", "scylla", NAMES["fetch_next"])]
        if not fetch:
            require(events[-1] == ("suspend", checkpoint), "page fetch bypass")
            continue
        i, = fetch
        path = PollPath(row)
        while path.events[path.index][0] != i:
            path.next()
        child = path.call("scylla", NAMES["fetch_next"], ("mut", at(FRAME, 0)), ("ref", at(FRAME, 3)),
                          ("ref", at(FRAME, 2)), ("mut", at(FRAME, 4)))
        convert = ("cast", "PointerCoercion(ClosureFnPointer(Safe), Implicit)",
                   "fn(std::time::Duration) -> client::pager::NextPageError", ("closure", handler["def_path"]))
        timer = path.call("scylla", NAMES["outer"], at(FRAME, 0, ".execution_limits"), child, convert)
        value = path.poll(timer, suspend)
        outcomes.add(value is not None)
        if value is not None:
            path.branch(value, "Ok", "Err")
    require(outcomes == {True, False}, "missing timed page route")


def _loan(call, place):
    facts = call["facts"]
    last = facts["assignments"][-1]
    require(last["value"] == {"ref": place} and facts["args"] == [{"move": last["dest"]}],
            "different budget receiver")


def _forward(blocks, place, cloned):
    """Check both tracing expansions forward a clone of the one request budget."""
    copies = [b for b in blocks if b.get("facts", {}).get("collection_impl", {}).get("name") == NAMES["clone"]]
    require(len(copies) == 2, "missing shared budget copy")
    for copy in copies:
        _loan(copy, place)
        facts = copy["facts"]
        call = blocks[copy["normal"]]
        args = call["facts"]["assignments"][-1]
        require(facts["collection_impl"]["def_hash"] == cloned["def_hash"]
                and call["callee"] == "std::ops::Fn::call"
                and call["facts"]["args"][1] == {"move": args["dest"]}
                and args["value"]["tuple"][2] == {"move": facts["dest"]}, "counter not forwarded to attempt")


def _gate(role, units):
    """Cut the true branch. No fiber attempt or recurring send survives the cut."""
    frame = _frame(units[role])
    require(_await_paths(frame, direct_drop=False)["status"] == "linked", "missing attempt repoll")
    blocks = frame["blocks"]
    graph = {b["block"]: [b["resume"]] if b["kind"] == "suspend" else
             [i for i in b["successors"] if not blocks[i]["cleanup"]] for b in blocks}
    gate, = [b for b in blocks if b.get("callee") == NAMES["admit"]]
    test = blocks[gate["normal"]]
    denied, = test["cases"]
    require(gate["def_hash"] == units["admit"]["def_hash"] and test["kind"] == "switch"
            and test["facts"] == dict(assignments=[], boolean=True, discr={"move": gate["facts"]["dest"]})
            and denied["value"] == 0 and test["successors"] == [denied["target"], test["otherwise"]],
            "wrong admission branch")
    initial, place, operation = {
        "fiber": ({"copy": [1, 0]}, [3, "*", ".attempts"], "::get_connection"),
        "execute_raw_with_consistency": ({"copy": [1, 1]}, [4, "*", ".attempts"], "::send_request"),
        "wire_batch": ({"move": [1, 6]}, [9], "::send_request"),
    }[role]
    assignments = [s["value"] for b in blocks for s in b.get("facts", {}).get("assignments", ())
                   if s.get("dest") == place[:1]]
    require(assignments == [initial], "changed argument receiver")
    _loan(gate, place)
    if role == "fiber":
        _forward(blocks, place, units["clone"])
    call, = [b for b in blocks if b.get("callee", "").endswith(operation)]
    cut = [(test["block"], test["otherwise"])]
    before = _reachable(graph, 0, cut)
    after = _reachable(graph, call["normal"], cut)
    refused = _reachable(graph, denied["target"])
    target = call["block"]
    require((target in before) == (role != "fiber") and target not in after and target not in refused
            and target in _reachable(graph, test["otherwise"]), "attempt bypassed the limit")
    if role != "fiber":
        prepare, = [b["block"] for b in blocks if b.get("callee", "").endswith("::reprepare")]
        require(prepare not in before | after | refused and prepare in _reachable(graph, test["otherwise"]),
                "reprepare without credit")
    return dict(debit=gate["block"], admitted=test["otherwise"], denied=denied["target"], attempt=target)


def inspect_limits(driver):
    require(driver["source_revision"] and driver["source_dirty"] is False
            and driver["profiles"][0]["id"] == "rust-dev", "limits need a clean ordinary build")
    units = _select(driver, NAMES, SUPPORTED)
    _counter(units)
    _config(units)
    _pages(units)
    return dict(
        source_revision=driver["source_revision"],
        sources={k: canonical_digest(v) for k, v in units.items()},
        outer=_outer(_frame(units["outer"])),
        entries={name: _entry(units[name], error) for name, error in ENTRIES.items()},
        requests={k: _construct(units[k], NAMES["wrapper"] if k == "session_page" else SESSION + "run_request")
                  for k in ("query", "execute", "batch_body", "session_page")},
        gates={k: _gate(k, units) for k in ("fiber", "execute_raw_with_consistency", "wire_batch")},
    )


ONE = "All fibers and resends see clones of one Arc. The mutex serializes successful debits without refunds."
DEBIT = "Connection selection and each reprepare require a successful debit. Initial preparation is separate."
CLOCK = "The monotonic deadline is representable, reached and serviced. Registration retains a racing wake."
POLL = "The executor polls the live request. Child polls and synchronous callbacks finish or yield."
CLEANUP = "Normal Rust drops and cleanup finish, including any acquisition of slot and tracker locks."
FIXED = "The outer timer starts before admission and is retained on every retry, speculative launch and repoll."
CLAIMS = (
    ProgressClaim("bounded", "Every prefix admits at most one initial attempt plus the configured retries.",
                  {"shared": ONE, "charged": DEBIT}, {"shared": "split", "charged": "uncharged"}),
    ProgressClaim("fixed", "All attempts keep the initial deadline.", {"timer": FIXED}, {"timer": "rearmed"}),
    ProgressClaim("precedence", "Any ready child wins a simultaneous expiry, including an inner timeout.",
                  {"order": "Tokio polls the child first."}, {"order": "lost_result"}),
    ProgressClaim("returns", "The live timed operation returns even when the peer remains silent.",
                  {"timer": FIXED, "clock": CLOCK, "poll": POLL, "drop": CLEANUP},
                  {"timer": "rearmed", "poll": "stalled"}),
    ProgressClaim("latency", "The duration plus service, poll and suffix delays bounds return.",
                  {"timer": FIXED, "service": CLOCK + " Service includes wake and scheduling delay.",
                   "poll": POLL, "suffix": CLEANUP + " Each delay has an explicit upper bound."},
                  {"timer": "rearmed", "poll": "stalled"}),
    ProgressClaim("cleanup", "After timeout each generation resolves or is retired by connection teardown.",
                  {"drop": CLEANUP, "monitor": "The age monitor receives service. Late release or final "
                   "connection destruction completes under the per-orphan retirement premises."},
                  {"monitor": "abandoned"}),
)


def verify_limits(driver, work, retry, retirement, lock, output, tools):
    binding = inspect_limits(driver)
    dependencies = {"work": work, "retry": retry, "retirement": retirement}
    for label, report in dependencies.items():
        require(report["passed"] and report.get("binding", report)["source_revision"] == binding["source_revision"],
                "missing matching " + label + " evidence")
    model = verify_progress_model(HERE / "ExecutionLimits.antt", CLAIMS, lock, output / "model", tools,
                                  context=[Path(__file__), HERE / "poll_work.py", HERE / "retry_accounting.py",
                                           HERE / "orphan_evidence.py", HERE / "timeout_evidence.py"])
    return dict(passed=model["passed"], model=canonical_digest(model), claims=model["claims"], binding=binding,
                dependencies={k: canonical_digest(v) for k, v in dependencies.items()},
                source_correspondence="checked", outcome="conditional" if model["passed"] else "unproved")
