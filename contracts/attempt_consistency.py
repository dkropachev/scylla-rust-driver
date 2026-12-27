"""Trace consistency, idempotence and retry decisions in the ordinary driver."""

from collections import Counter, defaultdict
from pathlib import Path

from cpp_contracts.rust_frontend.effects import at, result, trace_effects
from cpp_contracts.shared.schema import canonical_digest
from cpp_contracts.verification.temporal import ModelClaim, verify_safety_model

from async_paths import require
from downgrade import CONSISTENCY, inspect_downgrade, observed_rows
from poll_work import BODIES, REVIEW, _graph, _select
from retry_accounting import RETRY, SESSION, TAGS
from timeout_evidence import REVIEWED, ROLES, ROOT, _paths, _selection

HERE = Path(__file__).parent
QUERY = "query_raw_with_consistency"
EXECUTE = "execute_raw_with_consistency"
OPTION = "std::option::Option::<T>::"
PREPARED = "statement::prepared::PreparedStatement::"
STATEMENTS = {"query": "statement::unprepared::Statement::", "execute": PREPARED,
              "batch_body": "statement::batch::Batch::"}


def _settings(definitions):
    """Some(None) clears the serial phase. Unset restores profile fallback."""
    receiver, value = at(("arg", 1), "*"), ("arg", 2)
    optional = ("construct", "std::option::Option")
    setters = {
        "set_consistency": (*optional, "Some", value), "set_serial_consistency": (*optional, "Some", value),
        "unset_consistency": (*optional, "None"), "unset_serial_consistency": (*optional, "None"),
        "set_is_idempotent": value, "set_retry_policy": value, "set_execution_profile_handle": value,
    }
    sources = {}

    def check(path, *events):
        receipt = definitions[path]
        observed = [p["events"] for p in trace_effects(receipt["effects"])["paths"]]
        require(observed == [events], "wrong override at " + path)
        sources[path] = canonical_digest(receipt)

    for name, expected in setters.items():
        field = name.split("_", 1)[1]
        dest = at(receiver, ".config", "." + field)
        drops = [("drop", dest)] if field in ("retry_policy", "execution_profile_handle") else []
        for prefix in STATEMENTS.values():
            check(prefix + name, *drops, ("write", dest, expected), ("return", "unit"))
        args = [value] if name.startswith("set_") else []
        check("statement::bound::BoundStatement::" + name,
              ("call", "scylla", PREPARED + name, ("mut", at(receiver, ".prepared")), *args), ("return", "unit"))
    for prefix in STATEMENTS.values():
        check(prefix + "get_execution_profile_handle",
              ("call", "core", OPTION + "as_ref", ("ref", at(receiver, ".config", ".execution_profile_handle"))),
              ("return", result(0)))
    return sources


class _Inputs:
    """Follow unique definitions of the selected promoted MIR temporaries.

    A path records an origin and its fields, ignoring reborrows of the same
    value. Calls, aggregates, parameters and the loop-carried consistency
    are cut points. Rust initialization and borrow checking are premises.
    """

    def __init__(self, frame):
        self.blocks = [b for b in frame["blocks"] if not b["cleanup"]]
        self.writes = defaultdict(list)
        for b in self.blocks:
            facts = b.get("facts", {})
            for stmt in facts.get("assignments", []):
                if "dest" in stmt:
                    self.writes[tuple(stmt["dest"])].append((b, stmt["value"]))
            if "dest" in facts:
                self.writes[tuple(facts["dest"])].append((b, None))
        self.current = None

    def call(self, name):
        block, = [b for b in self.blocks if b.get("callee") == name]
        return block

    def record(self, name):
        (local, fields), = [(dest[0], v["fields"]) for dest, writes in self.writes.items()
                            for _, v in writes if isinstance(v, dict) and v.get("type") == name]
        return local, fields

    def definition(self, local):
        (_, value), = self.writes[(local,)]
        return value

    def origin(self, expr):
        suffix = ()
        # Do not accept cycles of copies or an extra write to a selected slot.
        for _ in range(len(self.writes) + 1):
            require(isinstance(expr, dict), "unknown attempt input")
            if "cast" in expr:
                require(expr["cast"] == "PointerCoercion(Unsize, Implicit)", "unexpected conversion")
                expr = expr["operand"]
            kind, path = next(iter(expr.items()))
            require(kind in ("copy", "move", "ref", "mut"), "unexpected attempt operand")
            local = path[0]
            suffix = tuple(p for p in path[1:] if p != "*") + suffix
            require(not any(k[0] == local and len(k) > 1 for k in self.writes), "field overwritten")
            if local == self.current or (local,) not in self.writes or suffix == ("Err", 0):
                return (local, *suffix)
            expr = self.definition(local)
            if expr is None or not isinstance(expr, dict) or not expr.keys() & {"move", "copy", "ref", "mut", "cast"}:
                return (local, *suffix)
        raise ValueError("cyclic consistency source")

    def inputs(self, fields):
        return [self.origin(f) for f in fields]


def _dest(block):
    return tuple(block["facts"]["dest"])


def _dispatch(runner):
    """A retry policy is not the only way to launch another copy of a request."""
    params = at(("arg", 1), 0, "*", ".params")
    metrics = at(params, ".metrics_and_speculative_policy")
    policy = at(metrics, "Some", 0, 1)
    enabled = (("branch", metrics, "Some"), ("branch", policy, "Some"))
    declared = at(params, ".is_idempotent")
    ordinary = ROLES["fiber"]
    expected = {
        (("branch", metrics, "None"),): ordinary,
        (("branch", metrics, "Some"), ("branch", policy, "None")): ordinary,
        (*enabled, ("branch", declared, False)): ordinary,
        (*enabled, ("branch", declared, True)): BODIES["spec"],
    }
    seen = Counter()
    for path in _paths(runner):
        events = path["events"]
        i, = [i for i, e in enumerate(events) if e[:2] == ("call", "scylla")]
        inputs = tuple(e for e in events[:i] if e[0] == "branch")
        answer, = [e[2] for e in events[i:] if e[0] == "branch"]
        seen[inputs, events[i][2], answer] += 1
    require(seen == Counter((inputs, call, answer) for inputs, call in expected.items()
                            for answer in ("Ready", "Pending")), "wrong speculation guard")
    return sum(seen.values())


def _saved(frame, replacements):
    """The only stores to the consistency saved across Pending are initialization and two updates."""
    layout = frame["layout"]
    field, = [i for i, slot in enumerate(layout["saved"]) if slot["type"] == CONSISTENCY]
    require(all(v[field] == field for v in layout["variants"][3:]), "consistency not saved across polls")
    blocks = frame["poll_blocks"]
    root = blocks[0]["ownership"]["statements"][-2][1]
    updates = []
    for i in _graph(blocks, resume=True):
        own = blocks[i]["ownership"]
        for op, place, *args in own["statements"] + [["call", (own["term"] or {}).get("dest")]]:
            if not isinstance(place, list) or len(place) != 3 or layout["variants"][place[1]][place[2]] != field:
                continue
            require(place[0] == root and op == "assign", "unexpected saved consistency destination")
            if blocks[i].get("callee") == BODIES["new"]:
                read, = args[0]
                require(read[0] == "read" and ["assign", read[1], [["read", [root, 6, 0]]]] in own["statements"],
                        "wrong initial request")
                updates.append("initial")
            else:
                (source,), = args
                require(source[0] == "move" and [source[1]] in replacements, "unexpected consistency change")
                updates.append(source[1])
    require(len(updates) == 3 and set(updates) == {"initial", *(v[0] for v in replacements)},
            "extra or missing consistency update")


def _fiber(frame):
    """Extend the #167 control-flow proof with values on each of those edges."""
    flow = _Inputs(frame)
    info, fields = flow.record(RETRY + "RequestInfo")
    init = [s for s in frame["blocks"][0]["facts"]["assignments"]
            if isinstance(s.get("value"), dict) and s["value"].get("copy", [])[-1:] == [".consistency"]]
    initial, = init
    current, = initial["dest"]
    flow.current = current
    params = (1, 0, ".params")
    require(flow.origin(initial["value"]) == (*params, ".consistency"), "wrong first consistency")
    session = flow.call(SESSION)
    decide = flow.call(RETRY + "RetrySession::decide_should_retry")
    require(flow.origin(session["facts"]["args"][1]) == (*params, ".retry_policy")
            and flow.inputs(decide["facts"]["args"]) == [_dest(session), (info,)], "wrong policy or callback")
    failed = flow.call("client::execution::AttemptTarget::on_attempt_failure")
    error = flow.origin(failed["facts"]["args"][-1])
    require(error[1:] == ("Err", 0) and flow.inputs(fields) ==
            [error, (*params, ".is_idempotent"), (current,)], "wrong RequestInfo")
    attempts = [b for b in flow.blocks if b.get("callee") == "std::ops::Fn::call"
                and b["source"]["begin"]["file"] == "scylla/src/client/execution.rs"]
    require(len(attempts) == 2, "missing tracing route")
    for attempt in attempts:
        receiver, args = flow.inputs(attempt["facts"]["args"])
        require(receiver == (1, 0, ".run_once") and flow.origin(flow.definition(args[0])["tuple"][1]) == (current,),
                "attempt lost current consistency")
    # Both Ready branches feed the same Result. The Err payload is also
    # converted and stored before matching the policy decision.
    polls = [b for b in flow.blocks if b.get("callee") == "futures::Future::poll"]
    ready = [flow.origin(v) for _, v in flow.writes[(error[0],)]]
    require(len(polls) == 4 and sorted(ready) == sorted((*_dest(b), "Ready", 0) for b in polls[-2:]),
            "callback did not receive the attempt error")
    decision = _dest(decide)
    switch, = [b for b in flow.blocks if any(isinstance(s.get("value"), dict)
               and s["value"].get("tag") == list(decision) for s in b.get("facts", {}).get("assignments", []))]
    store, = [b for b in flow.blocks if b.get("callee") == "utils::set_boxed" and b["normal"] == switch["block"]]
    converted = flow.origin(store["facts"]["args"][1])
    convert, = [b for b in flow.blocks if b.get("callee") == "std::convert::Into::into" and _dest(b) == converted]
    require(flow.inputs(convert["facts"]["args"]) == [error], "last error replaced")
    expected = [(0, initial["value"])]
    for tag, start in zip(TAGS[:2], switch["successors"][:2], strict=True):
        block = frame["blocks"][start]
        require(block["kind"] == "imaginary", "unexpected retry edge")
        block = frame["blocks"][block["normal"]]
        require(block.get("callee", "").endswith("::inc_retries_num"), "missing retry route")
        unwrap = frame["blocks"][block["normal"]]
        require(unwrap.get("callee") == OPTION + "unwrap_or" and
                flow.inputs(unwrap["facts"]["args"]) == [(*decision, tag, 0), (current,)],
                "wrong retry replacement or fallback")
        expected.append((unwrap["normal"], {"move": list(_dest(unwrap))}))
    writes = [(b["block"], v) for b, v in flow.writes[(current,)]]
    require(sorted(writes) == sorted(expected), "missing or extra change of consistency")
    _saved(frame, [v["move"] for _, v in expected[1:]])
    # Ignore must construct a success carrying IgnoredWriteError.
    first = frame["blocks"][switch["successors"][3]]
    previous = None
    for variant in ("IgnoredWriteError", "RequestExecutionOutcome", "Ok", "Some"):
        matches = [(dest, b, v) for dest, writes in flow.writes.items() for b, v in writes
                   if isinstance(v, dict) and v.get("variant") == variant
                   and (b == first if previous is None else v["fields"][0] == {"move": list(previous)})]
        (previous, _, _), = matches
    require(previous == (0,), "ignored write was not returned")
    return dict(attempts=[b["block"] for b in attempts], callback=decide["block"], writes=writes)


def _connection(frame, kind):
    flow = _Inputs(frame)
    if kind == "batch":
        request, fields = flow.record("scylla_cql::frame::request::Batch")
        require(flow.inputs(fields[2:4]) == [(1, 3), (1, 4)], "wrong batch consistency")
    else:
        params, fields = flow.record("scylla_cql::frame::request::query::QueryParameters")
        expected = [(1, 2), (1, 3)] if kind == QUERY else [(1, 1, ".consistency"), (1, 1, ".serial_consistency")]
        require(flow.inputs(fields[:2]) == expected, "wrong query parameters")
        name = "Query" if kind == QUERY else "execute::Execute"
        request, fields = flow.record("scylla_cql::frame::request::" + name)
        require(flow.origin(fields[1 if kind == QUERY else 2]) == (params,), "wrong request parameters")
    send = flow.call(BODIES["serialize"] if kind == EXECUTE else ROLES["send_request"])
    require(flow.origin(send["facts"]["args"][1]) == (request,), "wrong request passed to serializer")
    return send["block"]


def _entry(frames, kind, units):
    outer, attempt = frames
    flow = _Inputs(outer)
    select = flow.call(ROLES["select"])
    require(select["def_hash"] == units["select"]["def_hash"], "wrong parameter constructor")
    config, profile = flow.inputs(select["facts"]["args"][:2])
    getter = flow.call(STATEMENTS[kind] + "get_execution_profile_handle")
    handle = flow.call(OPTION + "unwrap_or_else")
    access = flow.call(ROLES["access"])
    deref, = [b for b in flow.blocks if b.get("callee") == "std::ops::Deref::deref" and _dest(b) == profile]
    require(config == (1, 1 if kind == "batch_body" else 2, ".config")
            and config == (*flow.origin(getter["facts"]["args"][0]), ".config")
            and flow.origin(handle["facts"]["args"][0]) == _dest(getter)
            and flow.origin(access["facts"]["args"][0]) == _dest(handle)
            and flow.inputs(deref["facts"]["args"]) == [_dest(access)], "wrong statement or profile")
    fallback = flow.definition(flow.origin(handle["facts"]["args"][1])[0])
    closure, = [c for c in outer["closures"] if c["def_path"] == fallback["closure"]]
    route, = trace_effects(closure["effects"])["paths"]
    require(flow.inputs(fallback["captures"]) == [(1, 0)] and route["events"] == (
        ("call", "scylla", ROLES["get_default_execution_profile_handle"], ("ref", at(("arg", 1), 0, "*"))),
        ("return", ("ref", at(result(0), "*")))), "wrong fallback session")
    params = _dest(select)
    serial = (*params, ".serial_consistency")
    routing, fields = flow.record("policies::load_balancing::RoutingInfo")
    require(flow.inputs(fields[:2]) == [(*params, ".consistency"), serial], "wrong routing consistency")
    request, fields = flow.record("client::execution::Request")
    calls = [b for b in flow.blocks if b.get("callee") == ROLES["run_request"]]
    require(len(calls) == 2 and all(flow.origin(b["facts"]["args"][-1]) == (request,)
                                  and b["def_hash"] == units["run_request"]["def_hash"] for b in calls),
            "wrong request on tracing route")
    stored, plan, callback = flow.inputs(fields[:3])
    require((stored, plan) == (params, (routing,)), "different request parameters")
    closure, = [c for c in outer["closures"] if attempt["def_path"] == c["def_path"] + "::{closure#0}"]
    run = _Inputs(closure)
    future = run.definition(0)
    require(future["coroutine"] == attempt["def_hash"], "wrong attempt future")
    captures = future["captures"]
    body = _Inputs(attempt)
    builders = {"query": (QUERY, EXECUTE), "execute": (EXECUTE,), "batch_body": ("batch",)}
    for role in builders[kind]:
        target = units[role]
        require(body.call(target["def_path"])["def_hash"] == target["def_hash"], "wrong request builder")
    if kind == "query":
        # rustc's async-closure aggregate is opaque. Its reviewed source
        # captures the serial local by reference. Check the surrounding
        # loan, closure input and output and both uses independently.
        (site, opaque), = flow.writes[callback]
        refs = [s["value"] for s in site["facts"]["assignments"]
                if isinstance(s.get("value"), dict) and "ref" in s["value"]]
        require(opaque is None and flow.origin(refs[3]) == serial
                and run.origin(captures[1]) == (3,) and run.origin(captures[-4]) == (1, 3),
                "wrong query closure captures")
        expected = [(1, 1), (1, len(captures) - 4)]
        require(body.inputs(body.call(ROLES[QUERY])["facts"]["args"][2:4]) == expected,
                "wrong unbound query consistency")
        args, fields = body.record("network::connection::ExecuteArgs")
        require(body.inputs(fields[-5:-3]) == expected, "wrong bound query consistency")
        execute_args = (args,)
    else:
        value = flow.definition(callback[0])
        require(value["closure"] == closure["def_path"] and flow.origin(value["captures"][2]) == serial,
                "wrong captured serial consistency")
        expected = [(3,), (1, 2)]
        if kind == "execute":
            args, fields = run.record("network::connection::ExecuteArgs")
            require(run.inputs(fields[-5:-3]) == expected and run.origin(captures[1]) == (args,),
                    "wrong prepared consistency")
            execute_args = (1, 1)
        else:
            require(run.inputs(captures[3:5]) == expected and
                    body.inputs(body.call(BODIES["batch"])["facts"]["args"][3:5]) == [(1, 3), (1, 4)],
                    "wrong batch attempt")
            return closure["def_path"]
    require(body.origin(body.call(ROLES[EXECUTE])["facts"]["args"][1]) == execute_args,
            "wrong execute arguments")
    return closure["def_path"]


def _units(driver):
    names = {k: ROLES[k] for k in ("select", "fiber", "wrapper", "query", "execute", "run_request", QUERY, EXECUTE)}
    names.update(batch=BODIES["batch"], batch_body=BODIES["batch_body"])
    return _select(driver, names, {**REVIEW, **REVIEWED})


def _selection_source(driver):
    unit, = [u for u in driver["profiles"][0]["definitions"] if u["source_receipt"]["def_path"] == ROLES["select"]]
    begin, end = (unit["source"][key] for key in ("begin", "end"))
    return (ROOT / begin["file"]).read_bytes().replace(b"\r\n", b"\n")[begin["offset"]:end["offset"]].decode()


def inspect_attempts(driver, retry):
    units = _units(driver)
    _selection(_selection_source(driver))
    require(retry["passed"] and retry["binding"]["source_revision"] == driver["source_revision"]
            and all(retry["binding"]["sources"][k] == canonical_digest(units[k]) for k in ("fiber", "wrapper")),
            "different retry route proof")
    fiber, = units["fiber"]["coroutines"]
    settings = _settings({u["source_receipt"]["def_path"]: u["source_receipt"]
                          for u in driver["profiles"][0]["definitions"]})
    return dict(source_revision=driver["source_revision"], sources={k: canonical_digest(v) for k, v in units.items()},
                fiber=_fiber(fiber), accounting=canonical_digest(retry), settings=settings,
                dispatch_paths=_dispatch(units["wrapper"]["coroutines"][1]),
                entries={k: _entry(units[k]["coroutines"], k, units) for k in ("query", "execute", "batch_body")},
                builders={k: _connection(units[k]["coroutines"][0], k) for k in (QUERY, EXECUTE, "batch")},
                downgrade=inspect_downgrade(driver))


CLAIMS = (
    ModelClaim("guarded", "Every possible same-target downgrade or ignored write consumes the shared allowance. "
               "Retries and ignores in ambiguous error classes require the idempotent declaration.",
               {"paths": "Normal MIR paths and error tags for the selected downgrade implementation."},
               {"paths": "forbidden"}),
    ModelClaim("prefix", "The latest replacement wins within a page. Serial and idempotence are invariant. "
               "Only an advance consumes the next plan entry. A new page restores both starting levels.",
               {"path": "The runner takes the selected decision. The closure uses its arguments.",
                "page": "Each page has a fresh context with the original request parameters."}, {"page": "carried"}),
    ModelClaim("uncertainty", "No number of later successful sends ensures exactly one application in both "
               "indistinguishable histories, before and after a lost reply.",
               {"peer": "Each delivered copy executes once with no deduplication or independent status lookup."}, {}),
    ModelClaim("replay", "One or more applications preserve the same modeled effect as one application.",
               {"effect": "The declaration is truthful for all observed effects with no intervening update."},
               {"effect": "increment"}),
)


def verify_attempts(driver, retry, lock, output, tools):
    binding = inspect_attempts(driver, retry)
    output.mkdir(parents=True)
    source = output / "Attempts.antt"
    source.write_text((HERE / "Attempts.antt").read_text().replace("-- MIR ROWS", observed_rows(driver)))
    model = verify_safety_model(source, CLAIMS, lock, output / "model", tools,
                                context=[Path(__file__), HERE / "Attempts.antt", HERE / "downgrade.py",
                                         HERE / "retry_accounting.py", HERE / "scalars.py",
                                         HERE / "page_consistency.py", HERE / "execution_limits.py"])
    states = {claim["model_status"] for claim in model["claims"]}
    outcome = "tool-error" if "tool-error" in states else "conditional" if model["passed"] else "unproved"
    return dict(passed=model["passed"], binding=binding, model=canonical_digest(model), claims=model["claims"],
                source_correspondence="checked", outcome=outcome)
