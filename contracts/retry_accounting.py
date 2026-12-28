"""Account for the attempts supplied to the speculative selector."""

from functools import lru_cache
from hashlib import sha256
from pathlib import Path
import time

from cpp_contracts.rust_frontend.effects import at, result
from cpp_contracts.rust_frontend.refinement import rust_source
from cpp_contracts.rust_frontend.suspension import _await_paths
from cpp_contracts.shared.schema import canonical_digest
from cpp_contracts.verification.temporal import ProgressClaim, verify_progress_model

from async_paths import require
from decisions import SESSION as DEFAULT_SESSION, decision_paths
from poll_work import BODIES, REVIEW, _checkpoint, _graph, _select
from speculation_refinement import RANK, _correspondence, _events, _helpers as check_launch, _select as select_launch
from timeout_evidence import REVIEWED, ROLES, ROOT

HERE = Path(__file__).parent
SESSION = "client::execution::ExecuteRequestContext::<'_>::retry_session"
RETRY = "policies::retry::retry_policy::"
TAGS = ("RetrySameTarget", "RetryNextTarget", "DontRetry", "IgnoreWriteError")
FINITE = ("The plan yields at most P targets across all consumers. Each session issues at most R "
          "same-target decisions over its lifetime, including all repolls and changes of target.")
SERVICE = ("Every live charged attempt eventually resolves. Iterator, connection and policy calls, "
           "instrumentation, destructors and allocation terminate normally. Wakes, including the "
           "cooperative checkpoint, reach the current task and a continuously live fiber gets polled.")
CLAIMS = (
    ProgressClaim("attempts", "Every prefix spends one plan or policy credit per attempt.",
                  {"finite": FINITE}, {"finite": "replenished"}),
    ProgressClaim("fiber", "Each continuously live finite fiber returns.",
                  {"finite": FINITE, "service": SERVICE}, {"finite": "unbounded", "service": "unresolved"}),
    ProgressClaim("request_bound", "All launched fibers together use at most P + (S+1)R attempts.",
                  {"finite": FINITE, "debit": "Each extra push spends one retry."},
                  {"finite": "replenished", "debit": "free_launch"}),
    ProgressClaim("accounting", "At most S+1 launches. Each is live, delivered once or cancelled once.",
                  {"debit": "Each extra push spends one retry. Only a live timer can fire.",
                   "ownership": "The stream removes exactly one member per Ready and drops all survivors."},
                  {"debit": "free_launch", "ownership": "detached"}),
)


# The frontend has no effects graph for these two trait-object casts.
# Restrict the entire factory body, then check the resolved call targets.
FACTORIES = {
    "default": ("DefaultRetry", "DefaultRetrySession::new()", 2),
    "fallthrough": ("FallthroughRetry", "FallthroughRetrySession", 0),
}


def _factory(module, body, dependencies, constructor):
    _, value, _ = FACTORIES[module]
    expected = "fn new_session(&self) -> Box<dyn RetrySession> { Box::new(" + value + ") }"
    require(body.split() == expected.split(), f"unexpected {module} session factory")
    calls = [(d["kind"], d["qualified_name"]) for d in dependencies]
    expected_calls = [("external", "alloc::std::boxed::Box::<T>::new")]
    if module == "default":
        expected_calls.insert(0, ("internal", constructor["qualified_name"]))
        require(dependencies and dependencies[0]["target_id"] == constructor["target_id"],
                "wrong default constructor identity")
    require(calls == expected_calls, f"wrong {module} factory calls")


def _factories(driver):
    definitions = driver["profiles"][0]["definitions"]

    def select(path):
        unit, = [u for u in definitions if u["source_receipt"]["def_path"] == path]
        require(unit["qualified_name"] == "scylla::" + path, "wrong retry implementation")
        return unit

    constructor = select(DEFAULT_SESSION + "::new")
    require(_events(constructor["source_receipt"]["effects"]) == {
        (("return", ("construct", DEFAULT_SESSION, "DefaultRetrySession", False, False, False)),)
    }, "default allowances are not fresh")
    dispatch = decision_paths(driver)
    bindings = {}
    for module, (name, _, allowance) in FACTORIES.items():
        prefix = "<policies::retry::" + module + "::" + name
        factory = select(prefix + "Policy as " + RETRY + "RetryPolicy>::new_session")
        callback = select(prefix + "Session as " + RETRY + "RetrySession>::decide_should_retry")
        source = rust_source(driver, factory)
        begin, end = (factory["source"][k] for k in ("begin", "end"))
        require(begin["file"] == end["file"] == f"scylla/src/policies/retry/{module}.rs", "wrong factory file")
        body = (ROOT / begin["file"]).read_bytes().replace(b"\r\n", b"\n")[begin["offset"]:end["offset"]]
        require(sha256(body).hexdigest() == source["source_sha256"], "stale session factory")
        _factory(module, body.decode(), factory["dependencies"], constructor)
        if module == "default":
            require(dispatch["passed"] and dispatch["caller"] == callback["target_id"],
                    "wrong default retry dispatch")
        else:
            require(_events(callback["source_receipt"]["effects"]) == {
                (("return", ("construct", RETRY + "RetryDecision", "DontRetry")),)
            }, "fallthrough retried")
        bindings[module] = dict(factory=source, callback=rust_source(driver, callback), same_target=allowance)
    bindings["default"]["constructor"] = rust_source(driver, constructor)
    return bindings


def _helpers(units):
    """One shared iterator advance and one lazy session per fiber."""
    require(_events(units["shared"]["effects"]) == {(
        ("call", "std", "std::sync::Mutex::<T>::lock", ("ref", at(("arg", 1), "*", "*", ".iter"))),
        ("call", "core", "std::result::Result::<T, E>::unwrap", result(0)),
        ("call", "core", "std::ops::DerefMut::deref_mut", ("mut", result(1))),
        ("call", "core", "std::iter::Iterator::next", ("mut", at(result(2), "*"))),
        ("drop", result(1)), ("return", result(3)),
    )}, "unexpected shared next")
    graph = units["session"]["effects"]
    closure, = graph["closures"]
    cast = ("cast", "PointerCoercion(Unsize, Implicit)")
    require(_events(closure["effects"]) == {(
        ("call", "scylla", RETRY + "RetryPolicy::new_session", ("ref", at(("arg", 1), 0, "*"))),
        ("return", (*cast, "std::boxed::Box<dyn " + RETRY + "RetrySession>", result(0))),
    )}, "wrong policy factory")
    borrow = (*cast, "&mut dyn " + RETRY + "RetrySession")
    inner = (*borrow, ("mut", at(result(1), "*")))
    require(_events(graph) == {(
        ("call", "core", "std::option::Option::<T>::get_or_insert_with",
         ("mut", at(("arg", 1), "*", ".retry_session")),
         ("closure", closure["def_path"], ("ref", at(("arg", 2), "*")))),
        ("call", "core", "std::convert::AsMut::as_mut", ("mut", at(result(0), "*"))),
        ("return", (*borrow, ("mut", at(inner, "*")))),
    )}, "session reset or replacement")


def _branches(frame, blocks, graph):
    """Match lowered discriminants to rustc's promoted enum tags."""
    labels = {}
    for i in graph:
        block = blocks[i]
        if i == 0 or block["kind"] != "switch" or len(block["cases"]) < 2:
            continue
        facts = block["ownership"]
        op, dest, inputs = facts["statements"][-1]
        require(op == "tag" and facts["inputs"] == [["move", dest]], "wrong discriminant")
        source, = [b for b in frame["blocks"] if b["kind"] == "switch" and b["source"] == block["source"]
                   and b["facts"]["discr"] == {"move": [dest]}]
        tag = source["facts"]["assignments"][-1]
        require(tag["dest"] == [dest] and inputs == [["read", tag["value"]["tag"][0]]], "wrong match input")
        names = {v["tag"]: v["name"] for v in tag["value"]["variants"]}
        cases = block["cases"]
        require([c["target"] for c in cases] + [block["otherwise"]] == graph[i]
                and blocks[block["otherwise"]]["kind"] == "unreachable"
                and sorted(c["value"] for c in cases) == sorted(names), "incomplete match")
        labels[i] = {c["target"]: names[c["value"]] for c in cases}
    return labels


def _saved_receivers(frame, units, graph, root, labels):
    """Bind saved context, target and iterator accesses before tracing the retry routes."""
    blocks = frame["poll_blocks"]

    def call(name):
        i, = [i for i in graph if blocks[i].get("callee") == name]
        return i

    def dest(i):
        return blocks[i]["ownership"]["term"]["dest"]

    def receiver_field(i, modes, field):
        own = blocks[i]["ownership"]
        mode, local = own["inputs"][0]
        require(mode == "move", "unexpected receiver argument")
        for expected in modes:
            op, _, inputs = next(s for s in reversed(own["statements"]) if s[1] == local)
            require(op in ("compute", "assign") and len(inputs) == 1 and inputs[0][0] == expected,
                    "unexpected receiver loan")
            local = inputs[0][1]
        require(local == [root, 6, field], "wrong saved receiver")

    session = call(SESSION)
    receiver_field(session, ("exclusive", "read"), 1)
    receiver_field(call("client::execution::AttemptTarget::get_connection"), ("borrow",), 6)
    decision = call(RETRY + "RetrySession::decide_should_retry")
    receiver = blocks[decision]["ownership"]
    require(blocks[session]["def_hash"] == units["session"]["def_hash"] and blocks[session]["normal"] == decision
            and receiver["statements"][0] == ["compute", receiver["inputs"][0][1], [["exclusive", dest(session)]]],
            "retry decision did not use the persistent session")
    match, = [i for i in labels if tuple(labels[i].values()) == TAGS]
    require(blocks[match]["ownership"]["statements"][-1][2] == [["read", dest(decision)]],
            "wrong policy result")
    # Every suspension retains the same context, iterator and target slots.
    layout = frame["layout"]["variants"]
    require(all(row[1:7] == [1, 2, 3, 4, 5, 6] for row in layout[3:]), "changed fiber layout")
    writes = {1: [], 5: [], 6: []}
    for i in graph:
        own = blocks[i]["ownership"]
        for op, place, *args in own["statements"] + [["call", (own["term"] or {}).get("dest")]]:
            if isinstance(place, list) and len(place) == 3:
                field = layout[place[1]][place[2]]
                if field in writes:
                    writes[field].append((i, op, args))
    advance = call("std::iter::Iterator::next")
    receiver_field(advance, ("exclusive", "exclusive"), 5)
    iterator = call("std::iter::IntoIterator::into_iter")
    require(writes == {
        1: [(call(BODIES["new"]), "assign", [[["move", [root, 2]]]])],
        5: [(blocks[iterator]["normal"], "assign", [[["move", dest(iterator)]]])],
        6: [(next(i for i, name in labels[blocks[advance]["normal"]].items() if name == "Some"),
             "assign", [[["project", dest(advance)]]])],
    }, "context, iterator or target replaced")
    return advance, call(BODIES["charge"])


def _fiber(frame, units):
    blocks = frame["poll_blocks"]
    graph = _graph(blocks, resume=True)
    _, state = _checkpoint(frame, graph, units)
    root = state["pin"]["frame"]
    labels = _branches(frame, blocks, graph)
    advance, charge = _saved_receivers(frame, units, graph, root, labels)
    admit, = [b for b in blocks if b.get("callee") == "client::limits::AttemptBudget::admit"]
    test = blocks[admit["normal"]]
    denied, = test["cases"]
    require(test["kind"] == "switch" and denied["value"] == 0
            and test["ownership"]["inputs"] == [["move", admit["ownership"]["term"]["dest"]]]
            and test["successors"] == [denied["target"], test["otherwise"]], "wrong admission result")
    labels[test["block"]] = {denied["target"]: "denied", test["otherwise"]: "admitted"}
    paths = _await_paths(frame, direct_drop=False)
    require(paths["status"] == "linked", "unlinked await")
    polls = {s["repoll"]: s["variant"] for s in paths["states"]}
    require(list(polls.values()) == [3, 4, 5, 6], "unexpected fiber suspensions")
    cuts = {advance: "plan", charge: "debit", **{i: f"poll{v}" for i, v in polls.items()}}
    events = {"get_connection", "retry_session", "decide_should_retry", "inc_retries_num", "set_boxed",
              "on_attempt_success", "on_attempt_failure", "into_iter", "new", "map"}

    @lru_cache(None)
    def walk(i):
        if i in cuts:
            return {(cuts[i],)}
        b = blocks[i]
        if b["kind"] == "return":
            require(b["ownership"]["statements"][-2][:2] == ["Ready", 0], "unexpected suspension")
            return {("return",)}
        callee = b.get("callee", "")
        name = callee.rsplit("::", 1)[-1]
        event = (name,) if name in events and not callee.startswith("tracing") else ()
        if callee == "std::ops::Fn::call" and b["source"]["begin"]["file"] == "scylla/src/client/execution.rs":
            event = ("attempt",)
        require(name not in ("reset", "new_session"), "policy replenishment")
        if i in labels:
            return {(label, *tail) for j, label in labels[i].items() for tail in walk(j)}
        require(graph[i], "unexpected exit")
        return {(*event, *tail) for j in graph[i] for tail in walk(j)}

    starts = {c["value"]: c["target"] for c in blocks[0]["cases"]}
    routes = {"entry": walk(starts[0]), "plan": walk(blocks[advance]["normal"]),
              "debit": walk(blocks[charge]["normal"])}
    for row in paths["states"]:
        v, i = row["variant"], row["repoll"]
        cases = blocks[i]["poll_cases"]
        require(labels[blocks[i]["normal"]] == {cases["ready"]["target"]: "Ready", row["pending_return"]: "Pending"}
                and walk(starts[v]) == {(f"poll{v}",)}, "repoll changed a charge or attempt")
        routes[f"poll{v}"] = walk(cases["ready"]["target"])
    failed = ("Err", "on_attempt_failure", "retry_session", "decide_should_retry", "set_boxed")
    outcomes = {("Ok", "on_attempt_success", "return"),
                (*failed, TAGS[0], "inc_retries_num", "debit"), (*failed, TAGS[1], "inc_retries_num", "plan"),
                (*failed, TAGS[2], "map", "return"), (*failed, TAGS[3], "return")}
    require(routes == {
        "entry": {("new", "into_iter", "plan")}, "plan": {("None", "map", "return"), ("Some", "debit")},
        "debit": {("poll3",)}, "poll3": {("admitted", "get_connection", "poll4"), ("denied", "map", "return")},
        "poll4": {("Err", "set_boxed", "plan"), ("Ok", "attempt", "poll5"), ("Ok", "attempt", "poll6")},
        "poll5": outcomes, "poll6": outcomes,
    }, f"unaccounted fiber routes {routes}")
    return {k: sorted(v) for k, v in routes.items()}


def _drops(frame, ready):
    """Exactly one owned set on caller cancellation and every terminal selection."""
    state, = frame["dispatch"]["states"]
    tasks = frame["layout"]["saved"][3]
    require(tasks["needs_drop"] and tasks["type"] ==
            "futures::stream::FuturesUnordered<tracing::instrument::Instrumented<QueryFut>>",
            "unowned speculative children")
    blocks = frame["drop_blocks"]
    graph = _graph(blocks)
    i, path = state["drop_entry"], []
    while graph[i]:
        require(i not in path, "cyclic drop")
        path.append(i)
        i, = graph[i]

    def count(blocks, path, root):
        return sum(blocks[i]["kind"] == "drop" and blocks[i]["ownership"]["term"]["drop"] == [root, 3, 3]
                   for i in path)

    require(blocks[i]["kind"] == "return" and count(blocks, path, 1) == 1, "detached on cancellation")
    poll = frame["poll_blocks"]
    root = poll[0]["ownership"]["statements"][-2][1]
    for step in ready:
        require(count(poll, step["blocks"], root) == int(step["terminal"]), "wrong terminal drop")
    return path


def _units(driver):
    names = {k: ROLES[k] for k in ("fiber", "wrapper", "shared")}
    names.update({k: BODIES[k] for k in ("spec", "new", "charge")}, session=SESSION)
    return _select(driver, names, {**REVIEW, **REVIEWED,
        "session": "a2cb019a24811bf4a21356a61070b425899e7b63acbffc6d4fe8f1754825b77c"})


def inspect_retry(driver):
    require(driver["source_revision"] and driver["source_dirty"] is False
            and driver["profiles"][0]["id"] == "rust-dev", "expected clean ordinary driver inventory")
    units = _units(driver)
    _helpers(units)
    fiber, = units["fiber"]["coroutines"]
    spec, = units["spec"]["coroutines"]
    routes = _fiber(fiber, units)
    _, selected, helpers = select_launch(driver)
    require(spec == selected, "different speculative execution")
    for helper in helpers.values():
        receipt = helper["source_receipt"]
        require(any(b.get("def_hash") == receipt["def_hash"] and b["callee"] == receipt["def_path"]
                    for b in spec["blocks"]), "unbound launch helper")
    check_launch(helpers["debit"]["source_receipt"], helpers["boxed"]["source_receipt"],
                 rust_source(driver, helpers["ignored"]))
    actions, evidence = _correspondence(spec)
    drop = _drops(spec, evidence["ready"])
    units.update({k: u["source_receipt"] for k, u in helpers.items()})
    return dict(source_revision=driver["source_revision"], sources={k: canonical_digest(v) for k, v in units.items()},
                routes=routes, selection=actions, cancellation=drop, policies=_factories(driver))


def verify_retry(driver, lock, output, tools):
    started = time.monotonic()
    binding = inspect_retry(driver)
    output.mkdir(parents=True)
    # Use exactly the Step relation of the selection rank proof.
    relation = RANK.read_text().split("pub data Change")[0]
    source = output / "Retry.antt"
    source.write_text((HERE / "Retry.antt").read_text().replace(
        "-- SPECULATION RELATION", relation[relation.index("pub data State"):]))
    model = verify_progress_model(source, CLAIMS, lock, output / "model", tools,
                                  context=[Path(__file__), RANK, HERE / "Retry.antt", HERE / "poll_work.py",
                                           HERE / "speculation_refinement.py", HERE / "decisions.py",
                                           HERE / "timeout_evidence.py", HERE / "progress_plan.py"])
    return dict(passed=model["passed"], model=canonical_digest(model), claims=model["claims"], binding=binding,
                source_correspondence="checked", wall_seconds=round(time.monotonic() - started, 3))
