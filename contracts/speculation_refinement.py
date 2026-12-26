"""Prove progress of execute by composing poll progress with an unbounded rank."""

from copy import deepcopy
import hashlib
import json
from pathlib import Path

from cpp_contracts.rust_frontend.effects import at, result, trace_effects
from cpp_contracts.rust_frontend.frame import check_frame, derive_frame, verify_frame
from cpp_contracts.rust_frontend.progress import check_poll_progress
from cpp_contracts.rust_frontend.refinement import make_obligations, rust_source
from cpp_contracts.shared.schema import canonical_digest
from cpp_contracts.verification import trace, transfer
from cpp_contracts.verification.check import file_hash
from cpp_contracts.verification.temporal import ProgressClaim, verify_progress_model

from async_paths import FRAME, SPEC, ZERO, require, speculation_paths
from awaits import retry_rank


HERE = Path(__file__).resolve().parent
RANK = HERE / "Speculation.antt"
RULES = Path(transfer.__file__).with_name("Transfer.antt")
ACTIONS = {
    "launch": "launch", "spent": "spent", "ignored-continue": "ignored",
    "exhausted-continue": "exhausted", "return-result": "early",
    "ignored-done": "lastIgnored", "exhausted-done": "lastExhausted",
}
LIBRARIES = {
    "tasks": "FuturesUnordered starts empty. Push adds one. SelectNextSome Ready removes one "
             "and returns its value. Pending preserves membership. Empty and termination tests "
             "are sound. Drop cancels all remaining members.",
    "timer": "A new fused Sleep is armed. A Ready poll spends it until Pin::set installs "
             "a fresh fuse. is_terminated skips spent timers. Pending preserves the fuse.",
    "poll": "Pin and Instrument forward polling and context. PollFn calls its closure. Poll::map "
            "preserves Pending and maps Ready. Shuffle permutes the array. Iteration visits "
            "each element once. Box and Option preserve payloads.",
}
ENVIRONMENT = {
    "calls": "Policy returns a finite usize and a valid interval. Generator, instrumentation, "
             "allocation, library calls, individual polls and destructors return normally.",
    "clock": "A continuously armed Sleep reaches its deadline and stays ready.",
    "attempt": "A continuously active set eventually has an attempt ready for delivery.",
    "wake": "Pending registers or replaces the current waker without losing racing readiness. "
            "A live timer or stream with a deliverable result invokes its waker.",
    "delivery": "A wake makes the live selecting task runnable, possibly by coalescing notifications.",
    "executor": "The live runnable future is eventually polled with its current context.",
}


def _relation(sources, tools, routes):
    """Project a single poll cycle, retaining the Ready branch on each backedge."""
    premises = {k: dict(owner=owner, statement=v) for owner, group in (
        ("library", LIBRARIES), ("environment", ENVIRONMENT)) for k, v in group.items()}
    operations = {k: dict(owner=p["owner"], binding=k) for k, p in premises.items()}
    operations["execute"] = dict(owner="driver", binding="execute")
    transitions = {}

    def add(name, start, end, operation):
        transitions[name] = {"from": start, "to": end, "event": name, "operation": operation}

    add("initialize", "entry", "poll", "execute")
    add("immediate", "poll", "selected", "calls")
    add("empty-pending", "poll", "clock", "timer")
    add("active-pending", "poll", "attempt", "tasks")
    add("elapsed", "clock", "wake", "clock")
    add("settled", "attempt", "wake", "attempt")
    add("notify", "wake", "delivery", "wake")
    add("deliver", "delivery", "executor", "delivery")
    add("repoll", "executor", "repoll", "executor")
    add("ready", "repoll", "selected", "poll")
    waits = ("clock", "attempt", "wake", "delivery", "executor")
    for name in waits:
        # Spurious polls may still be Pending. An immediate Ready can
        # race any wait, including a timer firing before an attempt.
        add("delay-" + name, name, name, name)
        add("race-" + name, name, "selected", "poll")
    for name, terminal in routes.items():
        add(name, "selected", "returned" if terminal else "poll", "execute")
    fairness = {k: sorted(e for e in transitions if e != "delay-" + k) for k in waits}
    states = ["entry", "poll", *waits, "repoll", "selected", "returned"]
    transitions["initialize"]["event"] = None
    concrete = dict(states=states, initial="entry", terminal={"returned": "Ready"},
                    transitions=transitions, fairness=fairness)
    # The protocol starts with a live original attempt and collapses
    # initialization. The concrete graph has to prove that it gets there.
    alpha = {k: "poll" if k == "entry" else k for k in states}
    edges = {k: {"from": row["from"], "to": row["to"], "event": k}
             for k, row in transitions.items() if row["from"] not in ("entry", "selected")}
    for k in ACTIONS:
        returned = k == "return-result" or k.endswith("-done")
        edges[k] = {"from": "selected", "to": "returned" if returned else "poll", "event": k}
    abstract = dict(states=states[1:], initial="poll", terminal={"returned": "Ready"},
                    fairness={k: sorted(e for e in edges if e != "delay-" + k) for k in waits},
                    transitions=edges)
    claims = {"selection": dict(kind="progress", trigger=abstract["states"],
                                outcome=["selected", "returned"], allowed_premises=sorted(premises))}
    return dict(sources=sources, operations=operations, claims=claims, concrete=concrete,
                abstract=abstract, abstraction=alpha, premises=premises, tools=tools)


def _rank_source(spec, theorem):
    """Reuse the exact finite theorem as the antecedent of natural induction."""
    # verify_progress_model uses a single Lib module and progress.Temporal.
    # Inline the transfer rules and change the package path only.
    proof = trace.generate_transfer(spec, theorem)
    rules = RULES.read_text().replace("transfer.Temporal", "progress.Temporal")
    proof = proof.replace("pub mod Transfer", rules).replace("transfer.Temporal", "progress.Temporal")
    proof = "\n".join(line for line in proof.splitlines() if not line.startswith("from transfer.Transfer use "))
    graph = trace.Graph.total("c", spec["concrete"])
    edges = {k: f"ce{i}" for i, k in enumerate(graph.edges)}
    lines = ["abbrev action : cEdge → Action"]
    actions = {**ACTIONS, "initialize": "begin", "empty-pending": "noTasks", "active-pending": "hasTasks"}
    for k, edge in edges.items():
        action = actions.get(k, "wait") if isinstance(k, str) else "end"
        lines.append(f"action {edge} = {action}")
    lines.append("observes : (e : cEdge) → post0 (alpha (csrc e)) ≡ hit (action e)")
    lines.extend(f"observes {e} = refl" for e in edges.values())
    lines.append("triggerAll : (s : cState) → So (pre0 (alpha s))")
    lines.extend(f"triggerAll {s} = refl" for s in graph.states.values())
    witnesses = []
    for name, delay, state, budget, route, step, pending, guard in (
        ("frozen_clock", "clock", "(funded zero zero)", 1, "ignored-continue", "ignore zero zero",
         "empty-pending", "idle zero"),
        ("stuck_attempt", "attempt", "(draining zero false)", 0, "spent", "fuse zero",
         "active-pending", "active zero false"),
    ):
        edge = edges["delay-" + delay]
        prefix = [edges[k] for k in ("initialize", "immediate", route, pending)]
        links = [f"cdst {a} ≡ csrc {b}" for a, b in zip(prefix, [*prefix[1:], edge])]
        justice = [f"Often (λ i. {edge}) cj{i}" for i, key in enumerate(graph.justice) if key != delay]
        facts = [*links, *justice]
        proofs = ["refl"] * len(links) + ["λ i. now refl"] * len(justice)
        witnesses.append(f"""pub {name} : {" × ".join(facts)} ×
  Step (action {prefix[0]}) (initial {budget}) (initial {budget}) ×
  Step (action {prefix[1]}) (initial {budget}) (initial {budget}) ×
  Step (action {prefix[2]}) (initial {budget}) {state} ×
  Step (action {prefix[3]}) {state} {state} ×
  Linked csrc cdst (λ i. {edge}) ×
  ((t : ℕ) → Step (action {edge}) {state} {state}) ×
  (Eventually (λ i. {state} ≡ stopped) zero → false ≡ true)
{name} = ({", ".join(proofs)}, start {budget}, stutter (initial {budget}), {step}, {guard},
  λ i. refl, λ i. stutter {state}, absent (λ i. ap isStopped) zero)""")
    args = " ".join(f"(f{i} : Often x cj{i}) →" for i in range(len(graph.justice)))
    names = " ".join(f"f{i}" for i in range(len(graph.justice)))
    rank = RANK.read_text().replace("-- GENERATED ACTION TABLE", "\n".join(lines))
    rank = rank.replace("FAIR_ARGUMENTS", args).replace("FAIR_NAMES", names)
    text = proof + "\n" + rank.replace("-- GENERATED WITNESSES", "\n".join(witnesses))
    return "\n".join(sorted(text.splitlines(), key=lambda s: not s.startswith(("from ", "pub mod ")))) + "\n"


def _events(graph):
    report = trace_effects(graph)
    require(report["status"] == "observed", "missing or unsupported helper effects")
    return {p["events"] for p in report["paths"]}


def _helpers(reserve, boxed, ignored):
    p = at(FRAME, "*")
    test = ("Eq", p, ZERO)
    sub = ("SubWithOverflow", p, ("usize", 1))
    require(_events(reserve["effects"]) == {
        (("branch", test, True), ("return", False)),
        (("branch", test, False), ("assert", at(sub, 1), False),
         ("write", p, at(sub, 0)), ("return", True)),
    }, "reservation must debit exactly one positive retry")
    old = at(("cast", "BoxDerefTransmute", "*const T", at(p, "Some", 0, 0)), "*")
    require(_events(boxed["effects"]) == {
        (("branch", p, "Some"), ("drop", old), ("write", old, ("arg", 2)), ("return", "unit")),
        (("branch", p, "None"), ("call", "alloc", "std::boxed::Box::<T>::new", ("arg", 2)),
         ("drop", p), ("write", p, ("construct", "std::option::Option", "Some", result(1))),
         ("return", "unit")),
    }, "last error is not stored in the same slot")

    # These two read-only matches are outside the effects extractor.
    # Limit this adapter to the reviewed, loop-free definitions. The
    # nested match has only literal leaves, the outer one also calls it.
    require(ignored["source_sha256"] == "8f0056a227573f03143cf9d568c61d12f100c6e84900ad988c2ada0c6408574b",
            "unrecognized can_be_ignored match")
    text = (HERE.parent / "scylla-cql-core/src/frame/response/error.rs").read_text()
    _, body = text.split("pub fn can_speculative_retry")
    match = "pub fn can_speculative_retry" + body.split("\n    }", 1)[0] + "\n    }"
    digest = hashlib.sha256(match.encode()).hexdigest()
    require(digest == "8d0fd4dec3f94e614c5b8061c4dc98e3b34d0698c499643f6a0b91968e81f9c2",
            "unrecognized DbError::can_speculative_retry match")
    return digest


def _graph(closure):
    """Reconcile both views emitted for a generated callable."""
    effects = closure["effects"]
    require(effects["arguments"] == 2, "wrong polling closure signature")
    for block, effect in zip(closure["blocks"], effects["blocks"], strict=True):
        require(all(effect[k] == v for k, v in block.items() if k != "facts"),
                "inconsistent closure control flow")
        if block["cleanup"]:
            continue
        facts = block["facts"]
        require(facts["assignments"] == effect["statements"], "inconsistent closure statements")
        for key in ("args", "crate", "dest", "discr", "boolean"):
            if key in facts:
                expected = [effect[key]] if key == "dest" else effect[key]
                require(facts[key] == expected, "inconsistent closure operands")
    return deepcopy(effects)


CONTEXT = ("mut", at(("arg", 2), "*"))


def _capture(index):
    return "mut", at(FRAME, "*", index, "*")


def _poller(child, frame, index):
    prefix = (("call", "core", "std::pin::Pin::<Ptr>::new_unchecked", _capture(0)),
              ("call", "futures_core", "futures::future::FusedFuture::is_terminated", ("ref", result(0))))
    variant = ("function", frame["def_path"] + f"::__PrivResult::_{index}")
    require(_events(_graph(child)) == {
        (*prefix, ("branch", result(1), True), ("return", ("construct", "std::option::Option", "None"))),
        (*prefix, ("branch", result(1), False),
         ("call", "futures_util", "futures::FutureExt::poll_unpin", ("mut", result(0)), CONTEXT),
         ("call", "core", "std::task::Poll::<T>::map", result(3), variant),
         ("return", ("construct", "std::option::Option", "Some", result(4)))),
    }, f"wrong fuse, context or result label in poller {index}")


def _unsize(value):
    require(value[:2] == ("cast", "PointerCoercion(Unsize, Implicit)") and value[3][0] == "mut",
            "unexpected selector coercion")
    return value[3]


def _selector(frame):
    """Check both pollers and the any_polled invariant on the shuffled iterator."""
    def child(parent, index):
        path = parent["def_path"] + f"::{{closure#{index}}}"
        row, = [c for c in frame["closures"] if c["def_path"] == path]
        require(row["parent_hash"] == parent["def_hash"], "unrelated poller")
        return row

    # Check the other closure called by map_or on the final drain.
    # The Box deallocation is the only call on its normal path.
    unwrap = child(frame, 1)
    mapper, = [b for b in frame["blocks"] if b.get("callee") == "std::option::Option::<T>::map_or"]
    closure, = [s for s in mapper["facts"]["assignments"]
                if s.get("dest") == mapper["facts"]["args"][2]["move"]]
    require(closure["value"] == {"captures": [], "closure": unwrap["def_path"]},
            "unrelated terminal mapper")
    call, ret = [b for b in unwrap["blocks"] if not b["cleanup"]]
    require(call["block"] == 0 and call["kind"] == "call" and call["callee"] == "std::ops::Drop::drop"
            and call["normal"] == ret["block"] and ret["kind"] == "return"
            and ret["facts"]["assignments"] == [], "nonterminating terminal mapper")
    pointer, payload, _, loan = call["facts"]["assignments"]
    require(pointer["value"]["cast"] == "BoxDerefTransmute" and pointer["value"]["operand"] == {"copy": [2, 0]}
            and payload == {"dest": [0], "value": {"move": [*pointer["dest"], "*"]}}
            and loan["value"] == {"mut": [2]} and call["facts"]["args"] == [{"move": loan["dest"]}],
            "terminal mapper lost payload")
    select = child(frame, 0)
    pollers = [child(select, i) for i in range(2)]
    for i, poller in enumerate(pollers):
        _poller(poller, frame, i)
    graph = _graph(select)
    require(graph["closures"] == [{k: child[k] for k in ("def_path", "def_hash", "effects")}
                                  for child in pollers], "poller identity mismatch")
    blocks = graph["blocks"]
    panic, = [b for b in blocks if b.get("callee") == "std::rt::begin_panic"]
    require(panic["normal"] is None and panic["args"] == ["string-literal"], "unexpected panic exit")
    # Represent the diverging call as a distinguished observation. It is
    # unreachable unless both pollers returned None (both terminated).
    panic["kind"] = "return"
    panic["statements"].append({"dest": [0], "value": "panic"})
    guard, = [b for b in blocks if b["kind"] == "switch" and panic["block"] in b["successors"]]
    flag = guard["statements"][-1]["value"]["copy"]
    init, = [s for s in blocks[0]["statements"] if s.get("dest") == flag]
    require(init["value"] is False, "any_polled starts set")
    for seen in (False, True):
        # Abstract the live flag at the iterator header. In either case
        # every continuation must preserve the iterator and both loans.
        init["value"] = seen
        report = trace_effects(graph, stop_at_backedge=True)
        require(report["status"] == "observed", "unsupported selector path")
        outcomes = set()
        for path in report["paths"]:
            shuffle, iterator, advance, *tail = path["events"]
            require(shuffle[:3] == ("call", "futures_util", "futures_util::async_await::random::shuffle")
                    and len(shuffle) == 4, "missing shuffle")
            array = _unsize(shuffle[3])
            require(iterator == ("call", "core", "std::iter::IntoIterator::into_iter", array)
                    and advance == ("call", "core", "std::iter::Iterator::next", ("mut", result(1))),
                    "expected iteration of exactly the shuffled array")
            tag, left, right = array[1]
            require(tag == "array" and _unsize(right)[1][0::2] == ("at", "*"), "wrong selector array")
            for i, binding in enumerate((left, _unsize(right)[1][1])):
                require(_unsize(binding) == ("mut", ("closure", pollers[i]["def_path"], _capture(i))),
                        "poller captured the wrong future")
            selected = at(result(4), "Some", 0)
            exit_value = ("construct", "std::task::Poll", "Pending") if seen else "panic"
            if tail == [("branch", result(2), "None"), ("return", exit_value)]:
                outcomes.add("end")
                continue
            require(tail[:2] == [("branch", result(2), "Some"),
                    ("call", "core", "std::ops::FnMut::call_mut", ("mut", at(result(2), "Some", 0, "*")),
                     ("tuple", CONTEXT))], "wrong poller invocation")
            if tail[2:] == [("branch", result(4), "None")]:
                change = ()
                outcomes.add("terminated")
            else:
                require(tail[2] == ("branch", result(4), "Some"), "unexpected poll result")
                if tail[3:] == [("branch", selected, "Ready"), ("return", selected)]:
                    outcomes.add("ready")
                    continue
                require(tail[3:] == [("branch", selected, "Pending"), ("drop", selected)],
                        "selector discarded Ready or returned a different value")
                change = () if seen else ((False, True),)
                outcomes.add("pending")
            require(path["restart"] == 2 and path["changed"] == change, "iterator or any_polled changed")
        require(outcomes == {"end", "terminated", "ready", "pending"}, "missing selector arm")
    return {c["def_path"]: dict(def_hash=c["def_hash"], body=canonical_digest(c))
            for c in [select, *pollers, unwrap]}


def _lowered(frame, row, path, route):
    """Check the lowered operands, not just the names of the calls in a segment."""
    root = row["pin"]["frame"]
    saved = ("generator", "budget", "interval", "tasks", "fuse", "pin", "last",
             "clock", "item", "selection", "flag")
    local = {row["pin"]["local"]: "pinned"}
    writes = []
    calls = []
    tests = []

    def origin(pair):
        mode, place = pair
        if mode == "bool":
            return place
        if type(place) is int:
            return local.get(place)
        if len(place) == 2:
            require(place[0] == root, "foreign capture")
            return ("policy", "context", "generator")[place[1]]
        require(place[:2] == [root, 3], "foreign frame")
        name = saved[place[2]]
        if mode == "exclusive":
            require(name in ("generator", "budget", "tasks", "fuse", "pin", "last",
                             "clock", "item", "selection"), "unexpected mutable loan")
        return name

    def store(place, value):
        if type(place) is int:
            local[place] = value
        else:
            name = origin(("write", place))
            if name != "flag":
                writes.append((name, value))

    # Rustc records untyped dependencies here. Literal values, constructors
    # and projection indices are checked on the corresponding promoted path.
    for pc in path:
        block = frame["poll_blocks"][pc]
        ops = block["ownership"]
        for kind, dest, *tail in ops["statements"]:
            if kind == "clear":
                local.pop(dest, None)
            elif kind != "state":
                values = tuple(map(origin, tail[0]))
                value = values[0] if len(values) == 1 else values
                store(dest, value)
        args = tuple(map(origin, ops["inputs"]))
        if block["kind"] == "switch" and args != ("flag",):
            if args != ("trace",):
                tests.append(args)
        if block["kind"] not in ("call", "poll"):
            continue
        callee = block["callee"]
        name = callee.rsplit("::", 1)[-1]
        if callee.startswith(("tracing", "std::cmp::PartialOrd")) and name != "instrument":
            store(ops["term"]["dest"], "trace")
            continue
        if name == "new_unchecked":
            name = "pin" if args == ("fuse",) else "pinned"
        if name == "instrument":
            require(len(args) == 2, "unexpected instrumentation")
            args = args[:1]
        calls.append((name, *args))
        store(ops["term"]["dest"], name)
    launch = [("call_mut", "generator", ()), ("instrument", "call_mut"),
              ("push", "tasks", "instrument"), ("sleep", "interval"), ("fuse", "sleep")]
    poll = ("poll", "pinned")
    expected = []
    updates = []
    branches = []
    if route == "initial":
        expected = [("max_retry_count", "policy", "context"), ("retry_interval", "policy", "context"),
                    ("new",), *launch, ("pin", "fuse")]
        updates = [("generator", "generator"), ("budget", "max_retry_count"),
                   ("interval", "retry_interval"), ("tasks", "new"), ("fuse", "fuse"),
                   ("pin", "pin"), ("last", ())]
    else:
        require(calls[0][:2] == poll, "wrong selection Pin")
        expected = [calls[0]]
        branches = [("poll",)]
        if route in ("spent", "launch"):
            expected.append(("reserve_retry", "budget"))
            branches.extend([("poll",), ("reserve_retry",)])
            if route == "launch":
                expected += [*launch, ("set", "pin", "fuse")]
        elif route != "pending":
            branches.extend([("poll",), ("poll",)])
            if route.startswith("exhausted"):
                updates.append(("budget", ()))
            else:
                expected.append(("can_be_ignored", "poll"))
                branches.append(("can_be_ignored",))
                if route != "return-result":
                    expected.append(("set_boxed", "last", "poll"))
            if route != "return-result":
                expected.append(("is_empty", "tasks"))
                branches.append(("is_empty",))
                if len(tests) > len(branches):
                    branches.append(("budget",))
                if route.endswith("-done"):
                    require(branches[-1] == ("budget",), "missing drain guard")
                    expected.append(("map_or", "last", (), ()))
    if route.endswith("-done") or route == "return-result":
        require(local[0] == ("poll" if route == "return-result" else "map_or"), "wrong Ready payload")
    elif route != "pending":
        require(calls[-1][:2] == poll, "wrong next Pin")
        expected.extend([("select_next_some", "tasks"), ("poll_fn", ("clock", "item")),
                         ("into_future", "poll_fn"), ("pinned", "selection"), calls[-1]])
        updates += [("clock", "pin"), ("item", "select_next_some"), ("selection", "into_future")]
    require(expected == calls and updates == writes and branches == tests,
            f"unexpected lowered operands on {route}: {calls}, {writes}, {tests}")


def _correspondence(frame):
    closures = _selector(frame)
    paths = speculation_paths(frame)
    require(paths["passed"], f"promoted origins: {paths['reason']}")
    ownership = check_frame(frame)
    require(ownership["status"] == "checked", ownership.get("reason"))
    row, = ownership["awaits"].values()
    require(row["variant"] == 3 and row["pin"]["field"] == 9
            and frame["layout"]["variants"][3] == list(range(11)), "unknown select frame")
    # The frame checker tracks ownership. Also forbid scalar rewrites on
    # dispatch and on the unique resume path before the next pin.
    resume, = [c["target"] for c in frame["poll_blocks"][0]["cases"] if c["value"] == 3]
    require(frame["poll_blocks"][resume]["successors"] == [row["pin"]["block"]], "indirect resume")
    for pc in (0, resume):
        require(all(type(op[1]) is int for op in frame["poll_blocks"][pc]["ownership"]["statements"]),
                "resume modified saved selection data")
    waiting, = [v for v in ownership["states"].values() if v["phase"] == "waiting"]
    values = waiting["values"]
    for field, roots in ((5, [4]), (7, [5]), (8, [3]), (9, [7, 8])):
        require(values[f"s{field}"]["loans"] == [(f"s{i}", True) for i in roots], "lost selection loan")
    require(all(values[f"s{i}"]["owned"] for i in (0, 3, 4, 6)), "missing saved resource")
    segments = check_poll_progress(frame, {3: "Timer or stream resolution"}, one_step=True)
    rank = retry_rank(segments, paths)
    require(rank["status"] == "conditional", rank.get("reason"))
    for section, route in (("entry", "initial"), ("3.pending", "pending")):
        for _, _, path in segments["segments"][section]:
            _lowered(frame, row, path, route)
    routes = {}
    for step in rank["steps"]:
        route = step["route"]
        require(routes.setdefault(route, step["terminal"]) == step["terminal"], "ambiguous loop exit")
        _lowered(frame, row, step["blocks"], route)
    require(routes.keys() == ACTIONS.keys(), "incomplete productive routes")
    return routes, dict(closures=closures, promoted=paths, ready=rank["steps"], suspension=row, saved=values)


def _select(bundle):
    profile, = [p for p in bundle["profiles"] if p["id"] == "rust-dev" and p["status"] == "extracted"]
    key = "definitions" if bundle["kind"] == "rust-function-inventory" else "units"

    def select(path):
        unit, = [u for u in profile[key] if u["qualified_name"] == "scylla::" + path]
        return unit

    execute = select(SPEC + "execute")
    frame, = execute["source_receipt"]["coroutines"]
    return execute, frame, {k: select(path) for k, path in (
        ("debit", SPEC + "reserve_retry"), ("ignored", SPEC + "can_be_ignored"), ("boxed", "utils::set_boxed"))}


def _derive(bundle, tools):
    execute, frame, helpers = _select(bundle)
    ownership = derive_frame(bundle, execute, frame, tools=tools)
    sources = {"execute": ownership["sources"]["frame"]}
    for name, unit in helpers.items():
        source = rust_source(bundle, unit)
        require(any(b.get("def_hash") == source["def_hash"] and b.get("callee") == source["def_path"]
                    for b in frame["blocks"]), "unbound driver helper")
        sources[name] = source
    db = _helpers(helpers["debit"]["source_receipt"], helpers["boxed"]["source_receipt"], sources["ignored"])
    routes, evidence = _correspondence(frame)
    evidence["actions"] = ACTIONS
    binding = {**ownership["tools"], "db-error-match": db, "selection-evidence": canonical_digest(evidence)}
    for path in (Path(__file__), HERE / "async_paths.py", HERE / "awaits.py", RANK):
        binding[path.name] = file_hash(path)
    return _relation(sources, binding, routes), evidence


def derive_speculation(bundle, tools):
    """Independently rederive all make_obligations arguments from the selected package."""
    return _derive(bundle, tools)[0]


def _witnesses(spec):
    witnesses = {}
    for name in spec["concrete"]["fairness"]:
        witness = trace.check_concrete_progress(spec, "selection", omit=[name])
        require(witness["status"] == "violated" and witness["cycle"], "missing starvation witness")
        # The finite quotient forgets the counters. Replay a concrete
        # prefix that reaches the witness with exactly the required work.
        if name in ("clock", "attempt"):
            clock = name == "clock"
            prefix = ["initialize", "immediate", "ignored-continue" if clock else "spent",
                      "empty-pending" if clock else "active-pending"]
            steps = spec["concrete"]["transitions"]
            witness.update(budget=int(clock), tasks=1, armed=True,
                           prefix=[(steps[k]["from"], k, steps[k]["to"]) for k in prefix],
                           stalled=dict(retries=int(clock), tasks=int(not clock), armed=clock))
        witnesses[name] = witness
    return witnesses


def verify_speculation(bundle, lock, output, proof_tools, tools):
    """Check ownership, repeated selection and the unbounded lift in fresh projects."""
    root = Path(output)
    root.mkdir(parents=True, exist_ok=True)
    report = dict(status="unsupported", passed=False, source_correspondence="unproved",
                  guarantee_level="unproved")
    try:
        execute, frame, _ = _select(bundle)
        inputs, evidence = _derive(bundle, tools)
        spec = make_obligations(**inputs)
        witnesses = _witnesses(spec)
        owned = verify_frame(bundle, execute, frame, lock, root / "frame", proof_tools, tools=tools)
        report["frame"] = owned
        require(owned["passed"], "ownership transfer failed")
        selection = transfer.verify_transfer(spec, lock, root / "selection", proof_tools,
                                              derive=lambda: derive_speculation(bundle, tools))
        report = {**selection, "passed": False, "frame": owned, "evidence": evidence,
                  "witnesses": witnesses, "premises": spec["premises"]}
        require(selection["passed"], "selection transfer failed")
        theorem = selection["theorem"].removeprefix("transfer.")
        source = root / "termination.antt"
        source.write_text(_rank_source(spec, theorem))
        claim = ProgressClaim("speculation", "Every finite live speculation eventually returns.",
                              {k: p["statement"] for k, p in spec["premises"].items()},
                              {"clock": "frozen_clock", "attempt": "stuck_attempt"})
        rank = verify_progress_model(source, [claim], lock, root / "rank", proof_tools,
                                     context=[RANK, RULES, Path(__file__)])
        report["rank"] = rank
        require(rank["passed"], "unbounded descent failed")
        require(source.read_text() == _rank_source(spec, theorem)
                and canonical_digest(inputs) == canonical_digest(derive_speculation(bundle, tools)),
                "speculation inputs changed during proof")
        report.update(status="checked", passed=True, source_correspondence="checked",
                      guarantee_level="conditional-source")
    except (AttributeError, KeyError, ValueError, TypeError, OSError, IndexError, RecursionError) as error:
        report.update(status="unsupported", passed=False, reason=str(error))
    (root / "speculation.json").write_text(json.dumps(report, indent=2) + "\n")
    return {"speculation": report}
