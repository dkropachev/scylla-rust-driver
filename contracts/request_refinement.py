"""Transfer three live-request properties from the ordinary driver to AnTT."""

import json
from pathlib import Path

from cpp_contracts.rust_frontend.frame import derive_frame
from cpp_contracts.rust_frontend.inventory import inventory_from_bundle
from cpp_contracts.rust_frontend.refinement import make_obligations, rust_source
from cpp_contracts.rust_frontend.waker import derive_waker
from cpp_contracts.shared.schema import canonical_digest
from cpp_contracts.verification.check import file_hash
from cpp_contracts.verification.trace import check_concrete_progress
from cpp_contracts.verification.transfer import verify_transfer

from async_paths import require
from ownership import complete, poll_response
from request_evidence import inspect_request, selected, wire_binding
from slot_loops import fail_all

CLAIMS = ("capacity", "response", "repoll")


def library(statement):
    return dict(owner="library", statement=statement)


def environment(statement):
    return dict(owner="environment", statement=statement)


LIVE = environment("One live, uncancelled call from its first poll. Workers running finite sections get CPU time. "
                   "No panic, abort, poisoned mutex or allocation trap interrupts the execution.")
RUST = library("Pin and Box preserve identity. Try and Result propagate the selected payload or residual. "
               "Option combinators call only the selected closure. Library calls, tracing, conversions and "
               "destructors terminate normally except for explicit waits.")
CHANNEL = library("Tokio try_reserve returns a permit, Full or Closed. A queued reserve keeps its FIFO place, "
                  "registers the current task and stays ready after a grant or closure. Permit::send transfers "
                  "the supplied request once. Dropping an unused permit returns capacity.")
QUEUE = environment("Enough receiver service reaches this waiter in FIFO order or the receiver closes.")
MEMORY = library("Atomic u64 RMWs read the immediate predecessor in modification order. Release/Acquire pairs "
                 "publish the reset. Mutex handoff, OnceLock publication and the common SC fence order obey "
                 "the Rust memory rules. Iterators visit the selected finite slices in order and checked_ilog2 "
                 "and trailing_ones return the specified bit indices.")
NETWORK = environment("For a live connection a matching decoded frame for this submitted generation eventually "
                      "reaches read_response_frame's Ready branch.")
DETECTION = environment("For a broken connection the router eventually observes a subtask error from "
                        "try_collect or the runtime drops its RouterGuard.")
LOCK = environment("Each attempted mutex lock, including earlier slots in the finite shutdown scan, eventually succeeds.")


def _waker(inventory, units, frame, tools):
    # These pre-lock expressions have already been checked, including the
    # OnceLock lookup, layout bijection and scan iteration in inspect_request.
    binding = dict(field=".stream", release=units["release"], prefixes={}, receivers={})
    for role, paths in (("register", poll_response()), ("resolve", complete()),
                        ("shutdown", (p for p, _, _ in fail_all()))):
        prefix, = {(events[:i], event[3]) for events in paths for i, event in enumerate(events)
                   if event[:3] == ("call", "std", "std::sync::Mutex::<T>::lock")
                   and not any(e[:3] == event[:3] for e in events[:i])}
        binding["prefixes"][role], binding["receivers"][role] = prefix
    return derive_waker(inventory, unit=units["send"], frame=frame, tools=tools, binding=binding,
                        **{k: units[k] for k in ("poll", "register", "resolve", "shutdown", "default")})


class Relation:
    """Retain source operations, then project away finite routing steps."""

    def __init__(self, premises):
        self.edges = {}
        self.operations = {}
        self.premises = premises
        self.hidden = {}
        self.delays = {}

    def add(self, source, event, target, role):
        op = role + "." + (event or target)
        owner = self.premises[role]["owner"] if role in self.premises else "driver"
        self.operations[op] = dict(owner=owner, binding=role)
        self.edges["e" + str(len(self.edges))] = {
            "from": source, "to": target, "event": event, "operation": op,
        }
        if event is None:
            self.hidden[target] = self.hidden.get(source, source)

    def wait(self, state, premise, event="delay"):
        self.add(state, event, state, premise)
        self.delays.setdefault(premise, set()).add(state)

    def finish(self, name, trigger, outcome, terminal):
        states = sorted({e[key] for e in self.edges.values() for key in ("from", "to")})
        alpha = {s: self.hidden.get(s, s) for s in states}
        public = {}
        seen = set()
        for key, e in self.edges.items():
            step = alpha[e["from"]], e["event"], alpha[e["to"]]
            if e["event"] is not None and step not in seen:
                public[key] = {"from": step[0], "event": step[1], "to": step[2]}
                seen.add(step)

        def system(names, steps):
            fair = {p: [k for k, e in steps.items() if e["event"] is not None and
                        (e["from"] != e["to"] or e["from"] not in waiting)] for p, waiting in self.delays.items()}
            return dict(states=names, initial="start", terminal={s: s for s in terminal},
                        transitions=steps, fairness=fair)

        trigger = sorted({alpha[s] for s in trigger})
        claim = dict(kind="progress", trigger=trigger, outcome=outcome, allowed_premises=sorted(self.premises))
        return dict(operations=self.operations, premises=self.premises, claims={name: claim}, abstraction=alpha,
                    concrete=system(states, self.edges), abstract=system(sorted(set(alpha.values())), public))


def _capacity(facts):
    graph = Relation(dict(live=LIVE, rust=RUST, channel=CHANNEL, queue=QUEUE,
                          delivery=environment("Tokio delivers the reservation or closure wake to this waiter."),
                          scheduler=environment("The executor polls a runnable live reservation.")))
    add = graph.add
    add("start", None, "try_reserve", "send")
    add("try_reserve", "direct", "permit", "channel")
    add("try_reserve", "closed", "closed", "channel")
    add("try_reserve", "full", "boxed", "channel")
    add("boxed", None, "reserve", "send")
    for route in facts["boxed"]:
        if route == "waiting":
            add("reserve", "pending", "queued.no-id", "boxed")
            graph.wait("queued.no-id", "queue", "still-full")
            add("queued.no-id", "spurious", "queued.no-id", "boxed")
            continue
        # Full may have cleared before the first poll of the boxed future.
        target = {"submitted": "permit", "closed": "closed"}[route]
        issued, runnable = "issued." + target, "runnable." + target
        add("reserve", target, target, "channel")
        add("queued.no-id", target, issued, "queue")
        graph.wait(issued, "delivery")
        add(issued, "delivered", runnable, "delivery")
        graph.wait(runnable, "scheduler")
        add(runnable, "repoll", target, "scheduler")
    goals = ["permit", "closed"]
    return graph.finish("capacity", ["start", "queued.no-id"], goals, goals)


def _submission(graph, facts):
    """The response claim starts only once Permit::send has consumed the request."""
    add = graph.add
    add("start", "closed", "channel-error", "send")
    add("start", "full", "queued.no-id", "send")
    add("queued.no-id", "pending", "queued.no-id", "boxed")
    add("queued.no-id", "closed", "channel-error", "boxed")
    for route, source, frame in (("direct", "start", "send"), ("queued", "queued.no-id", "boxed")):
        outcomes = {key.split("-")[1] for key in facts["routes"] if key.startswith(route + "-")}
        require(outcomes == {"rejected", "pending", "resolved", "failed"}, "incomplete response continuation")
        add(source, route, route + ".permit", frame)
        add(route + ".permit", "submit", "allocate", "submit")
    # This response-only projection forgets the finite scan rank.
    # Allocation.antt bounds repetitions separately before submission.
    add("allocate", "lost-race", "allocate", "allocate")
    add("allocate", "exhausted", "none", "allocate")
    add("none", "allocation-error", "rejected", "submit")
    for closed in sorted({o["left_observes"] for o in facts["orders"]}):
        state = "failed" if closed else "waiting"
        add("allocate", "install." + state, "slot." + state, "allocate")
        add("slot." + state, "encode-id", "encoded." + state, "set_stream")
        add("encoded." + state, "send", "submitted." + state, "slots")


def _handoff(graph, waker, source=None):
    """Specialize the guarded waker relation to live calls.

    Before the resolver gets the lock, the caller may still be polling,
    replacing, returning Pending or asleep. After resolution keep every
    interleaving, carrying the winner's payload through to the caller.
    """
    suffix = "" if source is None else "." + source
    trigger = waker["claims"]["repoll"]["trigger"]
    resolved = {s for s, a in waker["abstraction"].items() if a in trigger}
    states = set()
    phases = waker["abstraction"]
    allowed = {(e["from"], e["event"], e["to"]) for e in waker["abstract"]["transitions"].values()}
    for row in waker["concrete"]["transitions"].values():
        src, dst, event = row["from"], row["to"], row["event"]
        role = waker["operations"][row["operation"]]["binding"]
        require((phases[src], event, phases[dst]) in allowed, "invalid waker protocol")
        if event == "cancel":
            continue
        if source:
            if event == source:
                src = "locked"
            elif src not in resolved or src.startswith(("resolve.", "shutdown.")) and not src.startswith(source + "."):
                continue
        graph.add(src + suffix, event, dst + suffix, role)
        states.update((src, dst))
    for state in sorted(states):
        graph.hidden[state + suffix] = phases.get(state, state) + suffix
        if state in ("issued.waiting", "runnable.waiting"):
            premise = "delivery" if state.startswith("issued") else "scheduler"
            graph.delays.setdefault(premise, set()).add(state + suffix)
        if state == "direct" or ".active." in state:
            graph.wait(state + suffix, "acquisition", "lock-busy")
            graph.delays["acquisition"].add(phases[state] + suffix)
    return sorted(resolved)


def _repoll(waker):
    graph = Relation(dict(waker["premises"], live=LIVE, memory=MEMORY, acquisition=LOCK))
    graph.add("start", "poll", "poll", "poll")
    triggers = _handoff(graph, waker)
    return graph.finish("repoll", triggers, ["ready"], ["ready"])


def _response(facts, waker):
    premises = dict(waker["premises"], live=LIVE, rust=RUST, channel=CHANNEL, memory=MEMORY,
                    network=NETWORK, detection=DETECTION, acquisition=LOCK,
                    transport=environment("The frame and guard belong to this connection. No stale generation "
                                          "reuses an outstanding ID. A live or broken connection can race shutdown."),
                    bytes=library("On a valid request header, Rust i16::to_be_bytes returns the high then "
                                  "low byte. Slice copying writes precisely the indexed range."),
                    futures=library("try_collect exposes the first subtask error."))
    graph = Relation(premises)
    _submission(graph, facts)
    add = graph.add
    add("submitted.failed", "already-closed", "direct.shutdown", "allocate")
    for fate in ("live", "broken"):
        add("submitted.waiting", fate, fate, "transport")
    graph.wait("live", "network", "silent-peer")
    add("live", "matching-frame", "frame-arrived", "network")
    add("frame-arrived", "complete", "lock.resolve", "reader")
    add("live", "disconnect", "broken", "transport")
    graph.wait("broken", "detection", "undetected-failure")
    add("broken", "router-error", "error", "detection")
    add("broken", "drop-guard", "drop", "detection")
    add("drop", "fail_all", "scan", "guard")
    add("error", "fail_all", "scan", "router")
    require(sum(facts["segments"]) == 32768, "incomplete shutdown scan")
    add("scan", "publish-and-scan", "lock.shutdown", "shutdown")

    for source, terminal in (("resolve", "response"), ("shutdown", "failure")):
        graph.wait("lock." + source, "acquisition", "lock-busy")
        add("lock." + source, "lock", "locked." + source, "acquisition")
        _handoff(graph, waker, source)
        add("ready." + source, None, "release." + source, "poll")
        add("release." + source, "clear", "result." + source, "release")
        add("result." + source, terminal, terminal, "send")
    return graph.finish("response", ["submitted.waiting", "submitted.failed"], ["response", "failure"],
                        ["channel-error", "rejected", "response", "failure"])


def _inventory(bundle):
    if bundle["kind"] == "rust-function-inventory":
        return bundle
    inventory = inventory_from_bundle(bundle)
    units = selected(inventory)
    profile, = [p for p in bundle["profiles"] if p["status"] == "extracted"]
    wanted = {u["target_id"] for u in units.values()}
    for unit in profile["units"]:
        if unit["target_id"] in wanted:
            rust_source(bundle, unit)
    return inventory


def _frames(units):
    outer, inner = sorted(units["send"]["source_receipt"]["coroutines"], key=lambda f: len(f["def_path"]))
    return {"frame": outer, "boxed": inner}


def _derive(inventory, claim, tools, cql):
    facts = inspect_request(inventory)
    units = selected(inventory)
    frames = _frames(units)
    sources = {role: rust_source(inventory, unit) for role, unit in units.items()}
    if claim == "response":
        codec, facts["header"] = wire_binding(inventory, cql, units["slots"])
        _, ordered_header = wire_binding(inventory, cql, units["ordered_slots"])
        require(ordered_header == facts["header"], "different ordered stream encoder")
        sources["set_stream"] = rust_source(cql, codec)
    for role, frame in frames.items():
        lemma = derive_frame(inventory, units["send"], frame, tools=tools)
        sources[role] = lemma["sources"]["frame"]
    if claim == "capacity":
        graph = _capacity(facts)
    else:
        waker = _waker(inventory, units, frames["frame"], tools)
        require(all(sources[k] == v for k, v in waker["sources"].items()), "different waker source")
        facts["handoff_graph"] = canonical_digest(waker)
        tools = waker["tools"]
        graph = _repoll(waker) if claim == "repoll" else _response(facts, waker)
    adapter = {name: file_hash(Path(__file__).with_name(name)) for name in (
        "keyspace_evidence.py", "request_evidence.py", "request_refinement.py", "async_paths.py", "ownership.py",
        "synchronization.py", "slot_loops.py", "slot_layout.py")}
    return dict(graph, sources=sources, tools={**tools, **adapter}), facts


def derive_request(bundle, claim, tools, *, cql):
    """Reconstruct a single claim without reading any previous proof result."""
    require(claim in CLAIMS, "unknown request claim")
    return _derive(_inventory(bundle), claim, tools, cql)[0]


def omissions(spec, claim):
    require(check_concrete_progress(spec, claim)["status"] == "checked", "failed fair continuation")
    omitted = {p: check_concrete_progress(spec, claim, omit=[p]) for p in spec["concrete"]["fairness"]}
    require(all(r["status"] == "violated" and r["cycle"] for r in omitted.values()), "missing starvation cycle")
    return omitted


def verify_requests(bundle, lock, output, proof_tools, tools, *, cql):
    """Run two independent frame checks and the three request transfers."""
    output = Path(output)
    inventory = _inventory(bundle)
    units = selected(inventory)
    lemmas = {}
    for name, frame in _frames(units).items():
        def derive(frame=frame):
            return derive_frame(inventory, units["send"], frame, tools=tools)

        lemmas[name] = verify_transfer(make_obligations(**derive()), lock, output / name, proof_tools, derive=derive)

    def handoff():
        inspect_request(inventory)
        return _waker(inventory, units, _frames(units)["frame"], tools)

    wake = verify_transfer(make_obligations(**handoff()), lock, output / "waker", proof_tools, derive=handoff)
    results = {}
    for claim in CLAIMS:
        inputs, facts = _derive(inventory, claim, tools, cql)
        spec = make_obligations(**inputs)
        omitted = omissions(spec, claim)
        report = verify_transfer(spec, lock, output / claim, proof_tools,
                                 derive=lambda: derive_request(inventory, claim, tools, cql=cql))
        support = lemmas if claim == "capacity" else dict(lemmas, waker=wake)
        passed = report["passed"] and all(row["passed"] for row in support.values())
        results[claim] = dict(report, passed=passed, lemmas=support, evidence=facts,
                              source_correspondence="checked" if passed else "unproved",
                              guarantee_level="conditional-source" if passed else "relation-only",
                              premises=inputs["premises"], omitted=omitted)
        (output / claim / "report.json").write_text(json.dumps(results[claim], indent=2) + "\n")
    return results
