"""Check cancellation, ownership through ID reuse, and conditional retirement."""

from hashlib import sha256
import json
from pathlib import Path
from typing import NamedTuple

from cpp_contracts.rust_frontend import memory
from cpp_contracts.rust_frontend.effects import at, result, trace_effects
from cpp_contracts.rust_frontend.frame import check_frame, derive_frame
from cpp_contracts.rust_frontend.inventory import inventory_from_bundle
from cpp_contracts.rust_frontend.refinement import make_obligations, rust_source
from cpp_contracts.rust_frontend.suspension import trace_poll_paths
from cpp_contracts.shared.schema import canonical_digest
from cpp_contracts.verification.finite import check_invariant
from cpp_contracts.verification.trace import check_concrete_progress
from cpp_contracts.verification.transfer import verify_transfer

from async_paths import require
from ownership import DROP, SELF, UNIT, borrow
from request_evidence import body_source, inspect_request, selected
from synchronization import MODULE

NET = "network::connection::"
TRACKER = MODULE + "OrphanageTracker"
STREAM = ("arg", 2)
RELEASE = MODULE + "StreamSlots::release"
EXTRA = {
    "drop": "<" + MODULE + DROP,
    "connection": NET + "Connection::new_with_transport",
    "run": NET + "Connection::run_router",
    "spawn": NET + "Connection::run_router::{closure#0}::spawn_router_and_get_handle",
    "predicate": MODULE + "needs_orphan_tracking",
    "insert": TRACKER + "::insert", "remove": TRACKER + "::remove", "empty": TRACKER + "::new",
}


def _tracker(units):
    """The second index must pair the same Instant with the same ID."""
    table = ("mut", at(SELF, "*", ".orphans"))
    times = ("mut", at(SELF, "*", ".by_orphaning_times"))
    now = ("call", "tokio", "tokio::time::Instant::now")
    entries = "std::collections::HashMap::<K, V, S, A>::"
    index = "std::collections::BTreeSet::<T, A>::"
    delete = ("call", "std", entries + "remove", table, ("ref", STREAM))
    pair = ("tuple", at(result(0), "Some", 0), STREAM)
    expected = {
        "empty": [
            (("call", "std", "std::collections::HashMap::<K, V>::new"),
             ("call", "alloc", "std::collections::BTreeSet::<T>::new"),
             ("return", ("construct", TRACKER, "OrphanageTracker", result(0), result(1))))],
        "insert": [
            (now, ("call", "std", entries + "insert", table, STREAM, result(0)),
             ("call", "alloc", index + "insert", times, ("tuple", result(0), STREAM)), UNIT)],
        "remove": [
            (delete, ("branch", result(0), "None"), UNIT),
            (delete, ("branch", result(0), "Some"),
             ("call", "alloc", index + "remove", times, ("ref", pair)), UNIT)],
    }
    for role, paths in expected.items():
        actual = trace_effects(units[role]["source_receipt"]["effects"])["paths"]
        require(len(actual) == len(paths) and all(p["returned"] for p in actual)
                and {p["events"] for p in actual} == set(paths), "wrong tracker " + role)


def _glue(frame):
    report = check_frame(frame)
    require(report["status"] == "checked", report.get("reason"))
    routes = {}
    for row in report["transitions"]:
        start, end = (report["states"][row[key]] for key in ("source", "target"))
        if start["phase"] != "cancel" or end["phase"] != "cancelled":
            continue
        variant = start["variant"]
        blocks = [frame["drop_blocks"][i] for i in row["path"][2:]]
        fields = [b["drop_type"] for b in blocks if b["kind"] == "drop"]
        if variant:
            pin = report["awaits"][variant]["pin"]
            require(fields[0] == pin["type"] and start["values"][f"s{pin['saved']}"]["owned"],
                    "drop did not consume the pinned future")
        routes[variant] = fields
    return routes


def _atomic(unit, claim):
    path, = trace_effects(unit["source_receipt"]["effects"])["paths"]
    call, returned = path["events"]
    require(path["returned"] and returned == ("return", result(0)) and call[4] == STREAM,
            "bitmap operation lost its argument or result")
    # Layout and loop checks bind this symbolic bit at every i16 coordinate.
    # Instantiate the one-bit projection. Other positions commute with it.
    mask = ("u64", 1) if claim else ("Not", ("u64", 1))
    concrete = (*call[:4], mask, call[5])
    return tuple(memory.rmw(concrete, borrow(SELF), bit, 1) for bit in (0, 1))


class Effect(NamedTuple):
    slot: str
    insert: bool = False
    remove: bool = False
    releases: int = 0
    wake: bool = False


def _decode(units, evidence):
    """Reduce checked guarded paths to per-ID writes and unlock effects."""
    rules = {}
    for role in ("drop", "resolve", "shutdown"):
        for path in memory.guarded_paths(units[role]["source_receipt"]["effects"]):
            guards, events = path["guards"], path["events"]
            if not guards:
                continue  # Missing segment or end of the shutdown iterator.
            calls = [e[2] for e in events if e[0] == "call"]
            inserted = TRACKER + "::insert" in calls
            removed = TRACKER + "::remove" in calls
            if inserted or removed:
                outer, inner = guards
                require(outer["acquired"] < inner["acquired"] < inner["released"] < outer["released"],
                        "tracker mutation outside the slot lock")
            branches = [e[2] for e in events if e[0] == "branch"]
            if role == "drop":
                # A live handle excludes Free and Orphaned at lock entry.
                key = role, "Waiting" if branches[0] else "Ready", False
            else:
                key = role, branches[1], branches[2:3] == ["Some"]
            if role == "resolve":
                slot, = {row["final"] for row in evidence["completion"]
                         if (row["input"], bool(row["registered"])) == key[1:]}
            else:
                writes = [e[2][2] for e in events if e[0] == "write"]
                slot = writes[0] if writes else key[1]
            action = Effect(slot, inserted, removed, calls.count(RELEASE), "std::task::Waker::wake" in calls)
            require(rules.setdefault(key, action) == action, "ambiguous locked effect")
    return rules


def _storage(units):
    """Follow the initialized slots into the Connection and its RouterGuard."""
    def paths(role):
        frame, = units[role]["source_receipt"]["coroutines"]
        rows = trace_poll_paths(frame)
        require(rows["status"] == "observed", "missing ownership paths")
        for path in rows["paths"]:
            yield path["events"]

    channel = ("call", "tokio", "tokio::sync::mpsc::channel", ("usize", 1024))
    handle = ("construct", NET + "RouterHandle", "RouterHandle", at(result(0), 0), result(4), result(5), result(6))
    spawned = False
    for events in paths("connection"):
        require(events[0] == channel and events[4] == ("call", "scylla", MODULE + "StreamSlots::new")
                and events[6] == ("call", "std", "std::sync::OnceLock::<T>::new")
                and events[10] == ("call", "alloc", "std::sync::Arc::<T>::new", handle)
                and events[11] == ("call", "core", "std::clone::Clone::clone", ("ref", at(SELF, 2)))
                and events[12] == ("call", "core", "std::clone::Clone::clone", ("ref", result(10)))
                and events[13] == ("call", "scylla", EXTRA["run"], result(11), at(SELF, 0),
                                  at(result(0), 1), at(result(2), 0), result(12), at(SELF, 1)),
                "router and connection use different storage")
        if events[-1][0] == "return" and events[-1][1][:3] == ("construct", "std::result::Result", "Ok"):
            connection = events[-1][1][3][1]
            require(connection[:3] == ("construct", NET + "Connection", "Connection")
                    and connection[-1] == result(10), "connection lost the original Arc")
            spawned = True
    require(spawned, "no successful connection construction")
    # In the ordinary profile the successful run_router path passes all
    # captured arguments directly to the nested spawn function.
    forwarded = False
    for events in paths("run"):
        spawn = [e for e in events if e[:3] == ("call", "scylla", EXTRA["spawn"])]
        if spawn:
            require(len(spawn) == 1 and spawn[0][3:] == tuple(at(SELF, i) for i in range(6)),
                    "different router arguments")
            forwarded = True
        elif events[-1][0] == "return":
            require(events[-1][1][0] == "result"
                    and events[events[-1][1][1]][2] == "std::ops::FromResidual::from_residual",
                    "returned without spawning the guard")
    require(forwarded, "missing router spawn")
    events, = paths("spawn")
    guard = ("construct", NET + "RouterGuard", "RouterGuard", at(SELF, 4), at(SELF, 2))
    require(events[2] == ("call", "scylla", NET + "RouterConfig::new", ("ref", at(SELF, 0)))
            and events[3] == ("call", "scylla", NET + "Connection::router", result(2),
                          at(SELF, 1), guard, at(SELF, 3), at(SELF, 5))
            and events[4] == ("call", "scylla", "utils::background_tasks::BackgroundTasks::spawn",
                              ("ref", at(SELF, 0, ".background_tasks")), result(3))
            and events[-1] == ("return", result(4)), "lost guard ownership")


def _private_calls(inventory, units):
    """Reject additional observed callers that can mutate a reservation."""
    writes = {units[role]["source_receipt"]["def_path"] for role in (
        "ordered_slots", "keyspace_register", "keyspace_received", "keyspace_close",
        "allocate", "slots", "resolve", "shutdown", "clear", "claim_bit", "clear_bit",
        "insert", "remove", "release", "register", "drop")}
    callers = {unit["target_id"] for unit in units.values()}
    for unit in inventory["profiles"][0]["definitions"]:
        if unit["target_id"] in callers:
            continue
        receipt = unit["source_receipt"]
        targets = {d["qualified_name"].removeprefix("scylla::") for d in unit["dependencies"]}
        for frame in receipt["coroutines"]:
            targets.update(b.get("callee") for b in frame["blocks"])
        require(not targets.intersection(writes), f"unexpected slot caller {receipt['def_path']}")


def _inspect(bundle):
    inventory = bundle if bundle["kind"] == "rust-function-inventory" else inventory_from_bundle(bundle)
    units = selected(inventory)
    for role, name in EXTRA.items():
        units[role], = [u for u in inventory["profiles"][0]["definitions"]
                        if u["source_receipt"]["def_path"] == name]
    if inventory is not bundle:
        wanted = {u["target_id"] for u in units.values()}
        for unit in bundle["profiles"][0]["units"]:
            if unit["target_id"] in wanted:
                rust_source(bundle, unit)
    _private_calls(inventory, units)
    _storage(units)
    require(body_source(units["predicate"]) == "matches!(state, SlotState::Waiting(_))",
            "wrong cancellation condition")
    # ResponseFuture and RouterHandle must use structural drop. The checked
    # submit and poll paths construct Some(stream), take it, and restore it
    # only on Pending. A custom destructor can invalidate that reduction.
    for unit in inventory["profiles"][0]["definitions"]:
        name = unit["source_receipt"]["def_path"]
        if name.endswith(" as std::ops::Drop>::drop"):
            require(not name.startswith(("<" + MODULE + "ResponseFuture", "<" + MODULE + "StreamSlots",
                                         "<" + MODULE + "SlotState", "<" + NET + "RouterHandle", "<" + TRACKER)),
                    "unexpected storage destructor")
    for role in EXTRA:
        body_source(units[role])  # Check the fresh compiler span for every additional binding.
    request = inspect_request(inventory)
    outer, inner = sorted(units["send"]["source_receipt"]["coroutines"], key=lambda f: len(f["def_path"]))
    drops, nested = _glue(outer), _glue(inner)
    require(drops.keys() == {0, 3, 4} and nested.keys() == {0, 3}
            and drops[4] == [MODULE + "ResponseFuture<'_>"]
            and drops[3][0].startswith("std::pin::Pin<std::boxed::Box<{async block@")
            and nested[3][0].endswith("::reserve()}")
            and nested[3][1:] == nested[0] == drops[0] == ["scylla_cql::frame::SerializedRequest"],
            "unsupported request cancellation glue")
    ordered, = units["ordered_send"]["source_receipt"]["coroutines"]
    access, = units["keyspace_acquire"]["source_receipt"]["coroutines"]
    gate_drops, ordered_drops = _glue(access), _glue(ordered)
    request_type = "scylla_cql::frame::SerializedRequest"
    require(gate_drops == {0: [], 3: ["{async fn body of tokio::sync::Semaphore::acquire_many_owned()}"]}
            and ordered_drops == {
                0: [],
                3: ["{async fn body of " + MODULE + "KeyspaceOrder::acquire()}", request_type],
                4: ["{async fn body of tokio::sync::mpsc::Sender<" + request_type + ">::reserve()}",
                    "tokio::sync::OwnedSemaphorePermit", request_type],
                5: [MODULE + "ResponseFuture<'_>"],
            }, "unsupported ordered request cancellation glue")
    _tracker(units)
    rules = _decode(units, request)
    evidence = dict(request=canonical_digest(request), drops=drops, boxed=nested,
                    admission_drops=gate_drops, ordered_drops=ordered_drops,
                    guards={str(key): rule._asdict() for key, rule in rules.items()},
                    claim=_atomic(units["claim_bit"], True), clear=_atomic(units["clear_bit"], False))
    require(evidence["claim"] == ((0, 1), (1, 1)) and evidence["clear"] == ((0, 0), (1, 0)),
            "wrong reservation bit update")
    return inventory, units, (outer, inner), rules, evidence


class Reservation(NamedTuple):
    phase: str = "start"
    used: int = 0
    slot: str = "Free"
    tracked: bool = False
    closed: bool = False
    releases: int = 0
    owner: str = "none"
    accepted: str = "none"
    reused: bool = False

    def violation(self):
        if self.accepted == "previous":
            return "accepted stale generation"
        if self.releases > 1:
            return "second release"
        if self.slot != "Free" and self.releases:
            return "early release"
        if self.used != int(self.owner == "current"):
            return "reservation lost"
        if self.tracked != (self.slot == "Orphaned"):
            return "tracker lost"
        if self.slot != "Free" and not self.used:
            return "unreserved slot"
        if self.slot == "Waiting" and self.closed:
            return "missed shutdown"
        if self.phase == "released" and (self.owner != "previous" or self.releases != 1):
            return "wrong generation released"
        if self.phase in ("claimed", "clear") and self.slot != "Free":
            return "slot still occupied"
        if self.phase in ("published", "waking", "drop-ready") and self.slot != "Ready":
            return "missing publication"
        if self.phase in ("submitted", "pending", "dropping", "dropping-unpolled") and self.slot != "Waiting":
            return "wrong waiting generation"
        if self.phase == "clear" and self.releases != 1:
            return "missing release"
        if self.phase in ("orphan", "late", "closing", "closed") and self.slot != "Orphaned":
            return "lost orphan"

    def locked(self, effect, phase, **changes):
        return self._replace(phase=phase, slot=effect.slot,
                             tracked=(self.tracked or effect.insert) and not effect.remove,
                             releases=self.releases + effect.releases, **changes)


def _steps(s, rules, evidence, *, stale=False):
    """One chosen ID. Every clear renames the discharged generation previous."""
    if s.phase in ("destroyed", "no-id"):
        return
    update = s._replace
    # A scheduling delay includes unrelated work, lost claims, and callbacks
    # after unlock. None of these has a write to this reservation.
    yield ("delay", "runtime"), s
    if s.violation():
        return
    if s.used:
        old, word = evidence["claim"][s.used]
        require(old == 1 and word == s.used, "live bit reclaimed")
    if s.phase == "start":
        yield ("channel-closed", "outer"), update(phase="no-id")
        yield ("unpolled-drop", "outer"), update(phase="no-id")
        yield ("reserve", "outer"), update(phase="queued")
        yield ("direct", "outer"), update(phase="permit")
    elif s.phase == "queued":
        yield ("reserve-closed", "boxed"), update(phase="no-id")
        yield ("queued-drop", "boxed"), update(phase="no-id")
        yield ("granted", "boxed"), update(phase="permit")
    elif s.phase in ("permit", "released"):
        # Fresh generation by renaming. The old future is consumed. An old
        # waker can still run, but cannot touch the slot or release the bit.
        old, word = evidence["claim"][s.used]
        if not old:
            yield ("claim", "allocate"), Reservation("claimed", word, closed=s.closed, owner="current",
                                                     reused=s.phase == "released")
        if s.phase == "permit":
            yield ("exhausted", "allocate"), update(phase="no-id")
    elif s.phase == "claimed":
        if not s.closed:
            yield ("send", "slots"), update(phase="submitted", slot="Waiting")
        yield ("send-closed", "slots"), update(phase="published", slot="Ready", closed=True)
    elif s.phase in ("submitted", "pending", "dropping", "dropping-unpolled"):
        registered = s.phase in ("pending", "dropping")
        if s.phase == "submitted":
            yield ("register", "register"), update(phase="pending")
            # The inner ResponseFuture can be dropped directly before the
            # first poll. The outer send_request drops only at suspension.
            yield ("drop-unpolled-response", "drop"), update(phase="dropping-unpolled")
        elif s.phase == "pending":
            yield ("replace", "register"), s
            yield ("drop-frame", "outer"), update(phase="dropping")
        else:
            yield ("lock-insert", "drop"), s.locked(rules["drop", s.slot, False], "orphan")
        for role in ("resolve", "shutdown"):
            effect = rules[role, s.slot, registered]
            phase = "waking" if effect.wake else "published"
            if s.phase in ("dropping", "dropping-unpolled"):
                phase = "drop-ready"
            yield (role, role), s.locked(effect, phase, closed=role == "shutdown",
                                         accepted="current" if role == "resolve" else "none")
            if role == "resolve" and s.reused and stale:
                # No epoch on the wire. The real locked path will accept
                # even the old generation if the transport breaks its rule.
                yield ("stale", role), s.locked(effect, phase, accepted="previous")
    elif s.phase in ("waking", "published"):
        if s.phase == "waking":
            yield ("finish-wake", "runtime"), update(phase="published")
        yield ("drop-after-publication", "outer"), update(phase="drop-ready")
        # Ready poll consumes the Option and forgets AllocatedStream. An
        # ensuing frame destructor has no stream left to release.
        yield ("take", "poll"), update(phase="clear", slot="Free", releases=1)
    elif s.phase == "drop-ready":
        yield ("lock-free", "drop"), s.locked(rules["drop", s.slot, False], "clear")
    elif s.phase in ("orphan", "closing", "closed"):
        # Overapproximate the reader lifetime. Closure does not revoke a
        # matching response while some reference still protects the slots.
        yield ("late", "reader"), update(phase="late")
        if s.phase == "closed":
            yield ("last-arc", "storage"), Reservation("destroyed")
        elif s.phase == "orphan":
            yield ("failure", "router"), update(phase="closing", closed=True)
        else:
            yield ("close", "guard"), s.locked(rules["shutdown", s.slot, False], "closed")
    elif s.phase == "late":
        yield ("lock-remove", "resolve"), s.locked(rules["resolve", s.slot, False], "clear",
                                                   accepted="current")
    elif s.phase == "clear":
        old, word = evidence["clear"][s.used]
        require(old == 1, "second clear")
        yield ("release", "clear"), update(phase="released", used=word, owner="previous", accepted="none")
    else:
        raise ValueError("unknown reservation state")


BASE = {
    "runtime": "Normal execution without panic, poisoning, abort or allocation failure. Poll and drop "
               "of one future are exclusive. Wakes cannot forge access to the slot or the handle.",
    "protocol": "At most one matching response per request on this connection. No frame for a retired "
                "generation is delivered on a reused ID. No unsolicited or misaddressed frames.",
}
LIBRARY = {
    "storage": "Rust structural destruction drops a live Option payload once. Dropping the final Arc "
               "destroys its value after all borrows end. Pin, Box and Try preserve payload identity.",
    "memory": "A u64 RMW sees its immediate predecessor. Release sequences, mutex handoff, OnceLock and "
              "SC fences publish writes as in the Rust memory rules. Guards are exclusive.",
    "collections": "HashMap and BTreeSet start empty and update exactly the keyed entry. Iteration, "
                   "collection and slice indexing preserve order. Integer primitives have Rust semantics.",
    "channel": "A Tokio reservation transfers one permit or reports closure. Dropping a pending reserve "
               "abandons the waiter. Sending consumes that permit. Waker clone, wake and drop obey Rust semantics.",
}
PROGRESS = {
    "delivery": (("orphan",), "For an open orphan, a matching frame eventually reaches the reader, "
                 "the router observes failure or the runtime drops the guard."),
    "locks": (("late",), "A late response worker eventually gets CPU time and both slot and tracker locks."),
    "drop-locks": (("dropping", "dropping-unpolled", "drop-ready", "closing"),
                   "Destruction and scan workers eventually run. Each attempted lock succeeds, "
                   "including earlier slots in the finite scan. Library calls finish."),
    "teardown": (("closed",), "After closure with no late response, all owners eventually relinquish their "
                 "Arc references and live borrows."),
    "schedule": (("clear",), "The owner of a finite unlocked suffix eventually runs. Library calls finish."),
}


def _system(states, initial, edges, projection):
    terminal = {s: projection[s] for s in states if projection[s] in ("destroyed", "no-id")}
    fairness = {
        name: [key for key, edge in edges.items()
               if projection[edge["from"]] not in phases or projection[edge["to"]] not in phases]
        for name, (phases, _) in PROGRESS.items()
    }
    return dict(states=states, initial=initial, transitions=edges, terminal=terminal, fairness=fairness)


def _relation(sources, rules, evidence, tools):
    # Keep invalid successors in the concrete domain. Their projection is
    # outside the invariant, so they cannot receive a kernel certificate.
    closure = check_invariant(Reservation(), lambda s: _steps(s, rules, evidence), lambda s: None, limit=96)
    require(closure["status"] == "closed", "incomplete cancellation state space")
    labels = {s: str(s) for s in closure["states"]}
    alpha = {label: s.violation() or s.phase for s, label in labels.items()}
    premises = {name: dict(owner="library", statement=statement) for name, statement in LIBRARY.items()}
    premises.update({name: dict(owner="environment", statement=statement) for name, statement in BASE.items()})
    premises.update({name: dict(owner="environment", statement=text) for name, (_, text) in PROGRESS.items()})
    operations, edges, model = {}, {}, {}
    for i, (src, (event, role), dst) in enumerate(closure["transitions"]):
        owner = premises[role]["owner"] if role in premises else "driver"
        operations[role] = dict(owner=owner, binding=role)
        start, end = labels[src], labels[dst]
        edges[str(i)] = {"from": start, "event": event, "to": end, "operation": role}
        key = alpha[start], event, alpha[end]
        model[key] = {"from": key[0], "event": key[1], "to": key[2]}
    public = sorted(set(alpha.values()))
    outstanding = ["dropping", "dropping-unpolled", "drop-ready", "orphan", "late", "closing", "closed", "clear"]
    safe = ["start", "queued", "permit", "no-id", "claimed", "submitted", "pending", "published",
            "waking", *outstanding, "released", "destroyed"]
    abstract = _system(public, "start", {str(i): edge for i, edge in enumerate(model.values())},
                       {s: s for s in public})
    concrete = _system(list(labels.values()), labels[Reservation()], edges, alpha)
    claims = {
        "generation": dict(kind="safety", trigger=public, outcome=safe,
                           allowed_premises=sorted(BASE.keys() | LIBRARY.keys())),
        "cancellation": dict(kind="progress", trigger=outstanding,
                             outcome=["released", "destroyed"], allowed_premises=sorted(premises)),
    }
    return dict(sources=sources, operations=operations, premises=premises, tools=tools,
                concrete=concrete, abstract=abstract, abstraction=alpha, claims=claims)


def derive_cancellation(bundle, tools):
    inventory, units, frames, rules, evidence = _inspect(bundle)
    sources = {role: rust_source(inventory, unit) for role, unit in units.items()}
    for role, frame in zip(("outer", "boxed"), frames, strict=True):
        checked = derive_frame(inventory, units["send"], frame, tools=tools)
        sources[role] = checked["sources"]["frame"]
    files = ("cancellation_refinement.py", "keyspace_evidence.py", "request_evidence.py", "ownership.py", "async_paths.py",
             "synchronization.py", "slot_layout.py", "slot_loops.py")
    bindings = {name: sha256(Path(__file__).with_name(name).read_bytes()).hexdigest() for name in files}
    bindings["memory.py"] = sha256(Path(memory.__file__).read_bytes()).hexdigest()
    return _relation(sources, rules, evidence, {**tools, **bindings, "evidence": canonical_digest(evidence)})


def _negatives(rules, evidence):
    cancelled, late = ("drop", "Waiting", False), ("resolve", "Orphaned", False)

    def violation(changes, reason, *, stale=False):
        altered = {**rules, **changes}
        report = check_invariant(Reservation(), lambda s: _steps(s, altered, evidence, stale=stale),
                                 Reservation.violation, limit=96)
        require(report["status"] == "violated" and report["reason"] == reason, f"missing witness for {reason}")
        return report

    return {
        "untracked": violation({cancelled: rules[cancelled]._replace(insert=False)}, "tracker lost"),
        "early": violation({cancelled: rules[cancelled]._replace(releases=1)}, "early release"),
        "double": violation({late: rules[late]._replace(releases=2)}, "second release"),
        "stale": violation({}, "accepted stale generation", stale=True),
    }


def verify_cancellation(bundle, lock, output, proof_tools, tools):
    """Recheck both frame certificates and the composed per-generation relation."""
    output = Path(output)
    inventory, units, frames, rules, evidence = _inspect(bundle)
    lemmas = {}
    for role, frame in zip(("outer", "boxed"), frames, strict=True):
        def derive(frame=frame):
            return derive_frame(inventory, units["send"], frame, tools=tools)

        lemmas[role] = verify_transfer(make_obligations(**derive()), lock, output / role, proof_tools, derive=derive)

    def transfer():
        return derive_cancellation(bundle, tools)

    spec = make_obligations(**transfer())
    negatives = _negatives(rules, evidence)
    require(check_concrete_progress(spec, "cancellation")["status"] == "checked", "no fair continuation")
    omitted = {name: check_concrete_progress(spec, "cancellation", omit=[name]) for name in PROGRESS}
    require(all(r["status"] == "violated" and r["cycle"] for r in omitted.values()), "missing progress witness")
    root = output / "cancellation"
    result = verify_transfer(spec, lock, root, proof_tools, derive=transfer)
    passed = result["passed"] and all(r["passed"] for r in lemmas.values())
    report = dict(result, passed=passed, evidence=evidence, lemmas=lemmas, negatives=negatives,
                  premises=spec["premises"], omitted=omitted,
                  source_correspondence="checked" if passed else "unproved",
                  guarantee_level="conditional-source" if passed else "relation-only")
    (root / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    return {"cancellation": report}
