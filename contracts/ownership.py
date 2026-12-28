"""Expected ownership transfers along normal stream-slot MIR paths."""

from collections import Counter

from cpp_contracts.rust_frontend.effects import at, result, trace_effects
from synchronization import MODULE

STREAM = "AllocatedStream::<'_>::"
POLL = "ResponseFuture<'_> as futures::Future>::poll"
DROP = "AllocatedStream<'_> as std::ops::Drop>::drop"
OPTION = "std::option::Option"
SELF = ("arg", 1)
CX = ("arg", 2)
UNIT = ("return", "unit")


def borrow(origin):
    return ("ref", at(origin, "*"))


def core(method, *args):
    return ("call", "core", "std::" + method, *args)


def local(method, *args):
    return ("call", "scylla", MODULE + method, *args)


def mutable(index):
    return core("ops::DerefMut::deref_mut", ("mut", result(index)))


def lock(receiver):
    return ("call", "std", "std::sync::Mutex::<T>::lock", receiver)


def unwrap(index):
    return core("result::Result::<T, E>::unwrap", result(index))


def some(origin):
    return ("construct", OPTION, "Some", origin)


def submit(ordered=False):
    access = ("arg", 4)
    permit, request = ("arg", 2), ("arg", 3)
    allocate = (local("StreamSlots::allocate", borrow(SELF)), core("ops::Try::branch", result(0)))
    yield allocate + (
        ("branch", result(1), "Break"),
        core("ops::FromResidual::from_residual", at(result(1), "Break", 0)),
        *((("drop", access),) if ordered else ()), ("drop", request), ("drop", permit), ("return", result(3)),
    )
    handle = at(result(1), "Continue", 0)
    future = ("construct", MODULE + "ResponseFuture", "ResponseFuture", some(handle))
    register = local("KeyspaceOrder::register", ("ref", at(SELF, "*", ".keyspace")), at(handle, ".id"), access)
    yield allocate + (
        ("branch", result(1), "Continue"), *((register,) if ordered else ()),
        ("call", "scylla_cql", "scylla_cql::frame::SerializedRequest::set_stream",
         ("mut", request), at(handle, ".id")),
        ("call", "tokio", "tokio::sync::mpsc::Permit::<'_, T>::send", permit, request),
        ("return", some(future)),
    )


def poll():
    pin = core("ops::DerefMut::deref_mut", ("mut", SELF))
    taken = (
        pin, core("option::Option::<T>::take", ("mut", at(result(0), "*", ".stream"))),
        core("option::Option::<T>::expect", result(1), borrow("string-literal")),
        local(STREAM + "poll_response", ("ref", result(2)), ("mut", at(CX, "*"))),
        core("task::Poll::<T>::is_pending", ("ref", result(3))),
    )
    field = at(result(6), "*", ".stream")
    returned = ("return", result(3))
    return [
        taken + (("branch", result(4), True), pin, ("drop", field), ("write", field, some(result(2))), returned),
        taken + (("branch", result(4), False), local(STREAM + "release", result(2)), returned),
    ]


def release():
    return [(core("mem::forget", SELF),
             local("StreamSlots::release", borrow(at(SELF, ".streams")), at(SELF, ".id")), UNIT)]


OWNER = at(SELF, "*", ".streams")
ID = at(SELF, "*", ".id")
GUARD = (local("StreamSlots::slot", borrow(OWNER), ID), lock(borrow(result(0))), unwrap(1))
UNLOCK = ("drop", result(2))


def cancel():
    query = GUARD + (core("ops::Deref::deref", ("ref", result(2))),
                     local("needs_orphan_tracking", borrow(result(3))))

    def replace(tag, orphan):
        state = at(result(6), "*")
        return query + (("branch", result(4), orphan), mutable(2), ("drop", state),
                        ("write", state, ("construct", MODULE + "SlotState", tag)))

    return [
        replace("Orphaned", True) + (
            lock(("ref", at(OWNER, "*", ".orphans"))), unwrap(9), mutable(10),
            local("OrphanageTracker::insert", ("mut", at(result(11), "*")), ID),
            ("drop", result(10)), core("mem::drop", result(2)),
            local("StreamSlots::notify_orphan", borrow(OWNER)), UNIT),
        replace("Free", False) + (core("mem::drop", result(2)), local("StreamSlots::release", borrow(OWNER), ID), UNIT),
    ]


def poll_response():
    state = at(result(3), "*")
    slot = GUARD + (mutable(2),)
    waiting = slot + (("branch", state, "Waiting"),)
    waker = at(state, "Waiting", 0)
    current = core("task::Context::<'a>::waker", borrow(CX))
    pending = (UNLOCK, ("return", ("construct", "std::task::Poll", "Pending")))
    return [
        waiting + (("branch", waker, "None"), current, core("clone::Clone::clone", borrow(result(6))),
                   ("drop", waker), ("write", waker, some(result(7)))) + pending,
        waiting + (("branch", waker, "Some"), current,
                   core("clone::Clone::clone_from", ("mut", at(waker, "Some", 0)), borrow(result(6)))) + pending,
        # The graph treats separate guard dereferences as independent.
        # Every normal non-waiting return must take and return Ready.
        *(slot + (("branch", state, tag), mutable(2), core("mem::take", ("mut", at(result(5), "*"))),
                  ("branch", result(6), "Ready"), UNLOCK,
                  ("return", ("construct", "std::task::Poll", "Ready", at(result(6), "Ready", 0))))
          for tag in ("Free", "Ready", "Orphaned")),
    ]


def complete():
    """Follow the incoming ID, response and selected waker to all normal exits."""
    stream, response = ("arg", 2), ("arg", 3)
    segment, offset = at(result(0), 0), at(result(0), 1)
    slots = ("index", at(SELF, "*", ".segments"), segment)
    lookup = (
        local("StreamSlots::locate", stream),
        ("assert", ("Lt", segment, ("usize", 10)), True),
        ("call", "std", "std::sync::OnceLock::<T>::get", ("ref", slots)),
        core("option::Option::<T>::map", result(2),
             ("closure", MODULE + "StreamSlots::complete::{closure#0}", ("ref", offset))),
    )
    reject = (("drop", response), ("return", False))
    yield lookup + (("branch", result(3), "None"),) + reject
    taken = lookup + (
        ("branch", result(3), "Some"), lock(borrow(at(result(3), "Some", 0))), unwrap(5),
        mutable(6), core("mem::take", ("mut", at(result(7), "*"))),
    )
    destination = at(result(10), "*")
    replace = (mutable(6), ("drop", destination))
    for tag in ("Ready", "Free"):
        yield taken + (("branch", result(8), tag),) + replace + (
            ("write", destination, result(8)), ("drop", result(6)),
        ) + reject

    unlock = core("mem::drop", result(6))
    orphan = taken + (
        ("branch", result(8), "Orphaned"), lock(("ref", at(SELF, "*", ".orphans"))),
        unwrap(10), mutable(11),
        local("OrphanageTracker::remove", ("mut", at(result(12), "*")), stream),
        ("drop", result(11)), unlock, local("StreamSlots::release", borrow(SELF), stream),
    )
    ready = ("construct", MODULE + "SlotState", "Ready", ("construct", "std::result::Result", "Ok", response))
    waiting = taken + (("branch", result(8), "Waiting"),) + replace + (("write", destination, ready), unlock)
    waker = at(result(8), "Waiting", 0)
    # Drop elaboration switches on the old tag again. The symbolic graph
    # conservatively forgets tags across calls, so require every suffix.
    for tag in ("Ready", "Free", "Orphaned", "Waiting"):
        cleanup = (("branch", result(8), tag),)
        if tag != "Waiting":
            cleanup += (("drop", result(8)),)
        yield orphan + cleanup + (("drop", response), ("return", True))
        yield waiting + (("branch", waker, "None"),) + cleanup + (("return", True),)
        yield waiting + (("branch", waker, "Some"), core("task::Waker::wake", at(waker, "Some", 0))) + cleanup + (
            ("return", True),)


def ownership_paths(inventory):
    units = inventory["profiles"][0]["definitions"]
    hashes = {u["source_receipt"]["def_path"]: u["source_receipt"]["def_hash"] for u in units}
    checks = []
    for name, expected in (("StreamSlots::submit", submit),
                           ("StreamSlots::submit_keyspace", lambda: submit(True)),
                           ("StreamSlots::complete", complete), (POLL, poll), (DROP, cancel), (STREAM + "release", release),
                           (STREAM + "poll_response", poll_response)):
        unit, = [u for u in units if u["qualified_name"].endswith(MODULE + name)]
        graph = unit["source_receipt"]["effects"]
        trace = trace_effects(graph)
        returned = [p for p in trace["paths"] if p["returned"]]
        matched = (Counter(path["events"] for path in returned) == Counter(expected())
                   and all(hashes.get(b["callee"]) == b["def_hash"] for b in graph["blocks"]
                           if b.get("crate") == "scylla"))
        checks.append(dict(method=unit["qualified_name"], target_id=unit["target_id"],
                           unit_fingerprint=unit["unit_fingerprint"], graph=trace["graph_fingerprint"],
                           returns=[p["blocks"] for p in returned],
                           nonreturning=len(trace["paths"]) - len(returned), passed=matched))
    return {"scope": "normal returning MIR paths, symbolic calls", "checks": checks,
            "passed": all(c["passed"] for c in checks)}
