"""Check shared/exclusive admission, stream ownership and release in ordinary driver MIR."""

from cpp_contracts.rust_frontend.effects import at, result, trace_effects
from cpp_contracts.rust_frontend.suspension import trace_poll_paths

from async_paths import FRAME, RESULT, SENDER, Path, require, yields
from ownership import SELF, UNIT, borrow, core, lock, mutable, unwrap
from synchronization import MODULE

CONN = "network::connection::Connection::"
ORDER = MODULE + "KeyspaceOrder"
ORDERED = {
    "ordered_send": CONN + "send_keyspace_request",
    "ordered_slots": MODULE + "StreamSlots::submit_keyspace",
    "ordered_use": CONN + "use_keyspace",
    **{"keyspace_" + role: ORDER + "::" + role for role in ("new", "acquire", "register", "received", "close")},
}
SIZE = ("usize", 32769)
PERMITS = ("ref", at(SELF, "*", ".permits"))
TABLE = ("ref", at(SELF, "*", ".in_flight"))
ID = ("arg", 2)
ACCESS = ("arg", 3)
SEMAPHORE = "tokio::sync::Semaphore::"
MAP = "std::collections::HashMap::<K, V, S, A>::"


def _map(units):
    def check(role, *expected):
        graph = units["keyspace_" + role]["effects"]
        trace = trace_effects(graph)
        actual = [p["events"] for p in trace["paths"] if p["returned"]]
        require(trace["status"] == "observed" and len(actual) == len(expected)
                and set(actual) == set(expected), "wrong keyspace " + role)

    check("new", (("call", "tokio", SEMAPHORE + "new", SIZE),
                  ("call", "alloc", "std::sync::Arc::<T>::new", result(0)),
                  ("call", "std", "std::collections::HashMap::<K, V>::new"),
                  ("call", "std", "std::sync::Mutex::<T>::new", result(2)),
                  ("return", ("construct", ORDER, "KeyspaceOrder", result(1), result(3)))))
    deref = core("ops::Deref::deref", PERMITS)
    register = (lock(TABLE), unwrap(0), deref, ("call", "tokio", SEMAPHORE + "is_closed", borrow(result(2))))
    check("register",
          (*register, ("branch", result(3), True), ("drop", result(1)), ("drop", ACCESS), UNIT),
          (*register, ("branch", result(3), False), mutable(1),
           ("call", "std", MAP + "insert", ("mut", at(result(5), "*")), ID, ACCESS),
           core("option::Option::<T>::is_none", ("ref", result(6))), ("branch", result(7), True),
           ("drop", result(6)), ("drop", result(1)), UNIT))

    # The full-capacity branch can only skip an unrelated response. The
    # registration precedes the channel handoff to the writer on this same
    # router task. A matching frame follows that write by the peer contract.
    read = (deref, ("call", "tokio", SEMAPHORE + "available_permits", borrow(result(0))))
    full = ("Eq", result(1), SIZE)
    check("received", (*read, ("branch", full, True), UNIT),
          (*read, ("branch", full, False), lock(TABLE), unwrap(3), mutable(4),
           ("call", "std", MAP + "remove", ("mut", at(result(5), "*")), ("ref", ID)),
           ("drop", result(4)), core("mem::drop", result(6)), UNIT))
    check("close", (deref, ("call", "tokio", SEMAPHORE + "close", borrow(result(0))),
                    lock(TABLE), unwrap(2), mutable(3), core("mem::take", ("mut", at(result(4), "*"))),
                    ("drop", result(3)), core("mem::drop", result(5)), UNIT))


def _acquire(p, frame):
    kind = p.branch(at(FRAME, 1), "Use", "Prepare")
    count = ("cast", "usize as u32", "u32", SIZE) if kind == "Use" else ("u32", 1)
    permits = p.core("clone::Clone::clone", ("ref", at(FRAME, 0, "*", ".permits")))
    future = p.call("tokio", SEMAPHORE + "acquire_many_owned", permits, count)
    outcome = p.poll(future, yields(frame)[0])
    if outcome is not None:
        p.finish(("return", outcome))
    return kind, outcome is not None


def _send(p, frame):
    order, queue, reply = yields(frame)
    owner = borrow(at(FRAME, 0))
    request = p.propagate(p.call("scylla", CONN + "serialize_request", owner,
                                 borrow(at(FRAME, 1)), True, at(FRAME, 3)))
    if request is None:
        return "encode-error"
    router = p.core("ops::Deref::deref", ("ref", at(FRAME, 0, "*", ".router_handle")))
    streams = at(router, "*", ".streams")

    def granted(outcome, number):
        closure = frame["def_path"] + "::{closure#"
        closed = ("closure", closure + "0}", borrow(router))
        handler = ("closure", closure + str(number) + "}", ("ref", closed))
        return p.propagate(p.core("result::Result::<T, E>::map_err", outcome, handler))

    acquire = p.call("scylla", ORDERED["keyspace_acquire"], ("ref", at(streams, ".keyspace")), at(FRAME, 2))
    ready = p.poll(acquire, order)
    if ready is None:
        return "ordering"
    access = granted(ready, 1)
    if access is None:
        return "admission-closed"
    ready = p.poll(p.call("tokio", SENDER + "reserve", ("ref", at(router, "*", ".submit_channel"))), queue)
    if ready is None:
        return "queue"
    permit = granted(ready, 2)
    if permit is None:
        return "writer-closed"
    submission = p.call("scylla", ORDERED["ordered_slots"], ("ref", streams), permit, request, access)
    exhausted = ("construct", "errors::RequestAttemptError", "UnableToAllocStreamId")
    response = p.propagate(p.core("option::Option::<T>::ok_or", submission, exhausted))
    if response is None:
        return "exhausted"
    ready = p.poll(response, reply)
    if ready is None:
        return "waiting"
    value = p.propagate(ready)
    if value is None:
        return "broken"
    parsed = p.propagate(p.call("scylla", CONN + "parse_task_response", owner, value,
                                ("construct", "std::option::Option", "None")))
    if parsed is None:
        return "parse-error"
    p.finish(("return", ("construct", RESULT, "Ok", parsed)))
    return "success"


def inspect_order(units):
    _map(units)
    records = {}
    for role, decode, expected in (
        ("keyspace_acquire", _acquire, {(k, r) for k in ("Use", "Prepare") for r in (True, False)}),
        ("ordered_send", _send, {"encode-error", "ordering", "admission-closed", "queue", "writer-closed",
                                 "exhausted", "waiting", "broken", "parse-error", "success"}),
    ):
        frame, = units[role]["coroutines"]
        trace = trace_poll_paths(frame)
        require(trace["status"] == "observed", "unknown " + role)
        routes = [(decode(Path(row), frame), row["blocks"]) for row in trace["paths"]]
        require({route for route, _ in routes} == expected and len(routes) == len(expected), "missing " + role)
        records[role] = routes
    use, = units["ordered_use"]["coroutines"]
    trace = trace_poll_paths(use)
    require(trace["status"] == "observed" and len(trace["paths"]) == 6, "unknown USE")
    for row in trace["paths"]:
        e = row["events"]
        require(e[13][:4] == ("call", "scylla", ORDERED["ordered_send"], borrow(at(FRAME, 0)))
                and e[13][4][1][:4] == ("construct", "scylla_cql::frame::request::Query", "Query",
                                        ("construct", "std::borrow::Cow", "Owned", result(5)))
                and e[13][5:] == (("construct", MODULE + "KeyspaceRequest", "Use"), False)
                and e[14][2:] == ("std::future::IntoFuture::into_future", result(13)), "unordered USE")
    return records
