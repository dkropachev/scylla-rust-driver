"""Match promoted coroutine paths against the submission and retry protocols."""

from cpp_contracts.rust_frontend.effects import at, result
from cpp_contracts.rust_frontend.suspension import trace_poll_paths
from cpp_contracts.shared.schema import canonical_digest

FRAME = ("arg", 1)
HANDLE = at(FRAME, 0)
ROUTER = ("ref", at(HANDLE, "*"))
CHANNEL = ("ref", at(HANDLE, "*", ".submit_channel"))
SENDER = "tokio::sync::mpsc::Sender::<T>::"
SUBMIT = "network::connection::RouterHandle::submit"
RESULT = "std::result::Result"
SET = "futures::stream::FuturesUnordered::<Fut>::"
SPEC = "policies::speculative_execution::"
ZERO = ("usize", 0)


def require(condition, message):
    if not condition:
        raise ValueError(message)


class Path:
    """Consume each observed event once, preserving original result indices."""

    def __init__(self, path):
        self.path = path
        self.events = [(i, e) for i, e in enumerate(path["events"]) if e[0] != "drop-site"]
        self.index = 0

    def next(self):
        i, event = self.events[self.index]
        self.index += 1
        return i, event

    def call(self, crate, name, *args):
        index, event = self.next()
        require(event == ("call", crate, name, *args), f"unexpected arguments or call at {name}")
        return result(index)

    def core(self, name, *args):
        return self.call("core", "std::" + name, *args)

    def branch(self, value, *options):
        _, event = self.next()
        require(event[:2] == ("branch", value) and any(type(event[2]) is type(x) and event[2] == x for x in options), "unexpected branch")
        return event[2]

    def finish(self, event):
        require(self.next()[1] == event and self.index == len(self.events), "unexpected path suffix")

    def poll(self, future, suspend, *, poll_fn="futures::Future::poll"):
        awaited = self.core("future::IntoFuture::into_future", future)
        pin = self.core("pin::Pin::<Ptr>::new_unchecked", ("mut", awaited))
        context = self.core("future::get_context", ("arg", 2))
        value = self.call("core", poll_fn, pin, ("mut", at(context, "*")))
        if self.branch(value, "Ready", "Pending") == "Pending":
            self.finish(("suspend", suspend))
            return None
        return at(value, "Ready", 0)

    def propagate(self, value):
        outcome = self.core("ops::Try::branch", value)
        if self.branch(outcome, "Continue", "Break") == "Break":
            error = self.core("ops::FromResidual::from_residual", at(outcome, "Break", 0))
            self.finish(("return", error))
            return None
        return at(outcome, "Continue", 0)


def yields(frame):
    return [b["block"] for b in frame["blocks"] if b["kind"] == "suspend"]


def queued(path, frame):
    wait, = yields(frame)
    future = path.call("tokio", SENDER + "reserve", CHANNEL)
    ready = path.poll(future, wait)
    if ready is None:
        return "waiting"
    handler = ("closure", frame["def_path"] + "::{closure#0}", ("ref", at(FRAME, 1)))
    converted = path.core("result::Result::<T, E>::map_err", ready, handler)
    permit = path.propagate(converted)
    if permit is None:
        return "closed"
    submitted = path.call("scylla", SUBMIT, ROUTER, permit, at(FRAME, 2))
    path.finish(("return", submitted))
    return "submitted"


def request(path, frame, inner):
    reserve, response = yields(frame)
    attempt = path.call("tokio", SENDER + "try_reserve", CHANNEL)
    if path.branch(attempt, "Ok", "Err") == "Ok":
        route = "direct"
        outcome = path.call("scylla", SUBMIT, ROUTER, at(attempt, "Ok", 0), at(FRAME, 1))
    else:
        route = "queued"
        handler = ("closure", frame["def_path"] + "::{closure#0}", ROUTER)
        if path.branch(at(attempt, "Err", 0), "Full", "Closed") == "Closed":
            error = path.core("ops::Fn::call", ("ref", handler), ("tuple",))
            converted = path.core("convert::Into::into", error)
            path.finish(("return", ("construct", RESULT, "Err", converted)))
            return "closed"
        task = ("coroutine", inner["def_hash"], HANDLE, handler, at(FRAME, 1))
        pinned = path.call("alloc", "std::boxed::Box::<T>::pin", task)
        outcome = path.poll(pinned, reserve)
        if outcome is None:
            return "waiting"
    handle = path.propagate(outcome)
    if handle is None:
        return route + "-rejected"
    ready = path.poll(handle, response)
    if ready is None:
        return route + "-pending"
    value = path.propagate(ready)
    if value is None:
        return route + "-failed"
    path.finish(("return", ("construct", RESULT, "Ok", value)))
    return route + "-resolved"


def check_paths(frame, classify, expected):
    trace = trace_poll_paths(frame)
    cases = []
    try:
        require(trace["status"] == "observed", "missing promoted paths")
        for p in trace["paths"]:
            cases.append({"route": classify(Path(p)), "blocks": p["blocks"], "digest": canonical_digest(p)})
        require({p["route"] for p in cases} == expected, "missing or unexpected protocol branch")
        reason = None
    except (IndexError, KeyError, ValueError, TypeError) as exc:
        reason = str(exc)
    return {"scope": "promoted MIR from entry to first backedge, suspension or return",
            "frame": frame["def_hash"], "fingerprint": trace["frame_fingerprint"],
            "paths": cases, "passed": reason is None, "reason": reason}


def submission_paths(outer, inner):
    routes = {f"{route}-{end}" for route in ("direct", "queued")
              for end in ("pending", "failed", "resolved", "rejected")}
    return [
        check_paths(outer, lambda p: request(p, outer, inner), routes | {"closed", "waiting"}),
        check_paths(inner, lambda p: queued(p, inner), {"waiting", "closed", "submitted"}),
    ]


def launch(path, tasks, retry):
    job = path.core("ops::FnMut::call_mut", ("mut", at(FRAME, 2)), ("tuple", retry))
    # Tracing's enabled and disabled branches both build a span. Require
    # the original future, the instrumented result and the same task set.
    while True:
        i, e = path.next()
        if e[:3] == ("call", "tracing", "tracing::Instrument::instrument"):
            require(len(e) == 5 and e[3] == job, "instrumented a different attempt")
            break
        if e[0] == "branch" and type(e[2]) is bool:
            continue
        require(e[0] == "call" and (e[1] in ("tracing", "tracing_core") or
                                   e[1:3] == ("core", "std::cmp::PartialOrd::le")), "unexpected launch effect")
    path.call("futures_util", SET + "push", ("ref", tasks), result(i))


def timer(path, interval):
    sleep = path.call("tokio", "tokio::time::sleep", interval)
    return path.call("futures_util", "futures::FutureExt::fuse", sleep)


def speculation(path, frame):
    suspend, = yields(frame)
    args = (("ref", at(FRAME, 0, "*")), ("ref", at(FRAME, 1, "*")))
    policy = SPEC + "SpeculativeExecutionPolicy::"
    budget = path.call("scylla", policy + "max_retry_count", *args)
    interval = path.call("scylla", policy + "retry_interval", *args)
    tasks = path.call("futures_util", SET + "new")
    launch(path, tasks, False)
    clock = path.core("pin::Pin::<Ptr>::new_unchecked", ("mut", timer(path, interval)))
    restart = path.events[path.index][0]

    def repeat(name, changes=()):
        require(path.index == len(path.events) and path.path["restart"] == restart and
                path.path["changed"] == changes, "unexpected loop or changed origins")
        return name

    item = path.call("futures_util", "futures::StreamExt::select_next_some", ("mut", tasks))
    choose = ("closure", frame["def_path"] + "::{closure#0}", ("mut", ("mut", clock)), ("mut", item))
    selection = path.call("futures_util", "futures::future::poll_fn", choose)
    ready = path.poll(selection, suspend)
    if ready is None:
        return "pending"
    if path.branch(ready, "_0", "_1") == "_0":
        granted = path.call("scylla", SPEC + "reserve_retry", ("mut", budget))
        if not path.branch(granted, True, False):
            return repeat("spent")
        launch(path, tasks, True)
        path.core("pin::Pin::<Ptr>::set", ("mut", clock), timer(path, interval))
        return repeat("launch")

    entry = at(ready, "_1", 0)
    exhausted = path.branch(entry, "Some", "None") == "None"
    last = ("construct", "std::option::Option", "None")
    if not exhausted:
        response = at(entry, "Some", 0)
        ignored = path.call("scylla", SPEC + "can_be_ignored", ("ref", response))
        if not path.branch(ignored, True, False):
            path.finish(("return", response))
            return "return-result"
        path.call("scylla", "utils::set_boxed", ("mut", last), response)
    route = "exhausted" if exhausted else "ignored"
    empty = path.call("futures_util", SET + "is_empty", ("ref", tasks))
    if path.branch(empty, True, False) and path.branch(("Eq", ZERO if exhausted else budget, ZERO), True, False):
        index, call = path.next()
        require(call[:4] == ("call", "core", "std::option::Option::<T>::map_or", last)
                and call[4][:3] == ("construct", RESULT, "Err"), "missing terminal result")
        path.finish(("return", result(index)))
        return route + "-done"
    return repeat(route + "-continue", ((budget, ZERO),) if exhausted else ())


def speculation_paths(frame):
    return check_paths(frame, lambda p: speculation(p, frame), {
        "pending", "spent", "launch", "return-result", "exhausted-done",
        "exhausted-continue", "ignored-done", "ignored-continue",
    })
