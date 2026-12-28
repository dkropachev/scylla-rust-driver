"""Negative controls on extracted operands and control flow, before freshness checks."""
from copy import deepcopy

from cpp_contracts.rust_frontend.suspension import trace_poll_paths
from async_paths import Path, require
from setup_paths import (
    CONN, HOST, LOCK_REGISTRY, NET, SSL, SPAWN, TRACK, callback, cleanup, handlers, inspect, opening,
)

AUTH = CONN + "perform_authenticate"
OPEN = NET + "open_connection"
ROUTER = CONN + "run_router"


def mutation_checks(graphs, features):
    rejected = {}

    def reject(label, action, diagnostic):
        try:
            action()
        except ValueError as error:
            require(diagnostic in str(error), f"{label}: wrong rejection {error}")
            rejected[label] = str(error)
        else:
            raise ValueError("accepted setup mutation: " + label)

    def call(frame, method):
        block, = [b for b in frame["blocks"] if b.get("callee", "").endswith(method)]
        return block

    def swap_branches(frame, index):
        tests = [b for b in frame["blocks"] if b.get("callee") == "std::ops::Try::branch"]
        switch = frame["blocks"][tests[index]["normal"]]
        a, b = switch["cases"]
        a["target"], b["target"] = b["target"], a["target"]
        switch["successors"][:2] = [a["target"], b["target"]]

    for name, label, index in (
        (AUTH, "ignored-start", 0), (AUTH, "ignored-response", 1),
        (AUTH, "ignored-challenge", 2), (AUTH, "ignored-success", 3),
        (CONN + "new_with_transport", "ignored-transport", 0),
        (ROUTER, "ignored-config", 0), (ROUTER, "ignored-openssl", 2), (ROUTER, "ignored-rustls", 3),
    ):
        frame = deepcopy(graphs[name])
        swap_branches(frame, index)
        reject(label, lambda: inspect(name, frame, features), "unexpected")

    for name, label, method in (
        (CONN + "new", "wrong-timeout", "tokio::time::timeout"),
        (CONN + "authenticate_while_live", "wrong-failure-receiver", "futures::future::select"),
        (AUTH, "wrong-session", "::evaluate_challenge"),
        (ROUTER, "wrong-peer", "tokio_rustls::TlsConnector::connect"),
        (SPAWN, "wrong-router", "BackgroundTasks::spawn"),
    ):
        frame = deepcopy(graphs[name])
        call(frame, method)["facts"]["args"].reverse()
        reject(label, lambda: inspect(name, frame, features), "unexpected arguments")

    for name, label, method in (
        (HOST, "lost-tls-provider", "::and_then"),
        (TRACK, "detached-router", "TaskTracker::spawn"),
        (LOCK_REGISTRY, "lost-registry-lock", "::unwrap_or_else"),
    ):
        graph = deepcopy(graphs[name])
        call(graph, method)["args"].reverse()
        reject(label, lambda: inspect(name, graph, features), "unexpected arguments")

    graph = deepcopy(graphs[SSL + "new_ssl"])
    call(graph, "::set_ip")["args"].reverse()
    reject("wrong-identity", lambda: inspect(SSL + "new_ssl", graph, features), "unexpected arguments")

    # Treat READY inside the challenge exchange as AUTH_SUCCESS.
    name = CONN + "authenticate_response"
    frame = deepcopy(graphs[name])
    dispatch, = [b for b in frame["blocks"] if not b["cleanup"] and b["kind"] == "switch"
                 and any(v.get("name") == "AuthSuccess" for a in b["facts"]["assignments"]
                         if isinstance(a.get("value"), dict) for v in a["value"].get("variants", []))]
    success, = [c for c in dispatch["cases"] if c["value"] == 4]
    dispatch["cases"].append({"value": 1, "target": success["target"]})
    dispatch["successors"].insert(-1, success["target"])
    reject("ready-in-auth", lambda: inspect(name, frame, features), "unexpected arguments")

    name = CONN + "send_sensitive_request"
    frame = deepcopy(graphs[name])
    call(frame, "::decode_response")["facts"]["args"][-1] = True
    reject("warning-echo", lambda: inspect(name, frame, features), "unexpected arguments")

    frame = deepcopy(graphs[AUTH])
    closure = frame["closures"][1]["effects"]
    call(closure, "::into")["args"][0] = {"copy": [2]}
    reject("callback-echo", lambda: handlers(AUTH, frame), "unexpected arguments")

    for name, label, owner in (
        (OPEN, "leaked-connection", CONN[:-2]),
        (AUTH, "leaked-session", "std::boxed::Box<dyn authentication::AuthenticatorSession>"),
    ):
        frame = deepcopy(graphs[name])
        block, = [b for b in frame["drop_blocks"] if not b["cleanup"] and b.get("drop_type") == owner]
        block.update(kind="goto", successors=[block["normal"]])
        reject(label, lambda: cleanup(frame), "lost saved owner")

    name = NET + "finish_setup"
    graph = deepcopy(graphs[name])
    switch, = [b for b in graph["blocks"] if not b["cleanup"] and b["kind"] == "switch"]
    some, = switch["cases"]
    some["target"], switch["otherwise"] = switch["otherwise"], some["target"]
    switch["successors"].reverse()
    reject("published-after-failure", lambda: inspect(name, graph, features), "unexpected")

    paths = trace_poll_paths(graphs[OPEN], budget=1_000_000)["paths"]
    success = next(p for p in paths if p["returned"] and any(e[:3] == ("call", "scylla", NET + "finish_setup") for e in p["events"])
                   and any(e[0] == "call" and e[2] == CONN + "register" for e in p["events"])
                   and any(e[0] == "call" and e[2] == CONN + "authenticate_while_live" for e in p["events"]))
    for stage in ("get_options", "startup", "authenticate_while_live", "register"):
        start, = [i for i, e in enumerate(success["events"]) if e[:3] == ("call", "scylla", CONN + stage)]
        changed = dict(success, events=success["events"][:start] + success["events"][-1:])
        reject("early-before-" + stage, lambda: opening(Path(changed), graphs[OPEN]), "unexpected")

    paths = trace_poll_paths(graphs[AUTH])["paths"]
    loop, = [p for p in paths if "restart" in p]
    stale = dict(loop, changed=())
    reject("stale-token", lambda: callback(Path(stale), graphs[AUTH]), "challenge must update")
    return rejected
