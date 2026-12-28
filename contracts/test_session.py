"""Negative controls for session source correspondence and missing service."""

from copy import deepcopy

from cpp_contracts.rust_frontend.interference import async_constructor
from cpp_contracts.verification.finite import check_invariant, check_leads_to

from async_paths import require
from setup_paths import ABORT_GUARD, LOCK_REGISTRY
from session_paths import (
    ADMIT, CLUSTER, DROP, ENTER, FETCH, GATE, GUARD, PUSH, SESSION, TASKS, TRACK, TRACKER,
    admission, guard_paths, last_drop, pager, registrations, shutdown, tracker,
)


def controls(receipts):
    errors = {}

    def reject(label, message, check):
        try:
            check()
        except ValueError as error:
            require(message in str(error), f"wrong rejection of {label}: {error}")
            errors[label] = str(error)
        else:
            raise AssertionError("accepted " + label)

    def change(name):
        return {**receipts, name: deepcopy(receipts[name])}

    def calls(graph, name):
        return [b for b in graph["blocks"] if b.get("callee") == name]

    for index, label in enumerate(("lose-fast-reject", "admit-after-close")):
        bad = change(ADMIT)
        g = bad[ADMIT]["effects"]
        check = calls(g, TRACKER + "is_closed")[index]
        test = g["blocks"][check["normal"]]
        arm, = test["cases"]
        arm["target"], test["otherwise"] = test["otherwise"], arm["target"]
        test["successors"].reverse()
        reject(label, "changed shutdown race", lambda: admission(bad))

    for table in ("poll_blocks", "drop_blocks"):
        name = SESSION + "refresh_metadata"
        frame = deepcopy(async_constructor(receipts[name]))
        for block in frame[table]:
            if block.get("drop_type") == GUARD:
                block.update(kind="goto", successors=[block["normal"]])
        reject("leak-" + table, "guard leaked", lambda: guard_paths(frame))
    frame = deepcopy(async_constructor(receipts[SESSION + "refresh_metadata"]))
    calls({"blocks": frame["poll_blocks"]}, ENTER)[0]["callee"] = "skip"
    reject("no-admission", "bypassed admission", lambda: guard_paths(frame))

    for name, callee, label in (
        (SESSION + "shutdown", GATE + "wait_idle", "skip-drain"),
        (SESSION + "shutdown_forced", GATE + "close", "leave-admission-open"),
        (SESSION + "shutdown_timeout", SESSION + "shutdown_forced", "ignore-expiry"),
        (TASKS + "stop_all", TRACKER + "wait", "skip-join"),
    ):
        frame = deepcopy(async_constructor(receipts[name]))
        calls(frame, callee)[0]["callee"] = "skip"
        reject(label, "unexpected arguments", lambda: shutdown(name, frame))

    for name, callee, label in (
        (TASKS + "stop_all_no_wait", "tokio::task::AbortHandle::abort", "leave-running"),
        (TASKS + "spawn_blocking", TRACKER + "spawn_blocking", "untracked-locator"),
        (TRACK, TRACKER + "spawn", "untracked-worker"),
        (TRACK, ABORT_GUARD + "new", "unguarded-worker"),
        (LOCK_REGISTRY, "std::result::Result::<T, E>::unwrap_or_else", "lost-poison-recovery"),
        (DROP, TASKS + "stop_all_no_wait", "drop-without-stop"),
    ):
        bad = change(name)
        calls(bad[name]["effects"], callee)[0]["callee"] = "skip"
        reject(label, "unexpected arguments", lambda: last_drop(bad[DROP]["effects"]) if name == DROP else tracker(bad))
    bad = change(PUSH)
    predicate = bad[PUSH]["effects"]["closures"][0]["effects"]
    calls(predicate, "tokio::task::AbortHandle::is_finished")[0]["callee"] = "is_live"
    reject("discard-live-handle", "unexpected arguments", lambda: tracker(bad))
    bad = change(CLUSTER)
    launch = calls(async_constructor(bad[CLUSTER]), TRACK)[1]
    launch["facts"]["args"][1] = launch["facts"]["args"][0]
    reject("detach-metadata", "detached cluster worker", lambda: registrations(bad))
    bad = change(FETCH)
    calls(async_constructor(bad[FETCH]), ADMIT)[0]["callee"] = "bypass"
    reject("admit-late-page", "unexpected arguments", lambda: pager(bad))
    return errors


def witnesses():
    """Generate actual bad interleavings and repeatable non-progress cycles."""
    results = {}
    # Start, prechecked, tentative token, accepted, disposed/rejected.
    # race records an admission made with close already visible.
    def race(state):
        closed, phase, late = state
        yield "close", (True, phase, late)
        if phase == 0:
            yield "precheck", (closed, 4 if closed else 1, late)
        elif phase == 1:
            yield "token", (closed, 2, late)
        elif phase == 2:
            if closed and not broken:
                yield "withdraw", (True, 4, False)
            else:
                yield "admit", (closed, 3, closed)
        elif phase == 3:
            yield "release", (closed, 4, late)

    for broken in (False, True):
        check = check_invariant((False, 0, False), race,
                                lambda s: "late admission" if s[2] else None, limit=16)
        if broken:
            require(check["status"] == "violated" and check["trace"][-1][1] == "admit", "no race witness")
            results["admit-after-close"] = check
        else:
            require(check["status"] == "closed", "unsafe admission")

    # The executor services every requested abort. With the handle
    # missing from the registry, a worker waiting on a silent peer
    # never gets such a request, even on a fair scheduler.
    for lost in (False, True):
        states = {
            "open": [("spawn", "running"), ("stop", "empty")],
            "running": [("stop", "detached" if lost else "aborted")],
            "aborted": [("drop", "empty"), ("no-poll", "aborted")],
            "detached": [("pending-peer", "detached")],
            "empty": [("stop", "empty"), ("reject-spawn", "empty")],
        }
        closure = check_invariant("open", states.__getitem__, lambda _: None, limit=5)
        check = check_leads_to(closure, lambda s: s in ("aborted", "detached"), lambda s: s == "empty",
                               {"executor": lambda s, event, t: event != "no-poll"})
        if lost:
            require(check["status"] == "violated" and check["cycle"] == [("detached", "pending-peer", "detached")],
                    "missing live worker witness")
            results["leave-running"] = check
        else:
            require(check["status"] == "checked", "registered worker survived stop")

    # One token and one worker suffice to make waiting forever observable.
    # Force skips the caller. Both modes wait for the worker and any job.
    for mode in ("graceful", "forced", "pager", "timeout"):
        order = {
            "graceful": ("caller", "abort", "worker", "blocking", "join"),
            "forced": ("abort", "worker", "blocking", "join"),
            "pager": ("read-or-drop", "worker"),
            "timeout": ("timer", "abort", "worker", "blocking", "join"),
        }[mode]

        def steps(i):
            yield "stall", i
            if i < len(order):
                yield order[i], i + 1

        closure = check_invariant(0, steps, lambda _: None, limit=len(order) + 1)
        justice = {item: (lambda s, event, t, i=i: s != i or t != i) for i, item in enumerate(order)}

        def progress(premises):
            return check_leads_to(closure, lambda s: s == 0, lambda s: s == len(order), premises)

        require(progress(justice)["status"] == "checked", "no fair progress")
        for i, service in enumerate(order):
            omitted = progress({k: v for k, v in justice.items() if k != service})
            require(omitted["status"] == "violated" and omitted["cycle"][0] == (i, "stall", i),
                    "no stall for " + service)
            results[mode + "-" + service] = omitted
    return results
