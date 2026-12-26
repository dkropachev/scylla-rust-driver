"""Check lifetime configuration, atomic snapshots, notification and monitor repolls."""

from cpp_contracts.rust_frontend.effects import at, result, trace_effects
from cpp_contracts.rust_frontend.refinement import rust_source
from cpp_contracts.rust_frontend.suspension import _await_paths

from async_paths import FRAME, RESULT, check_paths, require, yields
from cancellation_refinement import NET, TRACKER, _inspect
from ownership import SELF, UNIT, borrow, core, lock, some, unwrap
from request_evidence import SLOTS, body_source

ROLES = {
    "host": NET + "ConnectionConfig::to_host_connection_config",
    "config": NET + "RouterConfig::new",
    "join": NET + "Connection::orphaner",
    "count": NET + "Connection::count_old_orphans",
    "old": SLOTS + "old_orphans_count",
    "range": TRACKER + "::orphans_older_than",
    "monitor": SLOTS + "expire_orphan",
    "age": SLOTS + "remaining_lifetime",
    "notify": SLOTS + "notify_orphan",
}
# The older count-only branch still runs first in try_join. Retain its
# reviewed implementation, including the parts opaque to effects tracing.
AGGREGATE = {
    "count": "2e123cb3d894df9dca1bfdc5ae1b4c2e92666e33f14dfc36e0db4f83937723dd",
    "old": "c8d78d36cd37bc90c38982d34bf8c46813ee684fa191e19921e963fe34559329",
    "range": "7d72ec18eeeef8e33e34c7ba44da9c7cad9f39507728f0acf17b6194e9fb4502",
}
STREAMS = borrow(at(FRAME, 0))
LIMIT = at(FRAME, 1)
SIGNAL = "tokio::sync::Notify::"
ONCE = "std::sync::OnceLock::<T>::"


def _effects(unit):
    trace = trace_effects(unit["source_receipt"]["effects"])
    require(trace["status"] == "observed" and all(p["returned"] for p in trace["paths"]),
            "missing return path")
    return [p["events"] for p in trace["paths"]]


def _configuration(units):
    for role, name, index in (("host", "HostConnectionConfig", 13), ("config", "RouterConfig", 3)):
        path, = _effects(units[role])
        kind, value = path[-1]
        require(kind == "return" and value[:3] == ("construct", NET + name, name)
                and value[3 + index] == at(SELF, "*", ".orphan_lifetime"),
                "lost orphan lifetime at " + name)


def _age(units):
    # From the locked ordered index all the way through saturated
    # subtraction. In particular elapsed() must run under this guard.
    head = (
        lock(("ref", at(SELF, "*", ".orphans"))), unwrap(0),
        core("ops::Deref::deref", ("ref", result(1))),
        ("call", "alloc", "std::collections::BTreeSet::<T, A>::first",
         ("ref", at(result(2), "*", ".by_orphaning_times"))),
        core("ops::Try::branch", result(3)),
    )
    unlock = ("drop", result(1))
    empty = head + (
        ("branch", result(4), "Break"),
        core("ops::FromResidual::from_residual", at(result(4), "Break", 0)), unlock, ("return", result(6)))
    age = head + (
        ("branch", result(4), "Continue"),
        ("call", "tokio", "tokio::time::Instant::elapsed", ("ref", at(result(4), "Continue", 0, "*", 0))),
        core("time::Duration::saturating_sub", ("arg", 2), result(6)), unlock, ("return", some(result(7))))
    require(set(_effects(units["age"])) == {empty, age}, "wrong locked age check")

    read = ("call", "std", ONCE + "get", ("ref", at(SELF, "*", ".orphan_inserted")))
    wake = ("call", "tokio", SIGNAL + "notify_one", borrow(at(result(0), "Some", 0)))
    require(set(_effects(units["notify"])) == {(read, ("branch", result(0), "Some"), wake, UNIT),
                                              (read, ("branch", result(0), "None"), UNIT)},
            "lost orphan notification")


def _monitor(path, frame):
    empty, timer = yields(frame)
    signal = path.call("std", ONCE + "get_or_init", ("ref", at(FRAME, 0, "*", ".orphan_inserted")),
                       ("function", SIGNAL + "new"))
    wait = path.call("scylla", ROLES["age"], STREAMS, LIMIT)
    if path.branch(wait, "Some", "None") == "None":
        future = path.call("tokio", SIGNAL + "notified", borrow(signal))
        suspend, name = empty, "empty"
    else:
        delay = at(wait, "Some", 0)
        if path.branch(path.core("time::Duration::is_zero", ("ref", delay)), True, False):
            error = ("construct", "errors::BrokenConnectionErrorKind", "OrphanLifetimeExceeded", LIMIT)
            code = path.core("convert::Into::into", error)
            path.finish(("return", ("construct", RESULT, "Err", code)))
            return "expired"
        future = path.call("tokio", "tokio::time::sleep", delay)
        suspend, name = timer, "timer"
    if path.poll(future, suspend) is None:
        return name + "-pending"
    require(path.index == len(path.events) and path.path["restart"] == 1 and not path.path["changed"],
            "watcher must recheck the index on every wake")
    return name + "-recheck"


def _join(path, frame):
    disabled, enabled = yields(frame)
    count = path.call("scylla", ROLES["count"], STREAMS)
    if path.branch(LIMIT, "None", "Some") == "None":
        result = path.poll(count, disabled)
        if result is None:
            return "default-pending"
        path.finish(("return", result))
        return "default-result"
    expiry = path.call("scylla", ROLES["monitor"], STREAMS, at(LIMIT, "Some", 0))
    pair = path.call("futures_util", "futures::future::try_join", count, expiry)
    result = path.poll(pair, enabled)
    if result is None:
        return "pending"
    if path.propagate(result) is None:
        return "failed"
    path.finish(("return", ("construct", RESULT, "Ok", ("tuple",))))
    return "completed"


def _routes(units):
    _configuration(units)
    _age(units)
    result = {}
    for role in ("router", "join", "monitor", "count"):
        frame, = units[role]["source_receipt"]["coroutines"]
        links = _await_paths(frame, direct_drop=False)
        require(links["status"] == "linked", "missing " + role + " repoll")
        result[role] = {"awaits": links["states"]}
        if role in ("monitor", "join"):
            classify, expected = {
                "monitor": (_monitor, {"empty-pending", "empty-recheck", "timer-pending", "timer-recheck", "expired"}),
                "join": (_join, {"default-pending", "default-result", "pending", "failed", "completed"}),
            }[role]
            paths = check_paths(frame, lambda p: classify(p, frame), expected)
            require(paths["passed"], paths["reason"])
            result[role]["paths"] = paths
    return result


def select(inventory):
    units = {}
    for role, name in ROLES.items():
        units[role], = [u for u in inventory["profiles"][0]["definitions"]
                        if u["source_receipt"]["def_path"] == name]
        body_source(units[role])
        if role in AGGREGATE:
            require(units[role]["freshness"]["source_fingerprint"] == AGGREGATE[role],
                    "unreviewed count monitor")
    return units


def retirement_paths(inventory):
    # Reuse the checked queue, frame destruction, tracker updates, slot
    # locking and router failure scan from the generation proof.
    _, units, _, rules, evidence = _inspect(inventory)
    units.update(select(inventory))
    routes = _routes(units)
    require(rules["drop", "Waiting", False].insert and not rules["drop", "Waiting", False].releases
            and rules["resolve", "Orphaned", False].remove and rules["resolve", "Orphaned", False].releases == 1
            and rules["shutdown", "Orphaned", False].slot == "Orphaned"
            and not rules["shutdown", "Orphaned", False].releases, "invalid reservation handoff")
    return ({role: rust_source(inventory, unit) for role, unit in units.items()},
            {"routes": routes, "cancellation": evidence})
