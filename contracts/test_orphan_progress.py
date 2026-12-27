"""Exercise real compiler paths before source receipt or digest validation."""

from copy import deepcopy

from async_paths import require
from orphan_evidence import ROLES, _routes, select
from ownership import DROP, ownership_paths
from request_evidence import selected
from test_paths import altered


def check_orphan_rejections(inventory):
    units = {**selected(inventory), **select(inventory)}
    _routes(units)
    rejected = {}

    def check(label, role, change):
        altered = deepcopy(units[role])
        change(altered["source_receipt"])
        try:
            _routes({**units, role: altered})
        except ValueError as exc:
            rejected[label] = str(exc)
            return
        raise AssertionError("accepted " + label)

    def alter_call(name, update):
        def change(receipt):
            graph, = receipt["coroutines"] or [receipt["effects"]]
            block, = [b for b in graph["blocks"] if b.get("callee") == name]
            update(block)
        return change

    def repoll(index):
        def change(receipt):
            frame, = receipt["coroutines"]
            suspend = [b for b in frame["blocks"] if b["kind"] == "suspend"][index]
            old = suspend["resume"]
            suspend["resume"] = suspend["block"]
            suspend["successors"][suspend["successors"].index(old)] = suspend["block"]
        return change

    def skip(b):
        b.update(kind="goto", successors=[b["normal"]])
        for k in ("args", "callee", "crate", "def_hash", "dest"):
            b.pop(k, None)

    check("lost wake", "notify", alter_call("tokio::sync::Notify::notify_one", skip))
    check("newest instead of oldest", "age",
          alter_call("std::collections::BTreeSet::<T, A>::first", lambda b: b.update(callee="last")))
    check("reversed age", "age",
          alter_call("std::time::Duration::saturating_sub", lambda b: b["args"].reverse()))
    check("count only", "join", alter_call(ROLES["monitor"], lambda b: b.update(callee=ROLES["count"])))
    check("changed limit", "join", alter_call(ROLES["monitor"], lambda b: b["facts"]["args"].reverse()))
    check("unconditional expiry", "monitor",
          alter_call("std::time::Duration::is_zero", lambda b: b.update(callee="always")))
    check("sleep full limit again", "monitor",
          alter_call("tokio::time::sleep", lambda b: b["facts"].update(args=[{"copy": [4]}])))
    for role in ("monitor", "join", "router"):
        frame, = units[role]["source_receipt"]["coroutines"]
        for i in range(sum(b["kind"] == "suspend" for b in frame["blocks"])):
            check(f"{role} lost repoll {i}", role, repoll(i))
    # Move the actual clear into the orphaning path in place of insertion.
    changed, insert = altered(inventory, DROP, "OrphanageTracker::insert")
    _, clear = altered(inventory, DROP, "StreamSlots::release")
    insert.update({k: clear[k] for k in ("args", "callee", "def_hash", "statements")})
    require(not ownership_paths(changed)["passed"], "accepted a premature clear")
    rejected["early clear"] = "ownership mismatch"
    require(len(rejected) == 13, "missing lifetime control")
    return rejected
