"""Bind the optional lifetime monitor to the per-generation cancellation proof."""

import json
from pathlib import Path

from cpp_contracts.rust_frontend.refinement import make_obligations
from cpp_contracts.shared.schema import canonical_digest
from cpp_contracts.verification.check import file_hash
from cpp_contracts.verification.temporal import ProgressClaim, verify_progress_model
from cpp_contracts.verification.trace import check_concrete_progress
from cpp_contracts.verification.transfer import verify_transfer

from async_paths import require
from cancellation_refinement import BASE, LIBRARY
from orphan_evidence import retirement_paths
from request_refinement import Relation, environment, library

HERE = Path(__file__).parent
ORDER = "Under the tracker mutex, first returns the earliest live timestamp, breaking ties by ID."
TIME = "All participants read the same monotonic Tokio clock. Elapsed and saturated subtraction are exact."
SERVICE = "A signal persists until consumed. Timer service and resumed watchdog polls reach a locked observation."
RUN = ("For the numerical bound, arm bounds snapshot-to-timer and notification delay. "
       "Poll bounds delay from readiness to a locked observation. Cleanup bounds the final suffix.")
CLAIMS = (
    ProgressClaim("due", "Expiry is inclusive and never earlier than the oldest lifetime.",
                  {"age": TIME}, {"age": "premature"}),
    ProgressClaim("earliest", "The selected sleep never needs a later deadline than a tracked orphan.",
                  {"order": ORDER, "age": TIME}, {"order": "newest"}),
    ProgressClaim("covers", "One due orphan suffices to trigger a locked expiry observation.",
                  {"order": ORDER}, {"order": "newest"}),
    ProgressClaim("bound", "A pending generation retires by insertion + limit + arm + poll + cleanup.",
                  {"order": ORDER, "age": TIME, "service": SERVICE, "bounds": RUN}, {"order": "newest"}),
    ProgressClaim("retirement", "A late release or connection teardown retires the generation.",
                  {"service": SERVICE, "policy": "Closure needs no aggregate count when a lifetime is enabled.",
                   "owner": "Late handlers finish. After closure all remaining owners eventually relinquish storage."},
                  {"policy": "count_only"}),
)
FAIR = {
    "clock": "Even with no peer service, the monotonic clock eventually reaches the finite deadline.",
    "signal": "The inserting task finishes unlocking and notifying. The runnable monitor gets its wake.",
    "timer": "Timer service eventually wakes a sleeper whose requested delay has elapsed.",
    "scheduler": "The live router and each runnable child get polls. Each poll returns or suspends.",
    "locks": "Tracker and slot locks eventually succeed, including earlier slots in the shutdown scan.",
    "release": "A winning late handler finishes its finite unlocked suffix.",
    "teardown": "After closure, all remaining borrows end and owners eventually drop their references.",
}


def _relation():
    premises = {k: library(v) for k, v in LIBRARY.items()}
    premises.update({k: environment(v) for k, v in {**BASE, **FAIR}.items()})
    premises.update(
        index=library(ORDER), time=library(TIME),
        notification=library("One Notify waiter. notify_one wakes that waiter or stores one permit. "
                             "Further signals may coalesce. Registration retains concurrent notifications."),
        tasks=library("TryJoin polls both children until an error, then forwards that error. "
                      "FuturesUnordered schedules ready children. try_collect propagates the first error."),
    )
    graph = Relation(premises)
    add = graph.add
    # Begin at the committed insert. Before the chosen deadline any number
    # of earlier timer rounds, coalesced signals and other IDs can intervene.
    add("start", "tracked", "aging", "insert")
    graph.wait("aging", "clock", "before-deadline")
    add("aging", "deadline", "due", "clock")
    # The watcher is already active, has an empty snapshot awaiting a
    # signal, or is waiting on an earlier timer. No later insert can
    # postpone the deadline. The separate arithmetic proof covers this cut.
    add("due", "active", "runnable", "monitor")
    add("due", "empty-snapshot", "notified", "notify")
    add("due", "armed", "timer", "monitor")
    graph.wait("notified", "signal", "not-delivered")
    add("notified", "delivered", "runnable", "notification")
    graph.wait("timer", "timer", "timer-delay")
    add("timer", "timer-ready", "runnable", "timer")
    graph.wait("runnable", "scheduler", "not-polled")
    add("runnable", "poll", "inspect", "monitor")
    graph.wait("inspect", "locks", "tracker-busy")
    add("inspect", "zero-remaining", "expired", "age")
    add("expired", "orphan-error", "joined", "monitor")
    add("joined", "forward-error", "closing", "join")
    for state in ("aging", "due", "notified", "timer", "runnable", "inspect"):
        add(state, "matching-response", "late", "resolve")
        add(state, "other-failure", "closing", "router")
    graph.wait("late", "locks", "late-handler-blocked")
    add("late", "remove", "clear", "remove")
    graph.wait("clear", "release", "descheduled")
    add("clear", "release-bit", "released", "clear")
    graph.wait("closing", "locks", "scan-blocked")
    add("closing", "fail-all", "closed", "shutdown")
    graph.wait("closed", "teardown", "owner-retained")
    add("closed", "last-arc", "destroyed", "storage")
    ends = ["released", "destroyed"]
    return graph.finish("lifetime", ["start"], ends, ends)


def verify_retirement(driver, lock, output, tools):
    context = [HERE / f for f in ("orphan_progress.py", "orphan_evidence.py", "cancellation_refinement.py",
                                   "request_evidence.py", "async_paths.py", "ownership.py", "slot_layout.py",
                                   "progress_plan.py")]
    model = verify_progress_model(HERE / "Orphan.antt", CLAIMS, lock, output / "age", tools, context=context)
    require(model["passed"], "orphan age model failed")

    def derive():
        sources, binding = retirement_paths(driver)
        digests = {p.name: file_hash(p) for p in context}
        digests.update(age=canonical_digest(model), evidence=canonical_digest(binding))
        return dict(_relation(), sources=sources, tools=digests)

    spec = make_obligations(**derive())
    require(check_concrete_progress(spec, "lifetime")["status"] == "checked", "no retirement continuation")
    omitted = {k: check_concrete_progress(spec, "lifetime", omit=[k]) for k in FAIR}
    for key, witness in omitted.items():
        require(witness["status"] == "violated" and witness["cycle"]
                and set(witness["justice"]) == FAIR.keys() - {key}, "missing omission cycle for " + key)
    result = verify_transfer(spec, lock, output / "lifetime", tools, derive=derive)
    (output / "paths.json").write_text(json.dumps(retirement_paths(driver)[1], indent=2) + "\n")
    report = dict(source_revision=driver["source_revision"], model=canonical_digest(model), omitted=omitted,
                  transfer=canonical_digest(result), premises=spec["premises"], passed=result["passed"],
                  outcome="conditional" if result["passed"] else result["status"])
    (output / "binding.json").write_text(json.dumps(report, indent=2) + "\n")
    return report
