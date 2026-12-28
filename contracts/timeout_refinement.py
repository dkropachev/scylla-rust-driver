"""Transfer request-runner progress with separate timed and untimed premises."""

import json
from pathlib import Path

from cpp_contracts.rust_frontend.frame import verify_frame
from cpp_contracts.rust_frontend.refinement import check_obligations, make_obligations
from cpp_contracts.shared.schema import canonical_digest
from cpp_contracts.verification.check import file_hash
from cpp_contracts.verification.trace import check_concrete_progress
from cpp_contracts.verification.transfer import verify_transfer

from async_paths import require
from timeout_evidence import inspect_timeout

COMMON = {
    "live": "The caller reaches the runner and remains live. No abort, panic, poisoning or external cancellation.",
    "cooperative": "The finite segment, child-poll cost and service premises in POLL_WORK.md hold. "
                   "The executor retains checkpoint wakes across replacement and Pending races. "
                   "All synchronous callbacks and destructors finish, including history, tracing, metrics, "
                   "and acquisition of slot and orphan tracker locks during cancellation.",
    "scheduler": "A live runnable caller eventually runs with its current context.",
}
LIBRARY = {
    "rust": "Option::or prefers Some. Result, ArcSwap snapshots, Pin, Box, tracing and poll_fn preserve "
            "their arguments or results. Structural drop consumes owned fields once.",
    "semaphore": "Tokio acquisition is fair and cancellation-safe. Dropping a local permit returns it. "
                 "Submission transfers it to the stream until matching response or connection failure.",
    "children": "Dropping FuturesUnordered cancels all remaining children. Dropping a pending reserve "
                "cancels the waiter. No detached future retains the dropped caller's child.",
}
TIMED = {
    "clock": "Time is enabled. The selected deadline is representable and eventually reached.",
    "timer": "The time driver services expirations, wakes the current waiter even on registration races "
             "and eventually lets the elapsed Sleep be observed despite cooperative budget limits.",
}
UNTIMED = {
    "plan": "The load-balancing iterator is finite and retry policy grants only finitely many same-target "
            "retries per target. Policy and connection-choice callbacks terminate.",
    "keyspace": "Earlier semaphore waiters are polled or dropped. Granted access is submitted or released, "
                "and each conflicting operation receives a matching frame or the connection closes.",
    "capacity": "For each live reserve, writer capacity becomes available in queue order or the channel closes.",
    "network": "Each outstanding generation gets its matching frame or detected connection failure or teardown. "
               "No stale or unsolicited frames. Frame decoding, router scheduling and lock acquisition progress.",
    "wake": "Registered wake delivery and replacement work, including racing readiness and speculative selection.",
    "clock": "If a speculative timer is needed, its valid interval elapses and its Sleep is serviced.",
    "speculation": "The speculative policy returns a finite usize and a valid interval. Tokio and futures "
                   "provide the timer, polling, wake delivery and collection contracts of the selection proof.",
    "auxiliary": "Library I/O and channel operations outside router submission, including tablet-update sends, "
                 "resolve or fail. Library locks are eventually granted.",
}


def _support(bundle, tools, reports, cql):
    """Consume only the fresh upstream transfers selected by the enclosing replay."""
    from cancellation_refinement import derive_cancellation
    from request_refinement import derive_request
    from speculation_refinement import derive_speculation, _rank_source
    from hashlib import sha256

    plans = {name: derive_request(bundle, name, tools, cql=cql) for name in ("capacity", "response", "repoll")}
    plans["speculation"] = derive_speculation(bundle, tools)
    retirement = plans["cancellation"] = derive_cancellation(bundle, tools)
    fingerprints = {}
    for name, inputs in plans.items():
        report = reports[name]
        plan = check_obligations(make_obligations(**inputs), **{
            key: inputs[key] for key in ("sources", "operations", "claims", "premises")})
        require(plan["status"] == "complete" and report["passed"] and report["source_correspondence"] == "checked"
                and report["binding"]["plan"] == plan["fingerprint"]
                and canonical_digest(report["binding"]) == report["fingerprint"]
                and report["claims"].keys() == inputs["claims"].keys()
                and all(report["kernels"][k]["status"] == "checked" for k in ("new", "proved")),
                "missing or stale dependency " + name)
        fingerprints[name] = report["fingerprint"]
    rank = reports["speculation"]["rank"]
    theorem = "checked_" + fingerprints["speculation"]
    expected = _rank_source(make_obligations(**plans["speculation"]), theorem)
    require(rank["generated"]["src/Lib.antt"] == sha256(expected.encode()).hexdigest()
            and rank["kernels"].keys() == {"speculation", "frozen_clock", "stuck_attempt"},
            "changed speculation induction")
    for key in ("rank", "frame"):
        child = reports["speculation"][key]
        require(child["passed"], "missing speculation " + key)
        fingerprints["speculation." + key] = (child["generated"]["src/Lib.antt"] if key == "rank"
                                                 else child["fingerprint"])
    require(all(plans[k]["sources"]["send"] == retirement["sources"]["send"]
                for k in ("capacity", "response", "repoll")), "different submission generation")
    require(retirement["claims"]["generation"]["kind"] == "safety", "missing reservation invariant")
    # Project the cancellation lemma only through the return of Drop. A late
    # response or final Arc destruction belongs to its distinct progress claim.
    edges = retirement["abstract"]["transitions"].values()
    drops = {e["event"]: e["to"] for e in edges if e["event"] in ("queued-drop", "lock-insert", "lock-free")}
    require(drops == {"queued-drop": "no-id", "lock-insert": "orphan", "lock-free": "clear"},
            "unexpected cancellation handoff")
    # Carry over the precise library and safety contracts. Only the direct
    # await also needs the request-progress and selection contracts. The
    # latter's "attempt" premise is discharged by finite retries over
    # capacity/response/repoll, not imported as an external fairness rule.
    safety = {"reservation." + k: retirement["premises"][k]
              for k in retirement["claims"]["generation"]["allowed_premises"]}
    progress = {name + "." + k: p for name in ("capacity", "response", "repoll", "speculation")
                for k, p in plans[name]["premises"].items() if (name, k) != ("speculation", "attempt")}
    return fingerprints, drops, safety, progress


def _relation(sources, evidence, tools, drops, timed):
    """One arbitrary losing attempt suffices, since structural drop visits each member."""
    claim = "timeout" if timed else "untimed"
    env = {**COMMON, **(TIMED if timed else UNTIMED)}
    lib = dict(LIBRARY)
    if timed:
        lib["tokio"] = ("Timeout owns the supplied future and one Sleep. Each poll checks the inner result "
                        "first. If Pending it checks the timer, returning Elapsed on expiry. Drop drops both.")
    premises = {key: dict(owner=owner, statement=value) for owner, group in (
        ("library", lib), ("environment", env)) for key, value in group.items()}
    transitions, operations, alpha, waits = {}, {}, {}, {}

    def add(start, label, end, role):
        owner = premises[role]["owner"] if role in premises else "driver"
        operations[role] = dict(owner=owner, binding=role)
        alpha.setdefault(start, start)
        alpha.setdefault(end, end)
        transitions[str(len(transitions))] = {"from": start, "event": label, "to": end, "operation": role}

    def delay(state, premise, event):
        add(state, event, state, premise)
        waits[event] = premise

    mode = "Some" if timed else "None"
    routes = evidence["routes"][mode]
    require({"pending", "no-history", "Ok", "Err"} == routes.keys(), "missing runner route")
    if timed:
        for source in ("statement", "profile"):
            add("selected", source, source, "select")
            add(source, None, "armed", "frame.wrapper")
            alpha[source] = "armed"
        add("armed", "poll-timeout", "poll", "tokio")
    else:
        add("selected", "direct-await", "poll", "frame.wrapper")
    delay("poll", "cooperative", "non-yielding-poll")
    outcomes = ["success", "error"]
    finishes = ["poll"]
    if timed:
        # Waiting includes any number of pre-expiry Pending repolls. Such
        # repolls retain the same Sleep and cannot restart the deadline.
        add("poll", "pending", "waiting", "tokio")
        delay("waiting", "clock", "still-before-deadline")
        add("waiting", "deadline", "due", "clock")
        delay("due", "timer", "timer-not-serviced")
        add("due", "wake", "runnable", "timer")
        delay("runnable", "scheduler", "not-scheduled")
        add("runnable", "repoll", "race", "scheduler")
        delay("race", "cooperative", "non-yielding-repoll")
        finishes.append("race")
        # Zero duration or time advancing inside the first poll can
        # also produce Elapsed without a suspension.
        for phase in finishes:
            add(phase, "pending-and-elapsed", "drop.timeout", "tokio")
        outcomes.append("timeout")
    else:
        # Hide finite successful prefixes. If progress fails there is a
        # first unresolved wait or infinitely many plan/retry choices.
        add("poll", "retry", "retrying", "fiber")
        delay("retrying", "plan", "unbounded-retries")
        add("retrying", "finite-plan", "settled", "fiber")
        add("poll", "wait-for-access", "ordering", "send_keyspace_request")
        delay("ordering", "keyspace", "earlier-owner-stalled")
        add("ordering", "granted", "queued", "keyspace_acquire")
        add("ordering", "closed", "resolved", "keyspace_acquire")
        add("poll", "wait-for-permit", "queued", "fiber")
        delay("queued", "capacity", "writer-stalled")
        add("queued", "admitted", "outstanding", "send_request")
        add("poll", "submitted", "outstanding", "fiber")
        delay("outstanding", "network", "silent-peer")
        add("outstanding", "response-or-failure", "resolved", "send_request")
        add("queued", "closed", "resolved", "send_request")
        add("poll", "speculative-delay", "sleep", "frame.runner")
        delay("sleep", "clock", "stalled-sleep")
        add("sleep", "elapsed", "resolved", "clock")
        add("poll", "auxiliary-work", "auxiliary", "execute_raw_with_consistency")
        delay("auxiliary", "auxiliary", "blocked-update")
        add("auxiliary", "settled", "resolved", "auxiliary")
        delay("resolved", "wake", "no-wake")
        add("resolved", "notify", "runnable", "wake")
        delay("runnable", "scheduler", "not-scheduled")
        add("runnable", "repoll", "settled", "scheduler")
        finishes.append("settled")
    for phase in finishes:
        for label in ("success", "error"):
            add(phase, "ready-" + label, "drop." + label, "frame.runner")
    terminal = {}
    for label in outcomes:
        state = "drop." + label
        delay(state, "cooperative", "blocked-cleanup")
        history = "history." + label
        add(state, "no-child", history, "frame.wrapper")
        for event, reservation in drops.items():
            dropped = reservation + "." + label
            add(state, event, dropped, "children")
            alpha[dropped] = history
            add(dropped, None, history, "frame.wrapper")
        result = "RequestTimeout" if label == "timeout" else label
        add(history, "return-" + result, result, "wrapper")
        terminal[result] = result

    def system(states, edges):
        fairness = {p: [key for key, e in edges.items() if waits.get(e["event"]) != p]
                    for p in sorted(set(waits.values()))}
        return dict(initial="selected", states=states, terminal=terminal, transitions=edges, fairness=fairness)

    model = {key: {"from": alpha[e["from"]], "event": e["event"], "to": alpha[e["to"]]}
             for key, e in transitions.items() if e["event"] is not None}
    claims = {claim: dict(kind="progress", trigger=["selected"], outcome=list(terminal),
                          allowed_premises=sorted(premises))}
    return dict(sources=sources, tools=tools, premises=premises, operations=operations, claims=claims,
                concrete=system(list(alpha), transitions), abstract=system(sorted(set(alpha.values())), model),
                abstraction=alpha)


def _derive(bundle, tools, support, timed):
    _, _, sources, evidence = inspect_timeout(bundle)
    fingerprints, drops, safety, progress = support
    files = {name: file_hash(Path(__file__).with_name(name)) for name in (
        "timeout_refinement.py", "timeout_evidence.py", "async_paths.py")}
    bindings = {**tools, **files, "deadline.paths": canonical_digest(evidence),
                "deadline.support": canonical_digest(fingerprints)}
    relation = _relation(sources, evidence, bindings, drops, timed)
    relation["premises"].update(safety)
    if not timed:
        relation["premises"].update(progress)
    claim, = relation["claims"].values()
    claim["allowed_premises"] = sorted(relation["premises"])
    return relation


def derive_timeout(bundle, tools, reports, *, cql, timed=True):
    return _derive(bundle, tools, _support(bundle, tools, reports, cql), timed)


def omissions(spec, claim):
    require(check_concrete_progress(spec, claim)["status"] == "checked", "missing fair progress")
    omitted = {p: check_concrete_progress(spec, claim, omit=[p]) for p in spec["concrete"]["fairness"]}
    require(all(r["status"] == "violated" and r["cycle"] for r in omitted.values()), "missing stall witness")
    return omitted


def verify_timeout(bundle, lock, output, proof_tools, tools, reports, *, cql):
    output = Path(output)
    support = _support(bundle, tools, reports, cql)
    units, frames, _, evidence = inspect_timeout(bundle)
    lemmas = {role: verify_frame(bundle, units["wrapper"], frame, lock, output / role, proof_tools, tools=tools)
              for role, frame in frames.items()}
    for claim in ("untimed", "timeout"):
        def derive(timed=claim == "timeout"):
            return _derive(bundle, tools, support, timed)

        spec = make_obligations(**derive())
        omitted = omissions(spec, claim)
        report = verify_transfer(spec, lock, output / claim, proof_tools, derive=derive)
        report.update(premises=spec["premises"], omitted=omitted)
        if claim == "untimed":
            lemmas[claim] = report
        else:
            require(_support(bundle, tools, reports, cql) == support, "changed support during transfer")
            passed = report["passed"] and all(r["passed"] for r in lemmas.values())
            report.update(passed=passed, lemmas=lemmas, evidence=evidence, dependencies=support[0],
                          source_correspondence="checked" if passed else "unproved",
                          guarantee_level="conditional-source" if passed else "relation-only")
        (output / claim / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    return {"timeout": report}
