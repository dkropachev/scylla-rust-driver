"""Conditional per-ID safety under explicit bitmap, slot and visibility assumptions."""

from typing import NamedTuple

from cpp_contracts.shared.schema import canonical_digest
from cpp_contracts.verification.finite import check_invariant, check_leads_to


class Slot(NamedTuple):
    used: bool = False
    handles: int = 0
    phase: str = "idle"
    tag: str = "Free"
    waker: str = "none"
    notification: str = "none"
    clears: int = 0
    tracked: bool = False
    accepted: int = 0
    delivered: int = 0
    missed: bool = False
    shutdown: str = "open"


def violation(s):
    if s.clears > 1:
        return "second clear"
    if s.notification != "none" and s.tag != "Ready":
        return "notification outlived handle"
    if s.handles > 1:
        return "duplicate owner"
    if s.used != (s.phase != "idle" or s.tag == "Orphaned"):
        return "reservation disagrees with outstanding work"
    if (s.tag == "Orphaned") != s.tracked:
        return "tracker disagrees with slot"
    if s.handles != int(s.phase in ("claimed", "owned")):
        return "unaccounted handle"
    if (s.tag in ("Waiting", "Ready")) != (s.phase == "owned"):
        return "slot disagrees with handle"
    if s.waker != "none" and s.tag != "Waiting":
        return "stale waker"
    if s.missed:
        return "registered wake lost"
    if s.accepted > 1 or s.delivered > 1:
        return "second response"
    if s.shutdown == "scanned" and s.tag == "Waiting":
        return "waiter stranded after shutdown"


def transitions(s, completion, fault):
    update = s._replace
    # Unrelated work may take any number of scheduler steps, even forever.
    yield "tick", s
    if s.shutdown == "destroyed":
        return
    if s.tag == "Orphaned" and s.shutdown != "open":
        yield "teardown", Slot(shutdown="destroyed")
    if s.notification == "issued":
        yield "deliver-wake", update(notification="runnable")
    # The claim and installation are distinct. A scan can intervene.
    if not s.used:
        yield "claim", update(used=True, handles=s.handles + 1, phase="claimed", accepted=0, delivered=0, clears=0)
        if s.clears and fault == "double":
            yield "clear-again", update(clears=s.clears + 1)
    elif fault == "duplicate":
        yield "claim-busy", update(handles=s.handles + 1)
    if s.phase == "claimed":
        closed = s.shutdown != "open" and fault != "stale"
        yield "install", update(phase="owned", tag="Ready" if closed else "Waiting")
    if s.phase == "owned":
        if s.tag == "Waiting":
            if s.waker == "none":
                yield "register", update(waker="first")
            else:
                yield "replace", update(waker="latest")
                yield "repoll-pending", s
            yield "cancel", update(handles=0, phase="idle", tag="Orphaned", waker="none",
                                   tracked=fault != "untracked", used=fault != "early")
        if s.tag == "Ready":
            retiring = update(handles=0, phase="retiring", tag="Free", notification="none")
            yield "poll-ready", retiring._replace(delivered=s.delivered + 1)
            yield "cancel-ready", retiring
    if s.phase == "retiring":
        yield "clear", update(used=False, phase="idle", clears=s.clears + 1)

    # Use the observed completion relation, including rejection of a
    # duplicate and the orphan-release path, instead of a second copy.
    registered = s.waker != "none"
    key = (s.tag, registered if s.tag == "Waiting" else None)
    tag, accepted, wakes, remove, release = completion[key]
    if fault == "repeat" and s.tag == "Ready":
        accepted = True
    yield "response", update(
        tag=tag, waker="none", notification="issued" if wakes else s.notification,
        missed=registered and (wakes != 1 or fault == "lost" or (fault == "obsolete" and s.waker == "latest")),
        accepted=s.accepted + int(accepted), tracked=s.tracked and not remove,
        phase="retiring" if release else s.phase,
    )

    if s.shutdown == "open":
        yield "close", update(shutdown="published")
    if s.shutdown == "published":
        if s.tag == "Waiting":
            yield "scan-waiter", update(shutdown="scanned", tag="Ready", waker="none",
                                        notification="issued" if registered else "none")
        else:
            yield "scan-other", update(shutdown="scanned")


def lifecycle(completions, transfers, loops):
    inputs = [completions, transfers, loops]
    report = {
        "scope": "finite per-ID safety and fair progress model", "source_correspondence": "unproved",
        "inputs": [canonical_digest(obj) for obj in inputs], "fields": Slot._fields,
        "assumptions": [
            "Every ID selects one slot and one bit. The bitmap initially contains only zeros.",
            "Fetch-or and fetch-and linearize for this bit. Only a winning claim creates a handle.",
            "Slot and tracker operations serialize under their locks. No panic interrupts a transition.",
            "The registration and closing scan observe publication according to the shutdown fence and lock premises.",
            "The protocol does not deliver a stale response from an earlier generation after ID reuse.",
            "Waker invocation is recorded at the decision to notify. Scheduling and wake delivery are separate.",
        ],
        "passed": False,
    }
    if not all(i["passed"] for i in inputs):
        return report
    relation = {}
    for p in completions["paths"]:
        key = p["input"], p["registered"]
        effects = (p["final"], p["result"], p["wakes"],
                   any(e.endswith("::remove") for e in p["effects"]),
                   any(e.endswith("::release") for e in p["effects"]))
        if relation.setdefault(key, effects) != effects:
            return report

    def run(fault):
        return check_invariant(Slot(), lambda s: transitions(s, relation, fault), violation, limit=256)

    closure = run(None)
    faults = {"untracked": "tracker disagrees with slot", "double": "second clear",
              "obsolete": "registered wake lost", "duplicate": "duplicate owner", "early": "reservation disagrees with outstanding work",
              "repeat": "second response", "lost": "registered wake lost", "stale": "waiter stranded after shutdown"}
    negatives = {fault: run(fault) for fault in faults}
    progress = check_progress(closure)
    return dict(report, closure=closure, negatives=negatives, progress=progress,
                passed=closure["status"] == "closed" and all(p["passed"] for p in progress) and all(
                    r["status"] == "violated" and r["reason"] == faults[f] for f, r in negatives.items()))


def check_progress(closure):
    """On every fair infinite run, each outstanding lifecycle stage ends."""
    def waiting(s):
        return s.tag == "Waiting"

    def ready(s):
        return s.tag == "Ready"

    def issued(s):
        return s.notification == "issued"

    def pollable(s):
        return ready(s) and not issued(s)

    def orphan(s):
        return s.tag == "Orphaned"

    def retiring(s):
        return s.phase == "retiring"

    def fair(enabled, *events):
        # Weak fairness. An action may be disabled infinitely often, but
        # cannot remain continuously enabled and never run.
        return lambda s, event, t: not enabled(s) or event in events

    clearance = fair(retiring, "clear")
    claims = (
        ("A live waiter becomes ready or is cancelled.", waiting, lambda s: not waiting(s), {
            "A matching response is handled or the open connection closes.":
                fair(lambda s: waiting(s) and s.shutdown == "open", "response", "close"),
            "After publication the scan reaches and locks a waiting slot.":
                fair(lambda s: waiting(s) and s.shutdown == "published", "scan-waiter"),
        }),
        ("A ready handle is polled or cancelled.", ready, lambda s: not ready(s), {
            "An issued notification reaches the runnable queue while the handle remains ready.":
                fair(issued, "deliver-wake"),
            "A runnable task or a handle ready before registration gets polled or dropped.":
                fair(pollable, "poll-ready", "cancel-ready"),
        }),
        ("An orphan loses its reservation or the connection is destroyed.", orphan, lambda s: not s.used, {
            "An orphan on an open connection gets its late response or the connection closes.":
                fair(lambda s: orphan(s) and s.shutdown == "open", "response", "close"),
            "After closure an orphan gets its late response or the final connection owner drops.":
                fair(lambda s: orphan(s) and s.shutdown != "open", "response", "teardown"),
            "The releasing owner runs the final atomic clear.": clearance,
        }),
        ("A retiring handle clears its bit.", retiring, lambda s: not s.used, {
            "The releasing owner runs the final atomic clear.": clearance,
        }),
    )
    reports = []
    for claim, trigger, target, justice in claims:
        full = check_leads_to(closure, trigger, target, justice)
        removed = {}
        for key in justice:
            reduced = {name: rule for name, rule in justice.items() if name != key}
            removed[key] = check_leads_to(closure, trigger, target, reduced)
        reports.append({"claim": claim, "fair_paths": full, "omitted": removed,
                        "passed": full["status"] == "checked" and all(
                            r["status"] == "violated" for r in removed.values())})
    return reports
