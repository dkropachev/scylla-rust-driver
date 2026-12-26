"""Conditional per-ID safety under explicit bitmap, slot and visibility assumptions."""

from typing import NamedTuple

from cpp_contracts.shared.schema import canonical_digest
from cpp_contracts.verification.finite import check_invariant


class Slot(NamedTuple):
    used: bool = False
    handles: int = 0
    phase: str = "idle"
    tag: str = "Free"
    waker: bool = False
    tracked: bool = False
    accepted: int = 0
    delivered: int = 0
    missed: bool = False
    shutdown: str = "open"


def violation(s):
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
    if s.waker and s.tag != "Waiting":
        return "stale waker"
    if s.missed:
        return "registered wake lost"
    if s.accepted > 1 or s.delivered > 1:
        return "second response"
    if s.shutdown == "scanned" and s.tag == "Waiting":
        return "waiter stranded after shutdown"


def transitions(s, completion, fault):
    update = s._replace
    # The claim and installation are distinct. A scan can intervene.
    if not s.used:
        yield "claim", update(used=True, handles=s.handles + 1, phase="claimed", accepted=0, delivered=0)
    elif fault == "duplicate":
        yield "claim-busy", update(handles=s.handles + 1)
    if s.phase == "claimed":
        closed = s.shutdown != "open" and fault != "stale"
        yield "install", update(phase="owned", tag="Ready" if closed else "Waiting")
    if s.phase == "owned":
        if s.tag == "Waiting":
            yield "register", update(waker=True)
            yield "cancel", update(handles=0, phase="idle", tag="Orphaned", waker=False,
                                   tracked=True, used=fault != "early")
        if s.tag == "Ready":
            retiring = update(handles=0, phase="retiring", tag="Free")
            yield "poll-ready", retiring._replace(delivered=s.delivered + 1)
            yield "cancel-ready", retiring
    if s.phase == "retiring":
        yield "clear", update(used=False, phase="idle")

    # Use the observed completion relation, including rejection of a
    # duplicate and the orphan-release path, instead of a second copy.
    key = (s.tag, s.waker if s.tag == "Waiting" else None)
    tag, accepted, wakes, remove, release = completion[key]
    if fault == "repeat" and s.tag == "Ready":
        accepted = True
    yield "response", update(
        tag=tag, waker=False, missed=s.waker and (wakes != 1 or fault == "lost"),
        accepted=s.accepted + int(accepted), tracked=s.tracked and not remove,
        phase="retiring" if release else s.phase,
    )

    if s.shutdown == "open":
        yield "close", update(shutdown="published")
    if s.shutdown == "published":
        if s.tag == "Waiting":
            yield "scan-waiter", update(shutdown="scanned", tag="Ready", waker=False)
        else:
            yield "scan-other", update(shutdown="scanned")


def lifecycle(completions, transfers, loops):
    inputs = [completions, transfers, loops]
    report = {
        "scope": "finite per-ID safety model", "source_correspondence": "unproved",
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
    faults = {"duplicate": "duplicate owner", "early": "reservation disagrees with outstanding work",
              "repeat": "second response", "lost": "registered wake lost", "stale": "waiter stranded after shutdown"}
    negatives = {fault: run(fault) for fault in faults}
    return dict(report, closure=closure, negatives=negatives,
                passed=closure["status"] == "closed" and all(
                    r["status"] == "violated" and r["reason"] == faults[f] for f, r in negatives.items()))
