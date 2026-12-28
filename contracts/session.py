"""Check session lifecycle paths and replay the separate safety and progress laws."""

import argparse
from collections import Counter
from hashlib import sha256
import json
from pathlib import Path
import re
import subprocess

from cpp_contracts.rust_frontend.interference import async_constructor
from cpp_contracts.rust_frontend.refinement import rust_source
from cpp_contracts.shared.schema import canonical_digest
from cpp_contracts.verification.temporal import ModelClaim, ProgressClaim, verify_progress_model, verify_safety_model

from async_paths import require
from connection_setup import HERE, LOCK, ROOT, TOOLS
from frame_sources import span
from pool_paths import DROP as POOL_DROP, NODE, WORK, CHECKS, worker
from session_paths import (
    ADMIT, CLONED, CLUSTER, DROP, ENTER, FETCH, GATE, LOCATOR, METHODS, PAGE, PAGER, PAGES, PUSH,
    REQUESTS, ROUTES, SEND, SESSION, TASKS, TRACK, TRACKER, WORKERS, admission, guard_paths,
    last_drop, pager, registrations, response_errors, shared_tracker, shutdown, tracker,
)
from setup_paths import LOCK_REGISTRY, SPAWN, inspect
from test_query import alter_claims
from test_session import controls, witnesses

STATE = "cluster::state::ClusterState::"
APPLY = "cluster::worker::ClusterWorker::apply_metadata_update"
LATENCY = "policies::load_balancing::default::latency_awareness::LatencyAwareness::new"
CONNECT = SESSION + "connect"
STOP = TASKS + "stop_all_no_wait"
COUNTERS = {
    TRACK: [CLUSTER, CLUSTER, NODE + "new", SPAWN, PAGE],
    TASKS + "spawn_blocking": [LOCATOR],
    TRACKER + "spawn": [TRACK],
    TRACKER + "spawn_blocking": [TASKS + "spawn_blocking"],
    "tokio::spawn": [METHODS["query_pages"], METHODS["prepared_pages"], LATENCY],
    ENTER: [*REQUESTS, CONNECT],
    ADMIT: [ENTER, FETCH],
    GATE + "close": [DROP, SESSION + "shutdown", SESSION + "shutdown_forced"],
    STOP: [DROP, TASKS + "stop_all"],
    LOCATOR: [STATE + method for method in ("new", "new_updated", "new_with_partial_changes")],
    STATE + "new": [CLUSTER],
    STATE + "new_updated": [APPLY],
    STATE + "new_with_partial_changes": [APPLY],
    APPLY: [WORKERS[0]],
    CLUSTER: [CONNECT],
    SESSION + "execute_batch": [SESSION + "batch"],
}
TARGETS = {*ROUTES, *REQUESTS, *WORKERS, LOCK_REGISTRY, PUSH, CLONED, PAGES, SEND, PAGER + "new",
           GATE + "is_closed", SESSION + "is_shutdown", SESSION + "get_in_flight_requests",
           POOL_DROP, WORK + "run", METHODS["cluster_refresh"], METHODS["cluster_keyspace"],
           *(owner for owners in COUNTERS.values() for owner in owners)}
TARGETS.update(name for name in COUNTERS if not name.startswith("tokio"))
MANIFEST = HERE / "session_sources.tsv"


def inventory(inv, revision):
    profile, = [p for p in inv["profiles"] if p["status"] == "extracted"]
    require(inv["source_revision"] == revision and inv["source_dirty"] is False and profile["id"] == "rust-dev"
            and profile["configuration"]["package"] == "scylla" and profile["configuration"]["features"] == ["default"],
            "wrong session compiler inputs")
    reviewed = dict(line.split("\t") for line in MANIFEST.read_text().splitlines())
    require(reviewed.keys() == TARGETS, "wrong session manifest")
    bound, receipts, calls = {}, {}, []
    for unit in profile["definitions"]:
        receipt = unit["source_receipt"]
        key = receipt["def_path"]
        for graph in [receipt["effects"], *receipt["coroutines"]]:
            for block in (graph or {}).get("blocks", []):
                callee = block.get("callee", "")
                if callee in COUNTERS or callee.endswith(("::spawn", "::spawn_blocking", "::spawn_local", "::reopen")):
                    calls.append((key, callee, block["def_hash"]))
        if key in TARGETS:
            require(unit["qualified_name"] == "scylla::" + key and key not in receipts, "ambiguous lifecycle body")
            bound[key] = rust_source(inv, unit)
            digest = sha256(span(unit["source"])).hexdigest()
            require(digest == bound[key]["source_sha256"] == reviewed[key], "review session change in " + key)
            receipts[key] = receipt
    require(receipts.keys() == TARGETS, "missing lifecycle source")
    expected = Counter((caller, callee) for callee, owners in COUNTERS.items() for caller in owners)
    require(Counter((a, b) for a, b, _ in calls) == expected, "changed ownership graph")
    for key, receipt in receipts.items():
        for graph in [receipt["effects"], *receipt["coroutines"]]:
            for block in (graph or {}).get("blocks", []):
                target = block.get("callee")
                if target in bound:
                    require(block["def_hash"] == bound[target]["def_hash"], "wrong linked callee in " + key)
    return bound, receipts, calls


def source(inv, revision):
    bound, receipts, calls = inventory(inv, revision)
    requests = {}
    for name in sorted(REQUESTS):
        g, = [f for f in receipts[name]["coroutines"] if any(b.get("callee") == ENTER for b in f["blocks"])]
        requests[name] = guard_paths(g)
    tracker(receipts)
    workers = registrations(receipts)
    shared_tracker(receipts, workers)
    response_errors(receipts)
    last_drop(receipts[DROP]["effects"])
    router, _ = inspect(SPAWN, async_constructor(receipts[SPAWN]), ())
    CHECKS[POOL_DROP](receipts[POOL_DROP]["effects"])
    pool = worker(async_constructor(receipts[WORK + "run"]))
    routes = {k: shutdown(k, async_constructor(receipts[k])) for k in ROUTES}
    return dict(revision=revision, bindings=bound, calls=calls, decisions=admission(receipts), requests=requests,
                shutdown=routes, workers=workers, pool=pool, router=router, pager=pager(receipts),
                rejected=controls(receipts), correspondence="selected MIR, lowered drop paths and reviewed source spans",
                executable_refinement="unproved")


def materialize(rows):
    cases = [f"(enter {str(a).lower()} {str(b).lower()} ≡ {outcome})" for a, b, outcome in rows]
    return ((HERE / "Session.antt").read_text() + "\npub observed :\n  " + " ×\n  ".join(cases)
            + "\nobserved = (" + ", ".join(["refl"] * len(cases)) + ")\n")


GATE_LAW = "One tracker per session. No reopen or overflow. One coherent modification order on its atomic word."
GUARD_LAW = "Each accepted operation owns one guard through its terminal result, failure or cancellation."
WORK_LAW = "Spawn and stop share a lock. Blocking jobs require a live tracked parent after construction."
BARRIER = "A completed tracker wait observed zero after close. Force skips the guard wait."
# Each negative edits just the statement of the corresponding theorem.
LAWS = {
    "closed": ("An observed close precludes admission.", GATE_LAW, "stale", "≡ false", "≡ true"),
    "linearization": ("An accepted token precedes close.", GATE_LAW, "stale", "atToken ≡ false", "atToken ≡ true"),
    "observed": ("All three extracted admission outcomes match.", GATE_LAW, "stale", "≡ withdraw", "≡ grant"),
    "balance": ("Every prefix balances accepted, live, disposed and tentative counts.", GUARD_LAW, "missed",
                "a + p ≡ n", "a + p ≡ suc n"),
    "drained": ("Idle accounts for all admissions.", GUARD_LAW, "missed", "i ≡ d", "i ≡ suc d"),
    "unique": ("A terminal disposition is stable.", GUARD_LAW, "duplicate", "xs ≡ done why", "xs ≡ live"),
    "disposition": ("The first release fixes the disposition.", GUARD_LAW, "duplicate", "≡ done why", "≡ live"),
    "abort_all": ("Stop sends abort to every registered worker.", WORK_LAW, "running",
                  "aborts false xs ≡ true", "aborts false xs ≡ false"),
    "tracked": ("Every worker and blocking job owns one tracker credit.", WORK_LAW, "running",
                "w + b ≡ n", "w + b ≡ suc n"),
    "joined": ("No owned worker or blocking job remains after the wait.", WORK_LAW, "running",
               "w ≡ zero", "w ≡ suc zero"),
    "barrier": ("Both shutdown modes wait for owned tasks.", BARRIER, "running", "tasks ≡ zero", "tasks ≡ suc zero"),
    "waits": ("Graceful teardown observes zero active guards.", BARRIER, "missed", "guards ≡ zero", "guards ≡ suc zero"),
    "independent": ("Force can finish with outstanding caller guards.", BARRIER, "parked", "≡ true", "≡ false"),
}
SERVICE = "Executor, lock, wake and normal destructor service. Synchronous callbacks return. No stuck poll."
CALLER = "Poll each admitted future to a result with the needed transport or timer service, or drop it."
JOBS = "Every queued blocking locator job runs to completion. All pending abort handles are issued."
PROGRESS = (
    ProgressClaim("release", "Each accepted operation eventually releases its guard.",
                  {"service": SERVICE, "caller": CALLER}, {"caller": "silent", "service": "unserviced"}),
    ProgressClaim("pager", "A public page worker eventually ends after closure.",
                  {"service": SERVICE, "cursor": "Resolve any outstanding fetch and drain the cursor or drop it."},
                  {"cursor": "unread", "service": "unserviced"}),
    ProgressClaim("forced", "An initiated stop eventually empties the background tracker.",
                  {"service": SERVICE, "jobs": JOBS}, {"service": "unserviced", "jobs": "silent"}),
    ProgressClaim("graceful", "Closed admission drains and teardown completes.",
                  {"service": SERVICE, "jobs": JOBS, "caller": CALLER,
                   "races": "Finite close races settle. The shutdown future continues to receive polls."},
                  {"caller": "silent", "service": "unserviced"}),
    ProgressClaim("timed", "Timeout completion or escalation eventually closes owned resources.",
                  {"service": SERVICE, "jobs": JOBS, "clock": "The timeout is serviced unless shutdown wins."},
                  {"service": "unserviced", "clock": "silent"}),
)


def replay(root, data):
    receipt = root / "source.json"
    receipt.write_text(json.dumps(data, indent=2) + "\n")
    context = [receipt, MANIFEST, Path(__file__), *[HERE / name for name in (
        "Session.antt", "session_paths.py", "test_session.py", "completion_evidence.py", "pool_paths.py",
        "paging_evidence.py", "setup_paths.py", "async_paths.py", "poll_work.py", "test_query.py")]]
    model = root / "Session.antt"
    code = materialize(data["decisions"])
    model.write_text(code)
    safety = [ModelClaim(name, law, {"session": premise}, {"session": negative})
              for name, (law, premise, negative, _, _) in LAWS.items()]
    results = {}
    for folder, verify, src, claims in (
        ("model", verify_safety_model, model, safety),
        ("progress", verify_progress_model, HERE / "SessionProgress.antt", PROGRESS),
    ):
        names = {c.theorem for c in claims} | {n for c in claims for n in c.countermodels.values()}
        require(set(re.findall(r"^pub (\w+) :", src.read_text(), re.M)) == names, "unchecked session declaration")
        report = verify(src, claims, LOCK, root / folder, TOOLS, context=context)
        require(report["passed"] and report["kernels"].keys() == names, "failed session " + folder)
        results[folder] = canonical_digest(report)
        print(f"Session {folder} accepted {len(claims)} claims in both kernels", flush=True)
    changes = {name: (law, a, b) for name, (law, _, _, a, b) in LAWS.items()}
    results["rejected"] = alter_claims(code, changes, root, TOOLS)
    results["witnesses"] = witnesses()
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("base", type=Path, help="check.py output with the ordinary driver inventory")
    base = parser.parse_args().base.resolve()
    root = base / "session"
    root.mkdir()

    def head():
        require(not subprocess.check_output(["git", "status", "--porcelain"], cwd=ROOT), "dirty session checkout")
        return subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()

    revision = head()
    data = source(json.loads((base / "inventory/scylla/inventory.json").read_text()), revision)
    results = replay(root, data)
    require(head() == revision, "session checkout changed during replay")
    summary = dict(revision=revision, source=canonical_digest(data), correspondence=data["correspondence"],
                   executable_refinement="unproved", **results)
    (root / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(f"Session {len(data['requests'])} admission frames, {len(data['rejected'])} source controls, "
          f"{len(results['rejected'])} theorem mutations and {len(results['witnesses'])} witnesses")


if __name__ == "__main__":
    main()
