"""Bind pool source paths, replay the two kernel suites and retain controls."""

import argparse
from hashlib import sha256
import json
from pathlib import Path
import re
import subprocess

from cpp_contracts.rust_frontend.interference import async_constructor
from cpp_contracts.rust_frontend.refinement import rust_source
from cpp_contracts.shared.schema import canonical_digest
from cpp_contracts.verification.check import invoke
from cpp_contracts.verification.temporal import ModelClaim, ProgressClaim, verify_progress_model, verify_safety_model

from async_paths import require
from cancellation_refinement import _inspect
from connection_setup import HERE, LOCK, ROOT, TOOLS
from frame_sources import span
from pool_controls import mutations, omissions
from pool_paths import CHECKS, NODE, POOL, WORK, captures, completion, constructor, worker
from setup_paths import LOCK_REGISTRY, NET, TRACK, inspect

GATES = "Single writer, current layout identity, successful setup and required USE, no observed router failure."
SIZE = "Positive representable capacity, exact bucket counts, successful allocation and validated shard metadata."
OWNERS = "Weak upgrade and Arc equality refer to the original allocation. Each connection has its own router."
LIVE = "Only snapshot members are probed. Each unset failure cell was also unset at snapshot load."
ORDER = "Search the requested bucket first. Visit all remaining buckets if needed. No uniformity assumption."
CLOSE = "Refiller drop publishes Closed. No other task can publish or replenish."
SAFETY = (
    ("admission", "Only a ready live opening of this generation can enter and it fits the limit.", GATES + " " + SIZE, "premature"),
    ("capacity", "Every finite insertion, reset and eviction history stays within its target.", SIZE, "premature"),
    ("observed", "All compiler-derived admission decisions agree with the gate model.", GATES, "premature"),
    ("stale_open", "An obsolete success cannot roll back the adopted sharder.", GATES, "old_layout"),
    ("stale_disconnect", "A late disconnect cannot evict a replacement.", OWNERS, "wrong_owner"),
    ("removed", "The disconnected owner is absent after removal.", OWNERS, "wrong_owner"),
    ("checkout", "A hit selects the first eligible member of the probe order.", LIVE, "closed_router"),
    ("priority", "Only a miss permits fallback.", ORDER, "closed_router"),
    ("retained", "Pool removal cannot destroy storage while a checkout owns it.", OWNERS, "reused_table"),
    ("isolated", "Last-owner release affects only that connection's stream table.", OWNERS, "reused_table"),
    ("shutdown", "No later event can reopen a closed pool.", CLOSE, "rearmed"),
)
SERVICE = {
    "clock": "Finite representable policy delays, timer progress and no endless rearming.",
    "worker": "No shutdown. Runnable pool and router tasks get polls and ready select arms get service.",
    "peer": "Setup and USE settle. Each deficit gets a useful live placement after finitely many failed or wrong-shard batches.",
}
PROGRESS = (
    ProgressClaim("retry", "A backlog of finite misses ends in a useful placement.", SERVICE,
                  {"clock": "stalled", "peer": "unavailable"}),
    ProgressClaim("recover", "A finite stable deficit eventually reaches zero.",
                  dict(SERVICE, stable="The layout and keyspace stabilize. Old events drain. No new member losses."),
                  {"worker": "stalled", "peer": "unavailable"}),
    ProgressClaim("retirement", "An evicted connection's stream storage is eventually reclaimed.",
                  {"owners": "All checkouts, snapshots and switch owners release the connection.",
                   "executor": "Aborted tasks run their guards and remaining router references are released."},
                  {"owners": "held", "executor": "stalled"}),
)
OPEN = WORK + "start_opening_connection"
USE = WORK + "start_setting_keyspace_for_connection"
ERROR = POOL + "wait_for_error"
SETUP = (NET + "open_connection", NET + "finish_setup", TRACK, LOCK_REGISTRY)


def source(inv, revision):
    profile, = [p for p in inv["profiles"] if p["status"] == "extracted"]
    require(inv["source_revision"] == revision and inv["source_dirty"] is False and profile["id"] == "rust-dev"
            and profile["configuration"]["package"] == "scylla" and profile["configuration"]["features"] == ["default"],
            "wrong pool compiler inputs")
    reviewed = dict(row.split("\t") for row in (HERE / "pool_sources.tsv").read_text().splitlines())
    wanted = set(CHECKS) | reviewed.keys() | {OPEN, USE, ERROR, *SETUP}
    receipts, sources, edges = {}, {}, []
    for unit in profile["definitions"]:
        receipt = unit["source_receipt"]
        key = receipt["def_path"]
        if key not in wanted:
            continue
        require(key not in receipts and unit["qualified_name"] == "scylla::" + key, "ambiguous pool body")
        sources[key] = rust_source(inv, unit)
        digest = sha256(span(unit["source"])).hexdigest()
        require(digest == sources[key]["source_sha256"] == reviewed.get(key, digest), "review pool change in " + key)
        receipts[key] = receipt
        for dep in unit["dependencies"]:
            name = dep["qualified_name"].removeprefix("scylla::")
            if name in wanted:
                require(dep["kind"] == "internal", "foreign pool call")
                edges.append((key, name, dep["target_id"]))
    require(wanted == receipts.keys(), "missing pool sources")
    for caller, callee, target in edges:
        require(sources[callee]["target_id"] == target, "wrong dependency from " + caller)
    for caller, callee in (
        (NODE + "new", TRACK), (NODE + "new", WORK + "run"),
        (NODE + "connection_for_shard", NODE + "with_live_connections"),
        (NODE + "random_connection", NODE + "with_live_connections"),
        (NODE + "connection_for_shard_helper", NODE + "choose_random_connection_from_slice"),
        (NODE + "choose_random_connection_from_slice", NODE + "choose_live"),
        (NODE + "with_live_connections", NODE + "with_connections"),
        (WORK + "adopt_layout", WORK + "maybe_reshard"),
        (WORK + "remove_connection", WORK + "remove_member"),
        (WORK + "start_filling", OPEN),
    ):
        require((caller, callee, sources[callee]["target_id"]) in edges, "missing edge from " + caller)
    for key, receipt in receipts.items():
        for graph in [receipt.get("effects"), *receipt["coroutines"]]:
            for block in (graph or {}).get("blocks", []):
                callee = block.get("callee")
                if callee in wanted:
                    require(block["def_hash"] == sources[callee]["def_hash"], "wrong target in " + key)
    setup = {}
    for key in SETUP:
        unit = receipts[key]
        graph = async_constructor(unit) if unit["is_async"] else unit["effects"]
        setup[key], _ = inspect(key, graph, ())
    _inspect(inv)  # same RouterHandle, stream allocation, waiter/guard shutdown and structural drop
    paths = {key: check(receipts[key]["effects"]) for key, check in CHECKS.items()}
    captures(receipts[OPEN], False)
    captures(receipts[USE], True)
    completion(constructor(receipts[ERROR]), "disconnect")
    lifecycle = worker(constructor(receipts[WORK + "run"]))
    rows = sorted((current, ok, live, ks, policy, room, published)
                  for current, ok, live, ks, ready in paths[WORK + "prepare_connection"]
                  for prepared, policy, room, published in paths[WORK + "handle_ready_connection"]
                  if ready == prepared)
    require(len(rows) == 9 and sum(row[-1] for row in rows) == 2, "wrong pool admission partition")
    return dict(revision=revision, bindings=sources, edges=edges, setup=setup, worker=lifecycle,
                normal_paths=sorted(paths), reviewed=reviewed, decisions=rows, rejected=mutations(receipts),
                source_correspondence="selected MIR paths, drop dispatch and reviewed Rust spans",
                whole_driver_refinement="unproved")


def materialize(rows):
    # One representative per equality and strict-order outcome. PerHost
    # and PerShard counts use different operands in the compiler check.
    cases = []
    for same, ok, live, ks, policy, room, published in rows:
        flags = " ".join(str(b).lower() for b in (ok, live, ks))
        cases.append(f"(accept 1 {int(same)} {flags} {int(not room)} 1 ≡ {str(published).lower()})")
    return ((HERE / "Pool.antt").read_text() + "\npub observed :\n  " + " ×\n  ".join(cases)
            + "\nobserved = (" + ", ".join(["refl"] * len(cases)) + ")\n")


def bad_traces(root, rows):
    # Change only the emitted decision. The earlier gate still appears
    # in the statement. A missing import or syntax rejection must fail CI.
    cache = root / "negative/cache"
    cache.mkdir(parents=True)
    rejected = {}
    for tag, inputs in (
        ("old-open", (False, True, True, True, "none", True)),
        ("setup-error", (True, False, True, True, "none", True)),
        ("failed-router", (True, True, False, True, "none", True)),
        ("pending-use", (True, True, True, False, "none", True)),
        ("full-host", (True, True, True, True, "PerHost", False)),
        ("full-shard", (True, True, True, True, "PerShard", False)),
    ):
        index = rows.index((*inputs, False))
        bad = list(rows)
        bad[index] = (*inputs, True)
        work = root / "negative" / tag
        (work / "src").mkdir(parents=True)
        (work / "src/Lib.antt").write_text(materialize(bad))
        (work / "antt-project.json").write_bytes((root / "safety/antt-project.json").read_bytes())
        log = work / "antt.log"
        result = invoke([TOOLS.antt, "check", "src"], work, log, timeout=TOOLS.timeout,
                        environment={"ANTT_CACHE_DIR": str(cache)})
        require(result["status"] == "unproved" and result["exit_code"] and
                re.search(r"(TypeMismatch|BoundaryMismatch): in `observed`:", log.read_text()),
                "unexpected negative trace verdict for " + tag)
        rejected[tag] = dict(row=bad[index], result=result)
    return rejected


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("base", type=Path, help="check.py output with the ordinary scylla inventory")
    base = parser.parse_args().base.resolve()
    root = base / "pool"
    root.mkdir()

    def head():
        require(not subprocess.check_output(["git", "status", "--porcelain"], cwd=ROOT), "dirty pool checkout")
        return subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()

    revision = head()
    data = source(json.loads((base / "inventory/scylla/inventory.json").read_text()), revision)
    (root / "source.json").write_text(json.dumps(data, indent=2) + "\n")
    context = [root / "source.json", Path(__file__), *[HERE / name for name in (
        "Pool.antt", "pool_paths.py", "pool_controls.py", "pool_sources.tsv", "async_paths.py",
        "setup_paths.py", "cancellation_refinement.py", "progress_plan.py")]]
    model = root / "Pool.antt"
    model.write_text(materialize(data["decisions"]))
    claims = [ModelClaim(name, conclusion, {"pool": premise}, {"pool": counter})
              for name, conclusion, premise, counter in SAFETY]
    safety = verify_safety_model(model, claims, LOCK, root / "safety", TOOLS, context=context)
    require(safety["passed"], "pool safety replay failed")
    progress = verify_progress_model(HERE / "Recovery.antt", PROGRESS, LOCK, root / "progress", TOOLS, context=context)
    require(progress["passed"], "pool recovery replay failed")
    negative, cycles = bad_traces(root, data["decisions"]), omissions()
    require(head() == revision, "pool checkout changed during replay")
    summary = dict(revision=revision, source=canonical_digest(data), safety=canonical_digest(safety),
                   progress=canonical_digest(progress), rejected=negative, omissions=cycles,
                   source_correspondence=data["source_correspondence"], whole_driver_refinement="unproved")
    (root / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(f"Pool {len(claims)} safety and {len(PROGRESS)} progress claims, {len(data['rejected'])} source mutations, "
          f"{len(negative)} rejected traces, {len(cycles)} starvation cycles")


if __name__ == "__main__":
    main()
