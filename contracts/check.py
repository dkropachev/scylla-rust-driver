"""Bounded driver source checks. Full Rattle checks run in separate jobs."""

import argparse
from collections import Counter
import json
import os
from pathlib import Path
import time

from cpp_contracts.rust_frontend import extract_rust_shared_input
from cpp_contracts.rust_frontend.inventory import inventory_from_bundle
from cpp_contracts.shared.schema import canonical_digest
from cpp_contracts.shared.verify import assess_shared_source
from cpp_contracts.verification import ProofTools
from cpp_contracts.verification.temporal import verify_progress_model
from inventory import PACKAGES, backlog
from decisions import decision_paths
from ownership import ownership_paths
from progress import CLAIMS
from readers import reader_paths
from lifecycle import lifecycle
from ports import range_path
from wire import wire_model, wire_paths
from synchronization import completion_paths, launch_order, request_paths, slot_order
from scalars import ROOT, SUITES, plan
from slot_loops import slot_loops
from test_paths import check_rejections, check_wire_rejections

# Theorems that compose production functions live alongside the negative
# fixtures. They have no counterpart in an ordinary driver build.
LEMMAS = {"zig_zag_reverse", "zig_zag_round_trip", "vint_word_round_trip"}


def write(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n")


def verdict(item, witness):
    stages = item["evidence_stages"]
    if stages["source_to_model"]["status"] != "checked" or item["binding"]["external_assumptions"]:
        return False
    if witness is None:
        return (item["outcome"] == "unproved"
                and stages["source_contract"]["status"] == "checked"
                and bool(stages["source_contract"]["kernel_log_sha256"]))
    evidence = item.get("counterevidence", {})
    return (item["outcome"] == "violated" and evidence.get("status") == "checked"
            and evidence.get("arguments") == witness
            and evidence.get("checks", {}).get("kernels", {}).get("status") == "checked")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--verifier", type=Path, required=True)
    args = parser.parse_args()
    started = time.monotonic()
    root = args.output.resolve()
    if not root.is_relative_to(ROOT / "build"):
        parser.error("use a fresh output under build/")
    root.mkdir(parents=True, exist_ok=False)
    verifier = args.verifier.resolve()
    lock = verifier / "environment/toolchain.lock.json"
    tools = ProofTools(Path("/opt/rattle/rattle"), Path("/usr/local/bin/antt"),
                       Path("/usr/local/bin/antt-core"), Path("/usr/local/bin/bazel"), timeout=120)
    os.environ.pop("RUSTFLAGS", None)

    def extract(package, inventory=False):
        bundle = extract_rust_shared_input(
            ROOT / "Cargo.toml", package=package, profile="dev", declared_profiles=("rust-release",),
            include_uncontracted=inventory, target_dir=ROOT / "build/check-target",
            driver_binary=verifier / "rust/driver/target/debug/cpp-contracts-rustc-driver",
        )
        if not bundle["source_revision"] or bundle["source_dirty"] is not False:
            raise ValueError("proof checks require a clean driver revision")
        return bundle

    ordinary = {}
    for package in PACKAGES:
        selected = extract(package, inventory=True)
        ordinary.update({u["target_id"]: u for u in selected["profiles"][0]["units"]
                         if u["contract"]["status"] != "pending"})
        inv = inventory_from_bundle(selected)
        if package == "scylla-cql-core":
            readers = reader_paths(inv)
            codecs = wire_paths(inv)
            if codecs["passed"]:
                check_wire_rejections(inv)
            wire = wire_model()
            write(root / "wire.json", wire)
            print("CQL reader and VInt paths", readers["passed"], codecs["passed"], wire["passed"])
        write(root / "inventory" / package / "inventory.json", inv)
    driver = json.loads((root / "inventory/scylla/inventory.json").read_text())
    ports = range_path(driver)
    print("port range adapter", ports["passed"])
    requests = request_paths(driver)
    print("request suspension and drop", requests["passed"])
    loops = slot_loops(driver)
    print("bitmap and shutdown paths", loops["passed"])
    transfers = ownership_paths(driver)
    decisions = decision_paths(driver)
    if loops["passed"] and transfers["passed"] and decisions["passed"]:
        check_rejections(driver)
    print("ownership transfers", transfers["passed"])
    print("retry dispatch", decisions["paths"], decisions["passed"])
    completions = completion_paths(driver)
    print("completion paths", len(completions["paths"]), "passed", completions["passed"])
    safety = lifecycle(completions, transfers, loops)
    write(root / "lifecycle.json", safety)
    print("stream safety and fair progress model", safety["passed"])
    order = slot_order(driver)
    launches = launch_order(driver)
    print("speculative launch order", launches["status"])
    print("stream order", sum(c["status"] == "checked" for c in order["checks"]), "/", len(order["checks"]))
    coverage = backlog(root / "inventory")
    write(root / "inventory/backlog.json", coverage)
    os.environ["RUSTFLAGS"] = "--cfg scylla_contract_mutations"
    summary = {
        "scope": "source-contracts", "source_revision": coverage["source_revision"],
        "guarantee": "Source kernel checks only. Rattle correspondence and Rust progress remain separate.",
        "coverage": coverage, "stream_order": order, "launch_order": launches,
        "range_path": ports, "wire_paths": codecs,
        "wire_model": {"scope": wire["scope"], "digest": canonical_digest(wire),
                       "assumptions": wire["assumptions"], "source_correspondence": wire["source_correspondence"],
                       "passed": wire["passed"]},
        "request_paths": requests, "reader_paths": readers, "slot_loops": loops, "ownership_paths": transfers, "decision_paths": decisions,
        "stream_model": {"digest": canonical_digest(safety), "scope": safety["scope"],
                         "status": safety.get("closure", {}).get("status", "unsupported"),
                         "source_correspondence": safety["source_correspondence"],
                         "progress": [{"claim": r["claim"], "fair_paths": r["fair_paths"],
                                       "omissions": len(r["omitted"]), "passed": r["passed"]}
                                      for r in safety.get("progress", [])],
                         "assumptions": safety["assumptions"], "passed": safety["passed"]},
        "completion_paths": completions, "suites": {}, "reports": {}, "passed": False,
    }
    write(root / "summary.json", summary)
    rows = []
    for package in PACKAGES:
        suites = [s for s, cases in SUITES.items() if cases[0][1].split("::")[0].replace("_", "-") == package]
        if not suites:
            continue
        initial = extract(package)
        selections = {}
        witnesses = {}
        for suite in suites:
            selection, negative = plan(initial, suite)
            selections[suite] = selection
            witnesses.update(negative)

        report = assess_shared_source(lambda: extract(package), lock, root / package, tools,
                                      counterexamples=witnesses)
        if (report["inputs_fingerprint"] != canonical_digest(initial)
                or initial["source_revision"] != summary["source_revision"]):
            raise RuntimeError("the Cargo selection changed during proof checking")
        summary["reports"][package] = canonical_digest(report)
        items = {f["target_id"]: f for f in report["profiles"][0]["functions"]}
        if set(items) != {case.target_id for selection in selections.values() for case in selection.cases}:
            raise ValueError("every annotated definition needs a suite case")
        for suite, selection in selections.items():
            cases = []
            for case in selection.cases:
                item = items[case.target_id]
                stages = item["evidence_stages"]
                witness = witnesses.get(case.target_id)
                match = None
                role = "mutation" if witness is not None else "production"
                if item["qualified_name"] in {"scylla_cql_core::frame::types::" + n for n in LEMMAS}:
                    role = "composition"
                if role == "production":
                    # The proof build includes mutation fixtures. The production
                    # definitions must agree with the ordinary build.
                    unit = ordinary.get(case.target_id)
                    binding = item["binding"]
                    match = bool(unit and binding["source_receipt"]["def_hash"] == unit["source_receipt"]["def_hash"]
                                 and all(binding["freshness"][k] == unit["freshness"][k]
                                         for k in ("source_fingerprint", "ir_fingerprint", "contract_fingerprint")))
                row = {
                    "name": case.name, "target_id": case.target_id, "function": item["qualified_name"],
                    "outcome": item["outcome"], "reason": item.get("reason"),
                    "source_contract": stages["source_contract"]["status"],
                    "mir": stages["ir_to_rattle_mir"]["status"], "binding": item["binding"]["fingerprint"],
                    "assumptions": item["binding"]["external_assumptions"],
                    "witness": witness, "role": role, "ordinary_build_match": match,
                    "passed": verdict(item, witness) and match is not False,
                }
                cases.append(row)
                rows.append(row)
            summary["suites"][suite] = cases
            print(suite, sum(c["passed"] for c in cases), "/", len(cases), flush=True)
        write(root / "summary.json", summary)
    src = ROOT / "scylla/src"
    progress = verify_progress_model(
        ROOT / "contracts/Progress.antt", CLAIMS, lock, root / "progress", tools,
        context=[ROOT / "contracts/progress.py", src / "network/connection.rs",
                 src / "network/connection/stream_slots.rs", src / "policies/speculative_execution.rs"],
    )
    counts = Counter(row["outcome"] for row in rows)
    summary.update(
        model_claims=progress["claims"], progress_report=canonical_digest(progress),
        outcomes={k: counts[k] for k in ("proved", "conditional", "violated", "unsupported", "unproved", "tool-error")},
        wall_seconds=round(time.monotonic() - started, 3),
        passed=(ports["passed"] and codecs["passed"] and wire["passed"]
                and safety["passed"] and requests["passed"] and loops["passed"] and transfers["passed"] and decisions["passed"]
                and order["passed"] and launches["passed"] and completions["passed"]
                and summary["reader_paths"]["passed"] and bool(rows)
                and all(r["passed"] for r in rows) and progress["passed"] and not coverage["gaps"]),
    )
    write(root / "summary.json", summary)
    return 0 if summary["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
