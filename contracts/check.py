"""Check driver contracts and protocol models with optional full Rattle correspondence."""

import argparse
from collections import Counter
import json
import os
from pathlib import Path
import subprocess
import time

import cpp_contracts
from cpp_contracts.rust_frontend import extract_rust_shared_input
from cpp_contracts.rust_frontend.inventory import inventory_from_bundle
from cpp_contracts.shared.schema import canonical_digest
from cpp_contracts.shared.verify import assess_shared_source
from cpp_contracts.suites import Suite
from cpp_contracts.suites.rust import run_rust_suite
from cpp_contracts.verification import ProofTools
from cpp_contracts.verification.temporal import verify_progress_model
from allocation import verify_scan
from attempt_consistency import verify_attempts
from page_consistency import inspect_pages
from orphan_progress import verify_retirement
from placement import verify_placement
from prepared import verify_prepared
from poll_work import verify_work
from retry_accounting import verify_retry
from execution_limits import verify_limits
from completion import verify_completion
from query import verify_query
from paging import verify_paging
from async_evidence import markdown, verify_async
from awaits import live_awaits
from bindings import bind_claims
from inventory import PACKAGES, backlog
from callbacks import verify_callback
from observers import verify_observers
from test_observers import check_observer_rejections
from decisions import decision_paths
from ownership import ownership_paths
from progress import CLAIMS
from readers import reader_paths, verify_readers
from lifecycle import lifecycle
from ports import port_paths, range_path, verify_ports
from wire import wire_model, wire_paths
from synchronization import completion_paths, launch_order, request_paths, shutdown_publication, slot_order
from scalars import ROOT, SUITES, plan
from slot_loops import slot_loops
from slot_layout import layout_controls
from test_paths import check_rejections, check_wire_rejections
from test_attempt_consistency import check_attempt_rejections
from test_poll_work import check_poll_rejections
from test_retry_accounting import check_retry_rejections
from test_execution_limits import check_limit_rejections
from test_orphan_progress import check_orphan_rejections

# Theorems that compose production functions live alongside the negative
# fixtures. They have no counterpart in an ordinary driver build.
LEMMAS = {"zig_zag_reverse", "zig_zag_round_trip", "vint_word_round_trip"}


def write(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n")


def verdict(item, witness, scope):
    stages = item["evidence_stages"]
    if stages["source_to_model"]["status"] != "checked" or item["binding"]["external_assumptions"]:
        return False
    mir = stages["ir_to_rattle_mir"]
    if scope == "full" and (mir["status"] != "checked" or not mir.get("retained_artifacts")
                            or not mir.get("selected_verdict")):
        return False
    if witness is None:
        return (item["outcome"] == ("proved" if scope == "full" else "unproved")
                and stages["source_contract"]["status"] == "checked"
                and bool(stages["source_contract"]["kernel_log_sha256"]))
    evidence = item.get("counterevidence", {})
    return (item["outcome"] == "violated" and evidence.get("status") == "checked"
            and evidence.get("arguments") == witness
            and evidence.get("checks", {}).get("kernels", {}).get("status") == "checked")


def save_summary(root, summary):
    write(root / "summary.json", summary)
    lines = [
        "# Driver verification", "",
        f"Driver `{summary['source_revision']}`  ",
        f"Verifier `{summary['verifier_revision']}`  ",
        f"Scope `{summary['scope']}`  ",
        summary["guarantee"], "",
        f"Selected checks **{'passed' if summary['passed'] else 'incomplete or failed'}**. "
        "Whole-driver verification remains **unproved**.",
        f"Elapsed time {summary.get('wall_seconds', 'pending')} seconds. "
        f"Budget {summary.get('budget_seconds') or 'unset'}. Over budget {summary.get('over_budget', 'pending')}.",
        "", "## Safety cases", "",
        "| Case | Definition | Role | Source | MIR | Outcome | Evidence |",
        "|---|---|---|---|---|---|---|",
    ]
    for cases in summary["suites"].values():
        for row in cases:
            loc = row["source"]
            lines.append(f"| {row['name']} | `{row['function']}` | {row['role']} | "
                         f"{row['source_contract']} | {row['mir']} | {row['outcome']} | "
                         f"[{loc['file']}#{loc['line']}]({row['receipt']}) |")
    lines += ["", "## Coverage", ""]
    for name, package in summary["coverage"]["packages"].items():
        c = package["counts"]
        lines.append(f"- [{name}](inventory/{name}/inventory.json) has {c['definitions']} bodies, "
                     f"{c['pending']} pending annotations and {c['unsupported']} unsupported bodies. "
                     f"Unexamined profiles include {', '.join(package['unexamined'])}.")
    lines.append(f"- Unmatched planned targets {len(summary['coverage']['gaps'])}")
    if summary["remaining_suites"]:
        lines.append("- Unfinished suites " + ", ".join(summary["remaining_suites"]))
    layout = summary["slot_layout"]
    lines += ["", "## Stream layout", "",
              f"The [bitmap search](allocation/report.json) check returned **{summary['allocation']['passed']}**.",
              "The bound counts scan steps. Success and a wall-clock deadline are separate guarantees.", "",
              f"[Per-orphan retirement](retirement/binding.json) with a lifetime limit is "
              f"**{summary['retirement']['outcome']}**. Without the limit, a silent peer can retain one orphan.", "",
              f"Mapping **{layout['status']}** over {layout.get('checked_ids', 0)} IDs. "
              f"Checked {len(layout.get('negatives', {}))} layout mutations.",
              "", "## Live control flow", "",
              f"The [profiles and observer isolation](observers/binding.json) result is **{summary['observers']['outcome']}**.",
              f"The [session limits](execution-limits/binding.json) result is **{summary['limits']['outcome']}**.",
              f"The [retry accounting](retry/binding.json) check returned **{summary['retry']['passed']}**.",
              f"The [retry policy and consistency](attempts/binding.json) result is **{summary['attempts']['outcome']}**.",
              f"The [per-poll work bound](poll-work/binding.json) check returned **{summary['poll_work']['passed']}**.",
              "The [poll paths](awaits.json) cover uncancelled invocations under the listed runtime premises.",
              ""]
    for name, result in summary["live_awaits"]["checks"].items():
        lines.append(f"- {name} — {result['status']}, {result['cycles']} premise omission cycles, "
                     f"{result['steps']} ranked or terminal paths")
    if "completion" in summary:
        lines += ["", "## Public request completion", "",
                  "The [source binding](completion/binding.json) records assumptions, caller paths and witnesses.", ""]
        for name, case in summary["completion"]["claims"].items():
            lines.append(f"- [{name}]({case['project']}/report.json) covers {len(case['entries'])} methods "
                         f"with {len(case['omitted'])} omission cycles.")
    if "query" in summary:
        lines += ["", "## Query execution", "",
                  f"The [query binding](query/binding.json) covers {summary['query']['claims']} conditional laws.",
                  "See the [safety model](query/model/report.json) and separate completion transfers.", ""]
    if "paging" in summary:
        lines += ["", "## Automatic paging", "",
                  f"The [pager binding](paging/binding.json) covers {summary['paging']['claims']} conditional laws.",
                  "See the [FIFO proof](paging/model/report.json) and [traversal proof](paging/progress/report.json).", ""]
    if "callback" in summary:
        callback = summary["callback"]
        lines += ["", "## Retry callback", ""]
        if callback["passed"]:
            lines += ["[Fallthrough decision](fallthrough/report.json) checked in both kernels. "
                      "Other policies still require termination and retry bounds.", ""]
        else:
            lines += [f"Fallthrough decision {callback['status']}. {callback.get('reason', '')}", ""]
    if "async_progress" in summary:
        lines += markdown(summary["async_progress"])
    lines += ["", "## Conditional models", "",
              f"The [cursor model](readers/report.json) has {len(summary['reader_model']['claims'])} "
              f"theorems. Model checks passed {summary['reader_model']['passed']}.", "",
              f"The [placement checks](placement/binding.json) passed **{summary['placement']['passed']}**. "
              "See the [snapshot](placement/safety/report.json) and "
              "[plan exhaustion](placement/progress/report.json) models. Full Rust refinement remains open.", "",
              f"The [port arithmetic model](ports/report.json) has {len(summary['port_model']['claims'])} "
              f"theorems. Model checks passed {summary['port_model']['passed']}. "
              f"Selection paths matched {summary['port_paths']['passed']}.", "",
              "The [stream model](lifecycle.json) and [wire model](wire.json) retain their premises and results. "
              "Rust refinement remains unproved. Test outcomes are separate.", ""]
    for claim in summary.get("model_claims", ()):
        lines += [f"### {claim['theorem']} ({claim['model_status']})", ""]
        binding = claim["source_binding"]
        lines += [f"Production binding **{claim['binding_status']}** across "
                  f"{len(binding['definitions'])} definitions and {len(binding['edges'])} call edges. "
                  f"Rust correspondence **{claim['source_correspondence']}**. "
                  f"Open obligations include {binding['remaining']}.", ""]
        lines.extend(f"- {name} — {text}" for name, text in claim["premises"].items())
        lines.append("")
    lines += ["[Progress receipts](progress/report.json) · [Machine-readable results](summary.json)"]
    (root / "summary.md").write_text("\n".join(lines) + "\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--verifier", type=Path, required=True)
    parser.add_argument("--scope", choices=("source-contracts", "full"), default="source-contracts")
    parser.add_argument("--replay-async", type=Path, help="also compare a retained async/ proof directory")
    parser.add_argument("--budget-seconds", type=int, help="flag runs exceeding the CI budget")
    args = parser.parse_args()
    if args.budget_seconds is not None and args.budget_seconds <= 0:
        parser.error("budget must be positive")
    started = time.monotonic()
    root = args.output.resolve()
    if not root.is_relative_to(ROOT / "build"):
        parser.error("use a fresh output under build/")
    root.mkdir(parents=True, exist_ok=False)
    verifier = args.verifier.resolve()
    if Path(cpp_contracts.__file__).resolve().parents[1] != verifier:
        parser.error("PYTHONPATH must select the verifier checkout")
    revision = subprocess.check_output(["git", "-C", verifier, "rev-parse", "HEAD"], text=True).strip()
    if revision != (ROOT / "contracts/verifier.rev").read_text().strip():
        parser.error("verifier checkout must match contracts/verifier.rev")
    if subprocess.check_output(["git", "-C", verifier, "status", "--porcelain", "--untracked-files=no"]):
        parser.error("verifier checkout must be clean")
    lock = verifier / "environment/toolchain.lock.json"
    tools = ProofTools(Path("/opt/rattle/rattle"), Path("/usr/local/bin/antt"),
                       Path("/usr/local/bin/antt-core"), Path("/usr/local/bin/bazel"), timeout=1800 if args.scope == "full" else 120)
    os.environ.pop("RUSTFLAGS", None)

    def options(package):
        return dict(package=package, profile="dev", declared_profiles=("rust-release",),
                    target_dir=ROOT / "build/check-target",
                    driver_binary=verifier / "rust/driver/target/debug/cpp-contracts-rustc-driver")

    def extract(package, inventory=False, features=()):
        bundle = extract_rust_shared_input(
            ROOT / "Cargo.toml", include_uncontracted=inventory, features=features, **options(package))
        if not bundle["source_revision"] or bundle["source_dirty"] is not False:
            raise ValueError("proof checks require a clean driver revision")
        return bundle

    ordinary = {}
    for package in PACKAGES:
        selected = extract(package, inventory=True)
        ordinary.update({u["target_id"]: u for u in selected["profiles"][0]["units"]
                         if u["contract"]["status"] != "pending"})
        inv = inventory_from_bundle(selected)
        if package == "scylla":
            bundle, driver = selected, inv
        if package == "scylla-cql":
            cql = inv
        if package == "scylla-cql-core":
            core = inv
            readers = reader_paths(inv)
            cursor = verify_readers(ROOT, lock, root / "readers", tools)
            print("cursor arithmetic", cursor["passed"])
            codecs = wire_paths(inv)
            if codecs["passed"]:
                check_wire_rejections(inv)
            wire = wire_model()
            write(root / "wire.json", wire)
            print("CQL reader and VInt paths", readers["passed"], codecs["passed"], wire["passed"])
        write(root / "inventory" / package / "inventory.json", inv)
    placement = verify_placement(driver, lock, root / "placement", tools)
    write(root / "placement/binding.json", placement)
    print("snapshot placement and finite plans", placement["passed"], len(placement["negatives"]), "controls")
    ports = range_path(driver)
    choices = port_paths(driver)
    arithmetic = verify_ports(ROOT, lock, root / "ports", tools)
    print("port range adapter, selection and arithmetic", ports["passed"], choices["passed"], arithmetic["passed"])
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
    layout = layout_controls(driver, loops)
    print("slot mapping and index mutations", layout["passed"])
    scan = verify_scan(driver, layout, lock, root / "allocation", tools)
    print("allocation rank and source", scan["passed"])
    retirement = verify_retirement(driver, lock, root / "retirement", tools)
    retirement["rejections"] = check_orphan_rejections(driver)
    print("per-orphan retirement", retirement["outcome"], len(retirement["omitted"]), "omission cycles")
    safety = lifecycle(completions, transfers, loops, layout)
    write(root / "lifecycle.json", safety)
    print("stream safety and fair progress model", safety["passed"])
    order = slot_order(driver)
    visibility = shutdown_publication(driver)
    print("shutdown publication and two weaker fences", visibility["passed"])
    launches = launch_order(driver)
    print("speculative launch order", launches["status"])
    live = live_awaits(driver, requests, launches)
    write(root / "awaits.json", live)
    print("live poll paths and retry rank", live["passed"])
    work = verify_work(driver, cql, scan, live, lock, root / "poll-work", tools)
    work["negatives"] = check_poll_rejections(driver, live)
    write(root / "poll-work/binding.json", work)
    print("per-poll work and cooperative wake", work["passed"])
    retry = verify_retry(driver, lock, root / "retry", tools)
    retry["negatives"] = check_retry_rejections(driver)
    write(root / "retry/binding.json", retry)
    print("finite retry and child accounting", retry["passed"], retry["wall_seconds"], "seconds")
    limits = verify_limits(driver, work, retry, retirement, lock, root / "execution-limits", tools)
    limits["negatives"] = check_limit_rejections(driver)
    write(root / "execution-limits/binding.json", limits)
    print("session limits", limits["outcome"])
    attempts = verify_attempts(driver, retry, lock, root / "attempts", tools)
    attempts["binding"]["pages"] = inspect_pages(driver, limits)
    attempts["negatives"] = check_attempt_rejections(driver)
    write(root / "attempts/binding.json", attempts)
    print("attempt consistency", attempts["outcome"], len(attempts["negatives"]), "mutations")
    prepared = verify_prepared((driver, cql, core), attempts, limits, lock, root / "prepared", tools)
    write(root / "prepared/binding.json", prepared)
    print("prepared identity and binding", prepared["passed"], prepared["mutations"], "mutations")
    print("stream order", sum(c["status"] == "checked" for c in order["checks"]), "/", len(order["checks"]))
    coverage = backlog(root / "inventory")
    write(root / "inventory/backlog.json", coverage)
    summary = {
        "scope": args.scope, "source_revision": coverage["source_revision"], "whole_driver": "unproved",
        "verifier_revision": revision,
        "budget_seconds": args.budget_seconds, "remaining_suites": list(SUITES),
        "guarantee": ("Selected source contracts and Rattle correspondence. Live control flow is conditional on runtime premises."
                      if args.scope == "full" else "Source kernels only. Rattle correspondence remains open."),
        "coverage": coverage, "stream_order": order, "launch_order": launches,
        "shutdown_publication": visibility,
        "live_awaits": {"digest": canonical_digest(live), "passed": live["passed"],
                        "checks": {k: {"status": r["status"], "cycles": len(r.get("omitted", {})),
                                       "steps": len(r.get("steps", []))}
                                   for k, r in live["checks"].items()}},
        "prepared": prepared,
        "placement": {"passed": placement["passed"], "digest": canonical_digest(placement)},
        "range_path": ports, "port_paths": choices, "wire_paths": codecs,
        "reader_model": {"digest": canonical_digest(cursor), "passed": cursor["passed"],
                         "claims": cursor["claims"]},
        "port_model": {"digest": canonical_digest(arithmetic), "passed": arithmetic["passed"],
                       "claims": arithmetic["claims"]},
        "wire_model": {"scope": wire["scope"], "digest": canonical_digest(wire),
                       "assumptions": wire["assumptions"], "source_correspondence": wire["source_correspondence"],
                       "passed": wire["passed"]},
        "request_paths": requests, "reader_paths": readers, "slot_loops": loops, "slot_layout": layout,
        "limits": {"outcome": limits["outcome"], "digest": canonical_digest(limits)},
        "attempts": {"outcome": attempts["outcome"], "digest": canonical_digest(attempts)},
        "retry": {"passed": retry["passed"], "digest": canonical_digest(retry)},
        "retirement": retirement,
        "allocation": scan, "poll_work": {"passed": work["passed"], "digest": canonical_digest(work)},
        "ownership_paths": transfers, "decision_paths": decisions,
        "stream_model": {"digest": canonical_digest(safety), "scope": safety["scope"],
                         "status": safety.get("closure", {}).get("status", "unsupported"),
                         "source_correspondence": safety["source_correspondence"],
                         "progress": [{"claim": r["claim"], "fair_paths": r["fair_paths"],
                                       "omissions": len(r["omitted"]), "passed": r["passed"]}
                                      for r in safety.get("progress", [])],
                         "assumptions": safety["assumptions"], "passed": safety["passed"]},
        "completion_paths": completions, "suites": {}, "reports": {}, "passed": False,
    }
    measured = inventory_from_bundle(extract("scylla", inventory=True, features=("metrics",)))
    observers = verify_observers(driver, measured, lock, root / "observers", tools)
    observers["negatives"] = dict(disabled=check_observer_rejections(driver, False),
                                  enabled=check_observer_rejections(measured, True))
    del measured
    write(root / "observers/binding.json", observers)
    summary["observers"] = {"outcome": observers["outcome"], "digest": canonical_digest(observers)}
    print("profiles and observer isolation", observers["outcome"], flush=True)
    save_summary(root, summary)

    def refresh():
        refreshed_cql = inventory_from_bundle(extract("scylla-cql", inventory=True))
        refreshed = extract("scylla", inventory=True)
        return refreshed, inventory_from_bundle(refreshed), refreshed_cql

    summary["async_progress"] = verify_async(
        root, bundle, driver, cql, lock, tools, replay=args.replay_async,
        refresh=refresh if args.scope == "full" else None,
    )
    completion = verify_completion(bundle, driver, cql, lock, root / "completion", tools,
                                   summary["async_progress"], limits, work, retry, retirement)
    write(root / "completion/binding.json", completion)
    summary["completion"] = completion
    query = verify_query((driver, cql, core), completion, prepared, attempts, lock, root / "query", tools)
    write(root / "query/binding.json", query)
    summary["query"] = query
    print("query execution", query["claims"], "laws", len(query["mutations"]), "source controls", flush=True)
    paging = verify_paging(driver, cql, attempts, query, lock, root / "paging", tools)
    write(root / "paging/binding.json", paging)
    summary["paging"] = paging
    print("automatic paging", paging["claims"], "laws", len(paging["mutations"]), "source controls", flush=True)
    summary["callback"] = verify_callback(bundle, lock, root, tools, summary["async_progress"])
    print("fallthrough callback", summary["callback"]["passed"], flush=True)
    save_summary(root, summary)
    os.environ["RUSTFLAGS"] = "--cfg scylla_contract_mutations"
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

        project = root / package
        if args.scope == "full":
            combined = Suite(
                "driver-" + package,
                tuple(area for suite in selections.values() for area in suite.required_areas),
                tuple(case for suite in selections.values() for case in suite.cases),
                require_negative_per_area=True,
            )
            full = run_rust_suite(combined, ROOT / "Cargo.toml", lock, project, tools,
                                  counterexamples=witnesses, **options(package))
            project = project / "verification"
            report = json.loads((project / "report.json").read_text())
            if (full["verification_digest"] != canonical_digest(report)
                    or full["source_revision"] != initial["source_revision"]):
                raise RuntimeError("the full suite report changed")
            summary.setdefault("full_suites", {})[package] = {
                "digest": canonical_digest(full), "passed": full["passed"]}
        else:
            report = assess_shared_source(lambda: extract(package), lock, project, tools,
                                          counterexamples=witnesses)
            if report["inputs_fingerprint"] != canonical_digest(initial):
                raise RuntimeError("the source selection changed")
        summary["reports"][package] = canonical_digest(report)
        items = {f["target_id"]: f for f in report["profiles"][0]["functions"]}
        if (initial["source_revision"] != summary["source_revision"]
                or any(items[u["target_id"]]["binding"]["unit_fingerprint"] != u["unit_fingerprint"]
                       for u in initial["profiles"][0]["units"])):
            raise RuntimeError("the Cargo selection changed during proof checking")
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
                    "outcome": item["outcome"], "reason": item.get("reason"), "source": item["source"],
                    "receipt": str(project.relative_to(root) / item["binding"]["fingerprint"] / "result.json"),
                    "source_contract": stages["source_contract"]["status"],
                    "mir": stages["ir_to_rattle_mir"]["status"], "binding": item["binding"]["fingerprint"],
                    "assumptions": item["binding"]["external_assumptions"],
                    "witness": witness, "role": role, "ordinary_build_match": match,
                    "passed": verdict(item, witness, args.scope) and match is not False,
                }
                cases.append(row)
                rows.append(row)
            summary["suites"][suite] = cases
            summary["remaining_suites"].remove(suite)
            print(suite, sum(c["passed"] for c in cases), "/", len(cases), flush=True)
        save_summary(root, summary)
    src = ROOT / "scylla/src"
    progress = verify_progress_model(
        ROOT / "contracts/Progress.antt", CLAIMS, lock, root / "progress", tools,
        context=[ROOT / "contracts/progress.py", ROOT / "contracts/awaits.py", src / "network/connection.rs",
                 src / "network/connection/stream_slots.rs", src / "policies/speculative_execution.rs"],
    )
    claims = bind_claims(progress, driver, summary)
    for claim in claims:
        print(claim["theorem"], "binding", claim["binding_status"], "model", claim["model_status"],
              "Rust correspondence", claim["source_correspondence"])
    counts = Counter(row["outcome"] for row in rows)
    elapsed = time.monotonic() - started
    over_budget = args.budget_seconds is not None and elapsed > args.budget_seconds
    full_ok = args.scope != "full" or (summary.get("full_suites", {}).keys() == summary["reports"].keys()
                                        and all(r["passed"] for r in summary["full_suites"].values()))
    summary.update(
        model_claims=claims, progress_report=canonical_digest(progress),
        outcomes={k: counts[k] for k in ("proved", "conditional", "violated", "unsupported", "unproved", "tool-error")},
        wall_seconds=round(elapsed, 3), over_budget=over_budget,
        passed=(full_ok and summary["async_progress"]["passed"] and summary["callback"]["passed"] and observers["passed"]
                and not over_budget and not summary["remaining_suites"]
                and placement["passed"] and prepared["passed"]
                and ports["passed"] and choices["passed"] and arithmetic["passed"] and codecs["passed"] and wire["passed"]
                and safety["passed"] and scan["passed"] and work["passed"] and retry["passed"]
                and live["passed"] and requests["passed"] and loops["passed"] and transfers["passed"] and decisions["passed"]
                and retirement["passed"] and limits["passed"] and attempts["passed"] and completion["passed"]
                and query["passed"] and paging["passed"]
                and order["passed"] and visibility["passed"] and launches["passed"] and completions["passed"]
                and summary["reader_paths"]["passed"] and cursor["passed"] and bool(rows)
                and all(r["passed"] for r in rows) and progress["passed"] and not coverage["gaps"]
                and all(c["binding_status"] == "checked" for c in claims)),
    )
    save_summary(root, summary)
    return 0 if summary["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
