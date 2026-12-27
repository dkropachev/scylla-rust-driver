"""Measure fork CI jobs, then consolidate receipts from exactly one workflow attempt."""

import argparse
from collections import Counter
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import time
import traceback

ROOT = Path(__file__).resolve().parents[1]
BUILD = ROOT / "build"
CHECK = BUILD / "check"
# The inner budget covers *all* stages of a job. The workflow additionally
# bounds compiler setup, container startup and evidence upload.
MINUTES = {"source": 60, "full": 270, "matrix": 215, "loaded": 90, "benchmark": 275, "runtime": 95}
FULL = ("full", "matrix", "loaded", "benchmark", "runtime")
OUTCOMES = ("proved", "conditional", "violated", "unsupported", "unproved", "tool-error")
RACE = "network::connection::stream_slots::tests::stream_slots_fail_all_concurrent_with_allocate"
SENTINELS = {
    "stable": "scylla " + RACE,
    "miri": RACE,
    "doctests": "client::session::Session::query_unpaged",
    "integration": "scylla::integration session::public_contracts::public_query_observations",
}


def read(path):
    return json.loads(path.read_text())


def digest(data):
    return hashlib.sha256(json.dumps(data, sort_keys=True, allow_nan=False).encode()).hexdigest()


def write(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(".tmp")
    temp.write_text(json.dumps(data, indent=2, sort_keys=True, allow_nan=False) + "\n")
    temp.replace(path)


def identity(run_id):
    if subprocess.check_output(["git", "status", "--porcelain"], cwd=ROOT):
        raise ValueError("driver checkout is dirty")
    return dict(driver=subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip(),
                verifier=(ROOT / "contracts/verifier.rev").read_text().strip(),
                lock=hashlib.sha256((ROOT / "Cargo.lock").read_bytes()).hexdigest(), run_id=run_id)


def stages(job):
    check = "/driver/build/check"
    commands = {}
    if job in ("source", "full"):
        commands["coverage-controls"] = ["python3", "-m", "unittest", "-v", "tests.test_complete_coverage_gate"]
        commands["driver-controls"] = ["python3", "/driver/contracts/test_ci.py", "-v"]
        commands["selected"] = ["python3", "-u", "/driver/contracts/check.py", check, "--verifier", "/workspace",
                                "--scope", "full" if job == "full" else "source-contracts",
                                "--budget-seconds", str(MINUTES[job] * 60)]
        commands["operations"] = ["bash", "/driver/contracts/public_ci.sh", job]
        commands["ledger"] = ["python3", "/driver/contracts/handoff.py", check, "--validate"]
        if job == "full":
            commands["extensions"] = [*commands["ledger"], "--all-features"]
    elif job == "matrix":
        commands["trust-controls"] = ["python3", "/driver/contracts/test_trust.py", "-v"]
        for phase in ("empty", "primed", "partition", "features"):
            commands[phase] = ["python3", "-u", "/driver/contracts/build_matrix.py", check, phase]
    elif job == "loaded":
        for stage, script in (("replay", "executable_matrix"), ("controls", "test_executable_matrix")):
            commands[stage] = ["python3", "-u", f"/driver/contracts/{script}.py", check + "/loaded"]
    elif job == "benchmark":
        commands["costs"] = ["python3", "-u", "/driver/contracts/benchmark.py", check,
                             "--scope", "full", "--verifier", "/workspace"]
    elif job == "runtime":
        stable = ["cargo", "+stable", "nextest", "run", "--locked", "--all-features",
                  "--color", "never", "--no-tests", "fail", "-E"]
        commands["stable"] = [*stable, "not binary_id(scylla::integration)"]
        commands["miri"] = ["cargo", "+nightly-2026-08-20", "miri", "test", "--locked", "-p", "scylla", "--lib",
                            "--", "stream_slots_fail_all_concurrent_with_allocate", "stale_responses"]
        commands["cluster"] = ["make", "up"]
        commands["doctests"] = ["cargo", "+stable", "test", "--locked", "--doc", "--all-features"]
        commands["integration"] = [*stable, "binary_id(scylla::integration)"]
    else:
        raise ValueError(job)
    return commands


def measure(command, deadline, log):
    start = time.monotonic()
    free = minimum = shutil.disk_usage(log.parent).free
    remaining = int(deadline - start)
    if remaining <= 0:
        raise TimeoutError("combined stage budget exhausted")
    env = dict(os.environ)
    if command[:2] == ["cargo", "+stable"]:
        env["RUSTFLAGS"] = "--cfg scylla_unstable"
    # GNU timeout bounds the whole command group. Linux wait4 accounts
    # separately for each run, including descendants reaped by that child.
    with log.open("xb") as stream:
        proc = subprocess.Popen(["timeout", "--kill-after=30s", str(remaining), *command], env=env,
                                stdout=stream, stderr=subprocess.STDOUT)
        while True:
            pid, status, usage = os.wait4(proc.pid, os.WNOHANG)
            minimum = min(minimum, shutil.disk_usage(log.parent).free)
            if pid:
                proc.returncode = os.waitstatus_to_exitcode(status)
                break
            time.sleep(1)
    return dict(command=command, exit_code=proc.returncode, seconds=round(time.monotonic() - start, 3),
                peak_process_kib=usage.ru_maxrss, initial_free_bytes=free, minimum_free_bytes=minimum,
                log=log.name, log_sha256=hashlib.sha256(log.read_bytes()).hexdigest())


def runtime_counts(suite, log):
    """Require a passing named case in addition to each test runner's totals."""
    sentinel = SENTINELS[suite]
    if suite in ("stable", "integration"):
        summaries = re.findall(
            r"^ *Summary +\[[^\n]+?\] (\d+) tests? run: (\d+) passed(?: \([^\n]*\))?(?:, (\d+) skipped)?$",
            log, re.MULTILINE)
        if len(summaries) != 1:
            raise ValueError(f"missing {suite} nextest summary")
        total, passed, skipped = summaries[0]
        if total != passed:
            raise ValueError(f"incomplete {suite} nextest run")
        passed, skipped, filtered = int(passed), int(skipped or 0), 0
        names = re.findall(r"^ *PASS +\[[^\n]+?\] +\( *\d+/\d+\) (.+)$", log, re.MULTILINE)
        observed = sentinel in names
    else:
        # Cargo emits separate libtest summaries for each doctest crate.
        summaries = re.findall(r"^test result: ok\. (\d+) passed; 0 failed; (\d+) ignored; "
                               r"0 measured; (\d+) filtered out;", log, re.MULTILINE)
        passed, skipped, filtered = (sum(int(row[i]) for row in summaries) for i in range(3))
        names = re.findall(r"^test (.+) \.\.\. ok$", log, re.MULTILINE)
        if suite == "miri":
            observed = (sentinel in names and passed == 4 and not skipped
                        and len({name for name in names if "::stale_responses::" in name}) == 3)
        else:
            observed = any(f" - {sentinel} (line " in name for name in names)
    if not passed or len(names) != passed or not observed:
        raise ValueError(f"incomplete {suite} pass list or missing {sentinel}")
    return dict(passed=passed, skipped=skipped, filtered=filtered, sentinel=sentinel)


def selected(job, binding, logs):
    if job == "loaded":
        data = read(CHECK / "loaded/matrix.json")
        if data["revision"] != binding["driver"] or not data["files"]:
            raise ValueError("missing current loaded entry records")
        return data
    if job == "runtime":
        tests = {name: runtime_counts(name, (logs / (name + ".log")).read_text()) for name in SENTINELS}
        return dict(tests=tests, ccm="unexamined")
    if job == "benchmark":
        data = read(CHECK / "benchmark.json")
        if (data["revision"] != binding["driver"] or data["cargo_lock_sha256"] != binding["lock"]
                or not data["warm_matches_cold"] or not data["edit_matches_fresh_verification"]
                or data["scope"] != "full" or not data["stable"]["runtime"]["calls_per_sample"]):
            raise ValueError("missing runtime or incremental measurements")
        return data
    if job == "matrix":
        from build_matrix import summarize
        return summarize(CHECK, binding["driver"])
    from source_report import summarize
    return summarize(CHECK, job, binding["driver"], binding["verifier"])


def run(job, run_id):
    logs = BUILD / "logs"
    logs.mkdir(parents=True)
    if CHECK.exists():
        raise ValueError("use a fresh build directory")
    out = BUILD / "receipts" / f"{job}.json"
    start = time.monotonic()
    budget = MINUTES[job] * 60
    result = dict(job=job, identity=identity(run_id), budget_seconds=budget, stages={}, passed=False)
    write(out, result)
    try:
        if job != "runtime":
            verifier = Path("/workspace")
            if (subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=verifier, text=True).strip()
                    != result["identity"]["verifier"] or
                    subprocess.check_output(["git", "status", "--porcelain"], cwd=verifier)):
                raise ValueError("verifier differs from the pinned revision")
        for name, command in stages(job).items():
            print("Running", name, *command, flush=True)
            log = logs / (name + ".log")
            stage = measure(command, start + budget, log)
            result["stages"][name] = stage
            write(out, result)
            print(stage, flush=True)
            if stage["exit_code"]:
                print(log.read_text(errors="replace")[-4000:], flush=True)
                if stage["exit_code"] == 124:
                    raise TimeoutError(f"{name} exceeded the combined deadline, see {log.name}")
                raise ValueError(f"{name} exited {stage['exit_code']}, see {log.name}")
        result["selection"] = selected(job, result["identity"], logs)
        result["selection_sha256"] = digest(result["selection"])
        if result["identity"] != identity(run_id) or time.monotonic() - start > budget:
            raise ValueError("inputs changed or combined deadline exceeded")
        result["passed"] = True
    except Exception as error:
        traceback.print_exc()
        result["error"] = str(error)
        if (CHECK / "summary.json").is_file():
            # Include observed proof failures even when the normal final
            # join cannot run. An interruption never grants positive credit.
            try:
                partial = read(CHECK / "summary.json")
                cases = [r for suite in partial["suites"].values() for r in suite]
                result["failed_cases"] = [row for row in cases if not row.get("passed")]
                result["unfinished"] = partial["remaining_suites"]
                result["progress"] = partial.get("async_progress", {}).get("claims", {})
            except (OSError, ValueError, KeyError, TypeError):
                result["error"] += " (unreadable partial summary)"
    finally:
        result["seconds"] = round(time.monotonic() - start, 3)
        write(out, result)
    return 0 if result["passed"] else 1


def validate(job, receipt, binding):
    if receipt["identity"] != binding or receipt["job"] != job:
        raise ValueError(f"stale {job} receipt")
    expected = stages(job)
    if receipt["passed"] is not True:
        raise ValueError(receipt.get("error", f"{job} interrupted"))
    if (receipt["budget_seconds"] != MINUTES[job] * 60 or not 0 < receipt["seconds"] <= receipt["budget_seconds"]
            or receipt["stages"].keys() != expected.keys()):
        raise ValueError(f"incomplete or over-budget {job} run")
    for name, command in expected.items():
        stage = receipt["stages"][name]
        if (stage["command"] != command or stage["exit_code"] != 0 or not stage["log_sha256"]
                or not stage["seconds"] > 0 or not stage["peak_process_kib"] > 0):
            raise ValueError(f"missing or failed {job}/{name}")
    selected = receipt["selection"]
    if receipt["selection_sha256"] != digest(selected):
        raise ValueError("changed selection receipt")
    if job in ("source", "full", "matrix") and selected["whole_driver"] != "unproved":
        raise ValueError("a selected result cannot assert whole-driver success")
    if job in ("source", "full"):
        if not selected["decoder_requests"]:
            raise ValueError("missing default decoder requests")
        expected = [(f, p) for f in (["default", "including unstable"] if job == "full" else ["default"])
                    for p in ("dev", "release")]
        if ([(r["features"], r["id"]) for r in selected["builds"]] != expected
                or selected["async_clean_replay"] != (job == "full")):
            raise ValueError("missing operation inventory or replay")
        for row in selected["builds"]:
            population = sum(row[k] for k in ("definitions", "instances", "aliases", "boundaries", "unsafe_impls"))
            if (not row["sha256"] or not row["operations"] or not row["roots"]
                    or sum(row["annotations"].values()) != row["definitions"]
                    or sum(row["outcomes"].values()) != population or not row["outcomes"].keys() <= set(OUTCOMES)
                    or not 0 < row["reachable_definitions"] <= row["definitions"]):
                raise ValueError("unaccounted compiler operations")
        for profile in ("dev", "release"):
            proof = selected["projects"].get("source-object/" + profile, {})
            if (proof.get("kind") != "rust-source-object" or proof["profile"] != profile
                    or proof["machine"] != "checked" or proof["linkage"] != "unproved" or not proof["premises"]
                    or set(proof["claims"]) != {"scylla::client::driver_config::positive_timeout",
                                                "scylla::routing::sharding::bias_token"}):
                raise ValueError(f"missing {profile} object transfer")
        stream = selected["stream"]
        if (stream["profile"] != "dev" or stream["outcome"] != "conditional"
                or stream["symbols"] != 23 or not stream["paths"] or not stream["premises"] or not stream["handoff"]
                or set(stream["fairness"]) != {"delivery", "scheduler"}
                or set(stream["certificates"]) != {"events", "progress"} or not all(stream["certificates"].values())):
            raise ValueError("incomplete stream event transfer")
        link = selected["linkage"]
        if (link["entry"] != "_start" or not link["exchange"] or not link["premises"]
                or link["outcome"] != "conditional" or link["session"] != "unproved"
                or link["upstream"] != stream["certificates"]
                or set(link["obligations"]) != {"entry", "providers", "allocation", "runtime", "request"}):
            raise ValueError("incomplete Session linkage or exchange")
        scalar = selected["scalar"]
        counts = Counter()
        for row in scalar["cases"]:
            expected = "violated" if row["role"] == "mutation" else "proved" if job == "full" else "unproved"
            if row["outcome"] != expected or not row["passed"]:
                raise ValueError(f"unexpected {row['outcome']} for {row['name']}")
            counts[expected] += 1
        if not counts or counts != Counter(scalar["outcomes"]):
            raise ValueError("incomplete scalar outcomes")
        if len(selected["progress"]) != 12 or not selected["handoff"]["properties"]:
            raise ValueError("incomplete progress or handoff selection")
        for row in (*selected["progress"].values(), *selected["handoff"]["properties"].values()):
            if row["outcome"] != "conditional" or not row["premises"]:
                raise ValueError("changed conditional claim")
        if "delivery" not in selected["progress"]["async/repoll"]["premises"]:
            raise ValueError("dropped wake delivery assumption")
    if job == "loaded":
        axes = selected["space"]["axes"]
        requests = [dict(defaults=True, features=flags) for flags in ([], axes)]
        expected = Counter((digest(r), p) for r in requests for p in ("dev", "release"))
        actual = Counter((digest(row["request"]), row["profile"]) for pair in selected["builds"].values()
                         for row in pair["empty"]["cells"])
        totals = Counter()
        for pair in selected["builds"].values():
            for row in pair["empty"]["cells"]:
                totals.update(row["outcomes"])
        if (selected["requests"] != requests or actual != expected or selected["selected_cells"] != 4
                or totals != selected["outcomes"] or not totals.keys() <= {"unproved", "conditional", "unsupported"}
                or selected["stable_cells"] != 2 * selected["space"]["requests"]
                or selected["missing_cells"] != selected["stable_cells"] - 4
                or selected["outcomes"]["conditional"] != 4 or sum(selected["outcomes"].values()) != selected["roots"]
                or selected["transferred"] != 0 or selected["complete"] is not False
                or selected["whole_executable"] != "unproved"):
            raise ValueError("incomplete executable matrix or promoted result")
        for pair in selected["builds"].values():
            cold, warm = pair["empty"]["cells"], pair["primed"]["cells"]
            if len(cold) != 2 or len(warm) != 2:
                raise ValueError("missing executable replay")
            for first, second in zip(cold, warm):
                for row, cache in ((first, "empty"), (second, "primed")):
                    build = row["build"]
                    if (build["revision"] != binding["driver"] or build["verifier"] != binding["verifier"]
                            or build["cache"] != cache or not row["premises"] or not row["runtime_obligations"]
                            or row["executable"] != "unproved" or row["outcomes"]["conditional"] != 1
                            or row["checked"]["variants"] != list(range(11))
                            or sum(row["outcomes"].values()) != row["roots"]
                            or build["request"] != row["request"] or build["profile"] != row["profile"]
                            or any(row[k] != first[k] for k in ("request", "profile", "outcomes", "checked", "premises"))):
                        raise ValueError("stale or divergent executable replay")
    if job == "matrix":
        if not selected["equivalent_default_decoders"]:
            raise ValueError("clean and incremental decoder checks disagree")
        expected = selected["space"]["requests"] - selected["unexamined_requests"]
        for profile in ("dev", "release"):
            rows = [r for r in selected["builds"] if r["profile"] == profile]
            if (not rows or len({digest(r["request"]) for r in rows}) != len(rows) or len(rows) != expected
                    or len({r["class_id"] for r in rows}) != selected["checked_classes"][profile]
                    or any(r["outcome"] != "conditional" or not r["premises"] or len(r["claims"]) != 2 for r in rows)):
                raise ValueError(f"missing or changed {profile} feature certificate")
    if job == "runtime":
        tests = selected["tests"]
        if tests.keys() != SENTINELS.keys() or selected["ccm"] != "unexamined":
            raise ValueError("missing regression suite")
        for name, row in tests.items():
            if (row["sentinel"] != SENTINELS[name] or row["passed"] < 1
                    or min(row["skipped"], row["filtered"]) < 0
                    or name == "miri" and (row["passed"] != 4 or row["skipped"])):
                raise ValueError(f"empty or incomplete {name} suite")
    if job == "benchmark" and not (selected["warm_matches_cold"] and selected["edit_matches_fresh_verification"]
                                  and selected["stable"]["runtime"]["calls_per_sample"]):
        raise ValueError("missing runtime or incremental observations")


def consolidate(scope, directory, binding):
    jobs = FULL if scope == "full" else ("source",)
    reports, errors = {}, []
    for job in jobs:
        receipt = None
        try:
            receipt = read(directory / f"{job}.json")
            validate(job, receipt, binding)
            reports[job] = receipt
        except (OSError, ValueError, KeyError, TypeError, AttributeError) as error:
            errors.append(f"{job} — {error}")
            if isinstance(receipt, dict) and receipt.get("identity") == binding and receipt.get("passed") is False:
                reports[job] = receipt
    blockers = []
    if not errors:
        selected = reports[scope]["selection"]
        space = selected["space"]
        if scope == "full":
            matrix = reports["matrix"]["selection"]
            loaded = reports["loaded"]["selection"]
            blockers.append(f'{loaded["missing_cells"]} unexamined executable configurations. '
                            'Loaded entry checks leave Session execution unproved.')
            if matrix["space"] != space or loaded["space"] != space:
                errors.append("driver and matrix select different Cargo inputs")
            wanted = Counter((profile, digest(request)) for profile in ("dev", "release")
                             for request in selected["decoder_requests"])
            if Counter((r["profile"], digest(r["request"])) for r in matrix["builds"]) != wanted:
                errors.append("driver and matrix select different decoder requests")
            checked = space["requests"] - matrix["unexamined_requests"]
            blockers.append(f"Only {checked} of {space['requests']} stable requests per profile have decoder certificates. "
                            f"The remaining {matrix['unexamined_requests']} lack them.")
        else:
            blockers.append(f"PR selection omits {', '.join(FULL)}. The stable domain has {space['requests']} requests per profile.")
        for row in selected["builds"]:
            if row["blockers"]:
                blockers.append(f"{row['features']} {row['id']} has unresolved operations. See {row['operations']}.")
    # The adapters provide scoped evidence only. There is no general theorem
    # transferring it across root feature sets, reachable helpers or builds.
    blockers.extend(["Complete cross-subsystem refinement and replay across all reachable bodies remain open.",
                     "Compiler, dependency, scheduler and wake guarantees remain explicit assumptions.",
                     "The static exchange leaves dynamic Session startup, providers and request execution unproved."])
    return dict(kind="rust-driver-ci", schema_version=1, identity=binding, scope=scope, jobs=reports,
                errors=errors, selected_passed=not errors,
                whole_driver="tool-error" if errors else "unproved", blockers=blockers,
                progress_discharged_by_safety=False, outcomes=OUTCOMES)


def markdown(report):
    lines = ["# Rust driver contract checks", "",
             f"Driver `{report['identity']['driver']}` · Verifier `{report['identity']['verifier']}`",
             f"Selected {report['scope']} checks **{'passed' if report['selected_passed'] else 'failed'}**.",
             f"Whole driver **{report['whole_driver']}**.", "",
             "| Job | Seconds | Budget (s) | Peak process KiB | Minimum free GiB |",
             "|---|---:|---:|---:|---:|"]
    for job, row in report["jobs"].items():
        phases = list(row.get("stages", {}).values())
        if phases:
            lines.append(f"| {job} | {row.get('seconds', 'interrupted')} | {row['budget_seconds']} | "
                         f"{max(s['peak_process_kib'] for s in phases)} | "
                         f"{min(s['minimum_free_bytes'] for s in phases) / 2**30:.2f} |")
    if report["selected_passed"]:
        data = report["jobs"][report["scope"]]["selection"]
        lines.extend(["", "## Operation inventories", "", "| Features | Profile | Roots | Source laws | Pending | "
                      "Reachable definitions | Reachable instances | Open boundaries | Listing |",
                      "|---|---|---:|---:|---:|---:|---:|---:|---|"])
        for row in data["builds"]:
            lines.append(f"| {row['features']} | {row['id']} | {row['roots']} | {row['complete_public_source_laws']} | "
                         f"{row['annotations']['pending']} | {row['reachable_definitions']} | "
                         f"{row['reachable_instances']} | {row['reachable_boundaries']} | `{row['operations']}` |")
        lines.extend(["", "## Selected dev scalar cases", "", "| Role | " + " | ".join(OUTCOMES) + " |",
                      "|---|" + "---:|" * len(OUTCOMES)])
        for role in ("production", "composition", "mutation"):
            counts = Counter(r["outcome"] for r in data["scalar"]["cases"] if r["role"] == role)
            lines.append(f"| {role} | " + " | ".join(str(counts[key]) for key in OUTCOMES) + " |")
        lines.extend(["", "Mutation cases require checked counterexamples. "
                      "The selected progress claims are conditional.",
                      "See `coverage.json` for operation premises and job artifacts for kernel logs."])
        if report["scope"] == "full":
            matrix = report["jobs"]["matrix"]["selection"]
            benchmark = report["jobs"]["benchmark"]["selection"]
            delta = benchmark["stable"]["runtime"]["median_delta_percent"]
            classes = matrix["checked_classes"]
            lines.extend(["", "Default decoder replay agreed in both profiles. "
                          f"Checked feature classes totaled {classes['dev']} in dev and {classes['release']} in release.",
                          f"Routing microbenchmark median delta with annotations {delta:+.3f}%.",
                          f"Warm evidence hits {benchmark['phases']['warm']['hits']}. "
                          f"Edited misses {benchmark['phases']['edit']['misses']}."])
            lines.extend(["", "## Runtime regressions", "", "| Suite | Passed | Skipped | Filtered by libtest |",
                          "|---|---:|---:|---:|"])
            for suite, row in report["jobs"]["runtime"]["selection"]["tests"].items():
                lines.append(f"| {suite} | {row['passed']} | {row['skipped']} | {row['filtered']} |")
    lines.extend(["", "## Blockers", "", *("- " + s for s in report["errors"] + report["blockers"])])
    return "\n".join(lines) + "\n"


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)
    task = sub.add_parser("run")
    task.add_argument("job", choices=MINUTES)
    gate = sub.add_parser("gate")
    gate.add_argument("scope", choices=("source", "full"))
    gate.add_argument("--require-whole", action="store_true")
    for command in (task, gate):
        command.add_argument("--run-id", required=True)
    args = parser.parse_args()
    if args.action == "run":
        raise SystemExit(run(args.job, args.run_id))
    report = consolidate(args.scope, BUILD / "receipts", identity(args.run_id))
    write(BUILD / "coverage.json", report)
    text = markdown(report)
    (BUILD / "coverage.md").write_text(text)
    print(text)
    raise SystemExit(int(not report["selected_passed"] or (args.require_whole and report["whole_driver"] != "proved")))
