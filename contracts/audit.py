"""Run the stricter contracts audit from the pinned offline proof container."""

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import tomllib


ROOT = Path(__file__).resolve().parents[1]


def profile_functions(rows, registry):
    fields = (
        "target_id", "qualified_name", "source_file",
        "annotation_status", "proof_status", "progress",
    )
    functions = []
    for row in rows:
        target = {field: row[field] for field in fields}
        assumptions = set()
        for boundary in row["active_boundaries"]:
            key = boundary["boundary_id"]
            assumptions.add(key)
            # MIR call-site obligations can share a registry ID while
            # carrying a different premise. Preserve those obligations.
            entry = registry.get(key)
            if not entry:
                continue
            required = entry.get("required_assumptions", [])
            if (
                boundary["category"] == entry["category"]
                and boundary["reason"] == entry["rationale"]
                and boundary["assumption_text"] == "; ".join(a["description"] for a in required)
            ):
                assumptions.update(a["id"] for a in required)
        target["assumptions"] = sorted(assumptions)
        functions.append(target)
    return functions


def main():
    os.chdir(ROOT)
    cli = os.environ.get("CONTRACTS_CLI", "contracts")
    driver = os.environ["CPP_CONTRACTS_DRIVER_BIN"]
    config = tomllib.loads(Path("contracts.toml").read_text())
    build = ROOT / "build"
    build.mkdir(exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix="contracts-audit-", dir=build))
    print(f"Writing audit evidence to {output}", flush=True)

    def git(*args):
        return subprocess.check_output(["git", *args], text=True).strip()

    revision = git("rev-parse", "HEAD")
    dirty = bool(git("status", "--porcelain"))
    failed = False

    def run(*args, report=None):
        # Keep collecting diagnostics after policy failures. Abort on tool errors.
        nonlocal failed
        command = [cli, "--container", "never", "--root", ROOT, *args]
        if report:
            command.extend(["--format", "json"])
            with report.open("x") as stream:
                result = subprocess.run(command, stdout=stream)
        else:
            result = subprocess.run(command, stdout=subprocess.DEVNULL)
        if result.returncode == 1:
            failed = True
        else:
            result.check_returncode()

    def check_report(path, rules):
        nonlocal failed
        flags = "-se" if rules == "check-report.jq" else "-e"
        result = subprocess.run(
            ["jq", flags, "-f", ROOT / "contracts" / rules, path],
            stdout=subprocess.DEVNULL,
        )
        if result.returncode in (1, 5):
            print(f"Evidence check failed for {path.name}", file=sys.stderr)
            failed = True
        else:
            result.check_returncode()

    macros = output / "macros.json"
    run(
        "verify-macros", "--target-dir", build / "probe-target",
        "--verify-expanded-mir", "--driver-bin", driver, "--out", macros,
    )
    check_report(macros, "check-macros.jq")
    probes = json.loads(macros.read_text())
    if not probes["expanded_mir_requested"] or not probes["outcomes"]:
        raise ValueError("Missing expanded MIR audit")
    receipts = [o["expanded_mir"] for o in probes["outcomes"] if "expanded_mir" in o]
    print(f"Derive probes compiled {len(receipts)} of {probes['total_probes']}")
    print(
        f"Generated targets unproved {sum(r['unproved_count'] for r in receipts)} "
        f"of {sum(r['target_count'] for r in receipts)}",
        flush=True,
    )
    coverage = output / "coverage.json"
    run("inventory", "--driver", driver, "--workspace-coverage", coverage)
    boundaries = tomllib.loads(Path(config["boundaries"]["registry"]).read_text())
    registry = {entry["id"]: entry for entry in boundaries["entries"]}
    profiles = []
    reports = []

    def verify(name, path, *selection):
        run(
            "--output", path, "verify", "--manifest-path", ROOT / "Cargo.toml",
            *selection, "--profile", name, "--driver-bin", driver,
            "--check-error-sources", "--no-cache", "--json",
        )
        check_report(path, "check-report.jq")
        report = json.loads(path.read_text())
        rows = report["verdicts"]
        if not rows or len(rows) != report["target_count"] or report["profile"].split(":")[0] != name:
            raise ValueError(f"Incomplete or mismatched verification report for {path.name}")
        print(f"{path.name} violations {report['violated_count']} of {len(rows)}", flush=True)
        return rows

    for name, profile in config["profiles"].items():
        path = output / f"{name}.json"
        verify(name, path, "--all-targets", "--cargo-check", "--target-dir", build / "cargo-target")
        reports.extend(["--verify", path])
        rows = verify(name, output / f"joint-{name}.json", "--library-inventory", coverage)
        functions = profile_functions(rows, registry)
        profiles.append({
            "id": name, "status": "checked", "configuration": profile,
            "source_revision": revision, "source_dirty": dirty, "functions": functions,
        })

    if git("rev-parse", "HEAD") != revision or bool(git("status", "--porcelain")) != dirty:
        raise RuntimeError("Source revision or working tree status changed during the audit")
    inputs = output / "profiles.json"
    inputs.write_text(json.dumps(profiles))
    run("scorecard", *reports, "--output", output / "scorecard.json", "--format", "json")
    gate = output / "gate.json"
    run(
        "gate", "--rust-coverage", coverage, "--profile-reports", inputs,
        "--deny-unwind-in-public-api", report=gate,
    )
    result = json.loads(gate.read_text())
    print(f"Public API unwind entries across profiles {result['public_api_unwind_count']}")
    return int(failed or bool(result["blockers"]))


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (OSError, KeyError, ValueError, RuntimeError, subprocess.CalledProcessError) as error:
        print(f"Audit could not complete. {error}", file=sys.stderr)
        raise SystemExit(2) from error
