"""Run the stricter contracts audit from the pinned offline proof container."""

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import tomllib


ROOT = Path(__file__).resolve().parents[1]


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
            ["jq", "-L", ROOT / "contracts", flags, "-f", ROOT / "contracts" / rules, path],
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
    reports = []

    def validate(name, path):
        check_report(path, "check-report.jq")
        report = json.loads(path.read_text())
        rows = report["verdicts"]
        if not rows or len(rows) != report["target_count"] or report["profile"].split(":")[0] != name:
            raise ValueError(f"Incomplete or mismatched verification report for {path.name}")
        print(f"{path.relative_to(output)} violations {report['violated_count']} of {len(rows)}", flush=True)

    for name in config["profiles"]:
        path = output / f"{name}.json"
        run(
            "--output", path, "verify", "--manifest-path", ROOT / "Cargo.toml",
            "--all-targets", "--cargo-check", "--target-dir", build / "cargo-target",
            "--profile", name, "--driver-bin", driver,
            "--check-error-sources", "--no-cache", "--json",
        )
        validate(name, path)
        reports.extend(["--verify", path])

    run("scorecard", *reports, "--output", output / "scorecard.json", "--format", "json")
    proofs = output / "proofs"
    gate = output / "gate.json"
    run(
        "gate", "--rust-coverage", coverage, "--rust-library-proofs", proofs,
        "--deny-unwind-in-public-api", "--max-unwind", "0", "--deny-anti-masking",
        report=gate,
    )
    for name in config["profiles"]:
        validate(name, proofs / f"{name}.json")
    if git("rev-parse", "HEAD") != revision or bool(git("status", "--porcelain")) != dirty:
        raise RuntimeError("Source revision or working tree status changed during the audit")
    result = json.loads(gate.read_text())
    print(f"Public API unwind entries across profiles {result['public_api_unwind_count']}")
    return int(failed or bool(result["blockers"]))


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (OSError, KeyError, ValueError, RuntimeError, subprocess.CalledProcessError) as error:
        print(f"Audit could not complete. {error}", file=sys.stderr)
        raise SystemExit(2) from error
