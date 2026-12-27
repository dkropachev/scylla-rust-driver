"""Check the two production scalar contracts through rustc codegen MIR."""

import argparse
import json
from pathlib import Path

from cpp_contracts.shared.schema import canonical_digest
from cpp_contracts.verification import ProofTools
from cpp_contracts.verification.preservation import verify_preservation
from scalars import ROOT, SUITES

TOOLS = ProofTools(Path("/opt/rattle/rattle"), Path("/usr/local/bin/antt"),
                   Path("/usr/local/bin/antt-core"), Path("/usr/local/bin/bazel"))
HELPERS = {area: name for area, name, _, _ in SUITES["scalars"]}
LAWS = {
    "token-bias": "(result == bits.wrapping_add(9223372036854775808u64))",
    "timeout-floor": "(result == (if (millis == 0) { 1 } else { millis }))",
}


# Production release MIR has five uses in four methods. The two
# reconnection bounds must reach different fields of the same variant.
TIMEOUT_USES = {
    ("connection_report", "ConnectReport", "ConnectReport", 0),
    ("control_plane_report", "SystemQueriesTimeoutReport", "SystemQueriesTimeoutReport", 0),
    ("query_report", "RequestDefaultsReport", "RequestDefaultsReport", 0),
    ("reconnection_policy_report", "ReconnectionPolicyReport", "Exponential", 0),
    ("reconnection_policy_report", "ReconnectionPolicyReport", "Exponential", 1),
}


def check_targets(profile, area, claim):
    trees = claim["trees"]
    paths = claim["fragments"]
    if profile == "dev":
        if not trees["units"] or paths:
            raise ValueError(f"{area} lost its standalone dev codegen instance")
        return
    if trees["units"] or not paths:
        raise ValueError(f"{area} needs its actual release inline instances")
    if area == "token-bias":
        site, = trees["sites"]
        path, = paths
        if (site["owner"] != "routing::locator::with_computed_shard" or "constant" in path
                or site["region"]["blocks"][0]["next"]["value"]["operation"] != "Shl"):
            raise ValueError("changed token bias consumer")
        return
    seen = set()
    for i, site in enumerate(trees["sites"]):
        dynamic, bypass = [p for p in paths if p["site"] == i]
        consumer = dynamic["consumer"]
        if ("constant" in dynamic or bypass["constant"] != 2**64 - 1 or bypass["consumer"] != consumer):
            raise ValueError("timeout specialization lost a join or saturated input")
        seen.add((site["owner"].removeprefix("client::driver_config::DriverConfigReporter::"),
                  consumer["type"].removeprefix("client::driver_config::"), consumer["variant"], consumer["field"]))
    if seen != TIMEOUT_USES or len(trees["sites"]) != len(seen):
        raise ValueError("changed or incomplete timeout report consumers")


def check_profile(verifier, output, profile):
    report = verify_preservation(
        ROOT / "Cargo.toml", verifier / "environment/toolchain.lock.json", output, TOOLS,
        package="scylla", roots=list(HELPERS.values()), profile=profile, codegen=True,
        target_dir=ROOT / "build" / "preservation-target" / profile,
    )
    if not report["passed"]:
        raise ValueError(f"{profile} preservation {report['status']}: {report.get('reason')}")
    spec = json.loads((output / "spec.json").read_text())
    if (set(report["kernels"]) != {"new", "proved"} or report["source_correspondence"] != "checked"
            or report["lowering"] != "checked" or report["codegen_stage"] != "instance_mir"
            or spec["profile"]["opt_level"] != ("No" if profile == "dev" else "Aggressive")
            or spec["profile"]["overflow_checks"] != (profile == "dev")
            or canonical_digest(spec) != report["binding"]["spec"]
            or spec["profile"]["profile_name"] != profile
            or set(report["claims"]) != set(HELPERS.values()) or HELPERS.keys() != LAWS.keys()):
        raise ValueError(f"{profile} incomplete production preservation proof")
    for area, name in HELPERS.items():
        claim = spec["claims"][name]
        check_targets(profile, area, claim)
        if len(report["claims"][name]["theorems"]) != 8 + 2 * len(claim["fragments"]):
            raise ValueError(f"{profile} missing lowering theorem for {name}")
        expected = {"modifies": [], "requires": [], "ensures": [LAWS[area]]}
        if (claim["contract"]["raw_clauses"] != expected or claim["trees"]["mir"]["arguments"] != 1
                or claim["trees"]["mir"]["types"][:2] != ["u64", "u64"]):
            raise ValueError(f"{profile} changed production contract or signature for {name}")
    return {name: claim["inputs"]["source_fingerprint"] for name, claim in spec["claims"].items()}


def check(verifier, output):
    output.mkdir(parents=True, exist_ok=False)
    dev = check_profile(verifier, output / "dev", "dev")
    release = check_profile(verifier, output / "release", "release")
    if dev != release:
        raise ValueError("dev and release selected different helper sources")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--verifier", type=Path, required=True)
    args = parser.parse_args()
    check(args.verifier.resolve(), args.output.resolve())
    print("Checked the production token bias and timeout floor through codegen MIR in dev and release.")
