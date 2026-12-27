"""Check the two production scalar contracts against source and rustc MIR."""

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


def check_profile(verifier, output, profile):
    report = verify_preservation(
        ROOT / "Cargo.toml", verifier / "environment/toolchain.lock.json", output, TOOLS,
        package="scylla", roots=list(HELPERS.values()), profile=profile,
        target_dir=ROOT / "build" / "preservation-target" / profile,
    )
    if not report["passed"]:
        raise ValueError(f"{profile} preservation {report['status']}: {report.get('reason')}")
    spec = json.loads((output / "spec.json").read_text())
    if (set(report["kernels"]) != {"new", "proved"} or report["source_correspondence"] != "checked"
            or canonical_digest(spec) != report["binding"]["spec"]
            or spec["profile"]["profile_name"] != profile
            or set(report["claims"]) != set(HELPERS.values()) or HELPERS.keys() != LAWS.keys()):
        raise ValueError(f"{profile} incomplete production preservation proof")
    for area, name in HELPERS.items():
        claim = spec["claims"][name]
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
    print("Checked the production token bias and timeout floor through rustc MIR in dev and release.")
