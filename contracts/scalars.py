"""Bind the two production scalar obligations and mutations to compiled definitions."""

import argparse
import os
from pathlib import Path

from cpp_contracts.rust_frontend import extract_rust_shared_input
from cpp_contracts.suites import Case, Suite
from cpp_contracts.suites.rust import run_rust_suite
from cpp_contracts.verification import ProofTools

ROOT = Path(__file__).resolve().parents[1]
CASES = (
    ("token-bias", "scylla::routing::sharding::bias_token", "wrong_bias"),
    ("timeout-floor", "scylla::client::driver_config::positive_timeout", "missing_floor"),
)


def plan(bundle):
    profile = bundle["profiles"][0]
    cases = []
    witnesses = {}
    for area, production, mutation in CASES:
        positive, negative = [
            next(u for u in profile["units"] if u["qualified_name"] == name)
            for name in (production, "scylla::contract_mutations::" + mutation)
        ]
        if positive["contract"]["contract_fingerprint"] != negative["contract"]["contract_fingerprint"]:
            raise ValueError(f"{mutation} must exercise the production contract")
        for unit, name, expected in ((positive, area, "proved"), (negative, mutation, "violated")):
            cases.append(Case(name, unit["target_id"], profile["id"], (area,), expected))
        witnesses[negative["target_id"]] = [0]
    return Suite("driver-scalars", tuple(c[0] for c in CASES), tuple(cases),
                 require_negative_per_area=True), witnesses


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path, help="fresh directory under the driver build/ directory")
    parser.add_argument("--verifier", type=Path, required=True)
    args = parser.parse_args()
    verifier = args.verifier.resolve()
    os.environ["RUSTFLAGS"] = "--cfg scylla_contract_mutations"
    selection = dict(package="scylla", profile="dev", declared_profiles=("rust-release",),
                     target_dir=ROOT / "build/proof-target",
                     driver_binary=verifier / "rust/driver/target/debug/cpp-contracts-rustc-driver")
    manifest = ROOT / "Cargo.toml"
    suite, witnesses = plan(extract_rust_shared_input(manifest, **selection))
    tools = ProofTools(Path("/opt/rattle/rattle"), Path("/usr/local/bin/antt"),
                       Path("/usr/local/bin/antt-core"), Path("/usr/local/bin/bazel"))
    report = run_rust_suite(suite, manifest, verifier / "environment/toolchain.lock.json",
                            args.output, tools, counterexamples=witnesses, **selection)
    for case in report["cases"]:
        print(case["name"], case["outcome"], case["reason"] or "")
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
