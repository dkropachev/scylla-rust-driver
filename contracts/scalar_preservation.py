"""Check the production scalar contracts through Linux x86-64 object code."""

import argparse
import json
from pathlib import Path

from cpp_contracts.shared.schema import canonical_digest
from cpp_contracts.verification import ProofTools
from cpp_contracts.verification.preservation import verify_preservation
from scalar_machine import release_sites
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

# These actual stack destinations are where the selected u64s reach
# their report fields. LLVM splits the reconnection variant into two
# scalar slots. Its second destination is selected by a parallel phi.
TIMEOUT_STORAGE = {
    ("connection_report", 0): ("%_4", "[144 x i8]", 112),
    ("control_plane_report", 0): ("%report", "[376 x i8]", 160),
    ("query_report", 0): ("%report", "[376 x i8]", 184),
    ("reconnection_policy_report", 0): ("%_20.sroa.4.i", "i64", 0),
    ("reconnection_policy_report", 1): ("%_20.sroa.8.i", "i64", 0),
}


def check_llvm_targets(profile, area, claim):
    trees = claim["trees"]
    regions = claim["llvm_regions"]
    if profile == "dev":
        if regions or not claim.get("llvm") or trees["lto"] != "off":
            raise ValueError("expected both standalone dev LLVM definitions")
        return
    if trees["lto"] != "thin-local" or "llvm" in claim:
        raise ValueError("missing production ThinLTO inline transfer")
    if area == "token-bias":
        # Each copy must use the identified source of the token bits.
        # Two generic choose instantiations and both iterators inline
        # the enclosing function a second time.
        expected = [
            ("19with_computed_shard", ["%token"]),
            ("10ReplicaSet6choose", ["%_72", "%_122", "%_171"]),
            ("10ReplicaSet6choose", ["%_72", "%_122", "%_171"]),
            ("18ReplicaSetIterator", ["%_9", "%_27", "%_42"]),
            ("26ReplicasOrderedNTSIterator", ["%_17", "%_55"]),
        ]
        seen = []
        for target in trees["llvm"]:
            key, = {key for key, _ in expected if key in target["symbol"]}
            inputs = [r["input"] for r in regions if r["symbol"] == target["symbol"]]
            seen.append((key, inputs))
        if sorted(seen) != sorted(expected) or len(regions) != 12:
            raise ValueError("missing or changed emitted token bias copy")
        return
    actual = {}
    for region in regions:
        index = region["site"]
        dynamic, _ = [p for p in claim["fragments"] if p["site"] == index]
        owner = trees["sites"][index]["owner"].split("::")[-1]
        handoff = region["handoff"]
        if not region["symbol"].endswith("20DriverConfigReporter6report"):
            raise ValueError("unexpected LLVM timeout owner")
        actual[owner, dynamic["consumer"]["field"]] = (handoff["base"], handoff["allocation"], handoff["offset"])
    if len(regions) != len(TIMEOUT_STORAGE) or actual != TIMEOUT_STORAGE:
        raise ValueError("missing or changed LLVM timeout destination")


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


def check_machine_targets(report, profile, name, claim):
    targets = claim["trees"]["llvm"]
    for target in targets:
        obj = target["object"]
        if obj["cpu"] != "x86-64" or obj["function"]["name"] != target["symbol"]:
            raise ValueError("changed CPU or machine symbol")
        for receipt in report["archives"]:
            member, = [m for m in receipt["members"].values() if m["unit"] == target["unit"]]
            if receipt["archive"] != obj["archive"] or any(obj[k] != v for k, v in member.items()):
                raise ValueError("archive receipts differ from selected object")
    if profile == "dev":
        abi = claim["machine_abi"]
        if (not claim["machine"] or abi["calls"] or abi["unresolved"]
                or abi["arguments"] != ["rdi"] or abi["result_bits"] != 64):
            raise ValueError("expected a closed System V scalar leaf")
        return
    sites = release_sites(HELPERS)[name]
    actual = [r["machine"]["site"] for r in claim["llvm_regions"]]
    if sorted(map(canonical_digest, sites)) != sorted(map(canonical_digest, actual)):
        raise ValueError("incomplete or changed native register map")


def check_profile(verifier, output, profile):
    report = verify_preservation(
        ROOT / "Cargo.toml", verifier / "environment/toolchain.lock.json", output, TOOLS,
        package="scylla", roots=list(HELPERS.values()), profile=profile, codegen=True, llvm=True, machine=True,
        inline_sites=release_sites(HELPERS) if profile == "release" else None,
        target_dir=ROOT / "build" / "preservation-target" / profile,
    )
    if not report["passed"]:
        raise ValueError(f"{profile} preservation {report['status']}: {report.get('reason')}")
    spec = json.loads((output / "spec.json").read_text())
    if (set(report["kernels"]) != {"new", "proved"} or report["source_correspondence"] != "checked"
            or report["lowering"] != "checked" or report["codegen_stage"] != "instance_mir"
            or report["llvm"] != "checked" or report["llvm_stage"] != "post-optimization LLVM IR"
            or report["machine"] != "checked" or report["machine_stage"] != "Linux x86-64 ELF64 relocatable object"
            or len(report["archives"]) != 2 or report["linkage"] != "unproved" or report["executable"] != "not-claimed"
            or spec["profile"]["opt_level"] != ("No" if profile == "dev" else "Aggressive")
            or spec["profile"]["overflow_checks"] != (profile == "dev")
            or canonical_digest(spec) != report["binding"]["spec"]
            or spec["profile"]["profile_name"] != profile
            or set(report["claims"]) != set(HELPERS.values()) or HELPERS.keys() != LAWS.keys()):
        raise ValueError(f"{profile} incomplete production preservation proof")
    for area, name in HELPERS.items():
        claim = spec["claims"][name]
        check_targets(profile, area, claim)
        check_llvm_targets(profile, area, claim)
        check_machine_targets(report, profile, name, claim)
        expected_count = 9 + 2 * len(claim["fragments"]) + (3 * len(claim["llvm_regions"]) or 4)
        if len(report["claims"][name]["theorems"]) != expected_count:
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
    print("Checked the production token bias and timeout floor through Linux x86-64 objects in dev and release.")
