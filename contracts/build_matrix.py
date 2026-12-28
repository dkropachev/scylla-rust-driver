"""Rebuild the driver feature partition and replay decoder laws and live request progress."""

from collections import Counter
import json
from pathlib import Path
import sys

import cpp_contracts
from cpp_contracts.coverage_gate import evaluate_coverage_gate
from cpp_contracts.rust_frontend.features import feature_space
from cpp_contracts.verification import ProofTools
from cpp_contracts.verification.feature_partition import (
    feature_aliases, projected_units, resolve_feature_partition, validate_feature_partition,
)
from cpp_contracts.verification.features import verify_feature_matrix, validate_feature_matrix
from cpp_contracts.verification.replay import verify_replay, workspace_coverage

from nested_request import PROGRESS, request_summary

ROOT = Path(__file__).resolve().parents[1]
MANIFEST = ROOT / "Cargo.toml"
LOCK = Path(cpp_contracts.__file__).resolve().parents[1] / "environment/toolchain.lock.json"
TOOLS = ProofTools(Path("/opt/rattle/rattle"), Path("/usr/local/bin/antt"),
                   Path("/usr/local/bin/antt-core"), Path("/usr/local/bin/bazel"))
PACKAGES = ["scylla", "scylla-cql", "scylla-cql-core", "scylla-macros"]
EXTENSIONS = ["scylla-cql/unstable-python-rs", "scylla-cql-core/unstable-python-rs"] + [
    "scylla/unstable-" + flag for flag in (
        "client-routes", "cpp-rs", "csharp-rs", "host-listener", "nodejs-rs",
        "python-rs", "reconnect-policy", "strong-consistency", "testing",
    )
]
LAWS = {
    "scylla_cql_core::frame::types::zig_zag_decode": {
        "ensures": "result == if arg1 % 2 == 0 { arg1 / 2 } else { 0 - arg1 / 2 - 1 }",
        "witness": [2**63],
    },
    "scylla_cql_core::frame::types::vint_flags": {
        "requires": "arg1 <= 8",
        "ensures": "result == if arg1 == 8 { 0 } else { "
                   "(255u64 ^ (255u64 >> arg1)) << 8u32.wrapping_mul(arg1) }",
        "witness": [8],
    },
}


def read(path):
    return json.loads(path.read_text())


def domain():
    return feature_space(MANIFEST, packages=PACKAGES, unstable=EXTENSIONS)


def selected(space):
    # Each spelling is proved separately. A matching projected dependency
    # graph alone cannot transfer a certificate across compiler invocations.
    return list(feature_aliases(space, defaults=True, features=[]))


def run(root, stage):
    if stage in ("empty", "primed"):
        result = verify_replay(
            MANIFEST, LOCK, root / stage, TOOLS, packages=PACKAGES, contracts=LAWS,
            progress=PROGRESS, retained=root / "empty" if stage == "primed" else None,
            environment=["CARGO_PROFILE_DEV_DEBUG", "CARGO_PROFILE_RELEASE_DEBUG"],
        )
        print(stage, result.get("outcomes"), result.get("reason"), result["cost"])
        if not result["passed"] or result["status"] != "conditional" or result["equivalent"] is False:
            raise ValueError("default decoder or request replay failed")
    elif stage == "partition":
        for name in ("partition", "partition-replay"):
            replay = resolve_feature_partition(MANIFEST, root / name, packages=PACKAGES, unstable=EXTENSIONS)
        validate_feature_partition(root / "partition", replay=replay)
    elif stage == "features":
        requests = selected(domain())
        for name in ("features", "features-replay"):
            replay = verify_feature_matrix(MANIFEST, LOCK, root / name, TOOLS, packages=PACKAGES,
                                           unstable=EXTENSIONS, contracts=LAWS, requests=requests)
            if not replay["selection_passed"]:
                raise ValueError("incomplete feature proofs")
        validate_feature_matrix(root / "features", replay=replay)
    else:
        raise ValueError(stage)


def summarize(root, revision):
    space = domain()
    partition = read(root / "partition/partition.json")
    matrix = read(root / "features/matrix.json")
    validate_feature_partition(root / "partition", replay=read(root / "partition-replay/partition.json"))
    validate_feature_matrix(root / "features", replay=read(root / "features-replay/matrix.json"))
    members = matrix["members"]
    actual = [(r["request"]["defaults"], tuple(r["request"]["features"])) for r in members.values()]
    if partition["space"] != space or matrix["space"] != space or sorted(actual) != sorted(selected(space)):
        raise ValueError("different feature selections")
    comparisons = {}
    for stage in ("empty", "primed"):
        inventory = workspace_coverage(root / stage, progress=PROGRESS)
        result = read(root / stage / "replay.json")
        expected = dict(contracts=LAWS, packages=PACKAGES, features=[], no_default_features=False, refute=False)
        if (read(root / stage / "inputs.json")["selection"] != expected
                or result["cache"] != stage or not result["passed"] or inventory["source_revision"] != revision
                or inventory["source_dirty"] is not False or inventory["cargo_inputs"] != space["inputs"]
                or inventory["unexamined"]["features"]["except"] != {"default_switch": True, "requested": []}):
            raise ValueError(f"stale {stage} build or different selection")
        comparisons[stage] = result["evidence"]
    if comparisons["empty"] != comparisons["primed"] or result["equivalent"] is not True:
        raise ValueError("cold and primed default inventories, claims or premises differ")

    # No workspace-wide replay bundle exists. Missing helper proofs remain
    # blockers even after both kernels recheck the two selected operations.
    gate = evaluate_coverage_gate(coverage_manifest=inventory, require_clean_equivalence=True)
    (root / "coverage-gate.json").write_text(json.dumps(gate) + "\n")
    if gate["scope"]["whole_project_complete"] or not gate["blockers"]:
        raise ValueError("selected decoder evidence cannot establish complete workspace replay")
    remaining = Counter(row["code"] for row in gate["blockers"])
    del gate, inventory
    builds = []
    for key, member in members.items():
        for profile in ("dev", "release"):
            folder = root / "features" / key / profile
            manifest = read(folder / "manifest.json")
            requested = member["request"]
            projected = projected_units(root / "partition", partition, profile=profile, **requested)
            if (manifest["source_revision"] != revision or manifest["source_dirty"] is not False
                    or read(folder / "spec.json")["requested"] != LAWS
                    or manifest["profile"]["unit_graph"] != projected):
                raise ValueError("stale feature proof or changed dependency graph")
            proof = read(folder / "report.json")
            builds.append(dict(profile=profile, request=requested, receipt=f"features/{key}/{profile}/report.json",
                               manifest=member["pair"]["profiles"][profile]["manifest"],
                               inventory=manifest["profile"]["counts"], claims=proof["claims"],
                               premises=proof["premises"], outcome="conditional", class_id=member["classes"][profile]))
    return dict(space=space, checked_classes=matrix["checked_classes"], builds=builds,
                unexamined_requests=matrix["unexamined_requests"],
                probes={p: len(row["probes"]) for p, row in partition["profiles"].items()},
                equivalent_default_decoders=True, default=comparisons["primed"]["claims"],
                request_replay=request_summary(root, comparisons),
                remaining=remaining, whole_driver="unproved")


if __name__ == "__main__":
    run(Path(sys.argv[1]), sys.argv[2])
