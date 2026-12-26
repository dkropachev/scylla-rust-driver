"""Produce the verification backlog from three cargo-contracts inventory runs."""

import argparse
import json
from pathlib import Path
import subprocess

ROOT = Path(__file__).resolve().parents[1]
PACKAGES = ("scylla-cql-core", "scylla-cql", "scylla")
# Match by owning type, method and file so that trait impls and same-named
# helpers in other packages cannot supply coverage for a missing target.
TARGETS = {
    ("scylla-cql-core/src/frame/types.rs", ""): (
        "zig_zag_encode zig_zag_decode unsigned_vint_encode unsigned_vint_decode "
        "vint_encode vint_decode read_raw_bytes read_value"
    ),
    ("scylla/src/client/driver_config.rs", ""): "positive_millis",
    ("scylla/src/routing/sharding.rs", "Sharder"): (
        "shard_of shard_of_source_port calculate_lowest_port_for_shard_in_range "
        "draw_source_port_for_shard draw_source_port_for_shard_from_range "
        "iter_source_ports_for_shard iter_source_ports_for_shard_from_range"
    ),
    ("scylla/src/policies/retry/default.rs", "DefaultRetrySession"): "decide_should_retry reset",
    ("scylla/src/network/connection/stream_slots.rs", "StreamSlots"): "allocate release complete fail_all submit",
    ("scylla/src/network/connection/stream_slots.rs", "ResponseFuture"): "poll",
    ("scylla/src/network/connection/stream_slots.rs", "AllocatedStream"): "drop release poll_response",
    ("scylla/src/network/connection.rs", "RouterHandle"): "send_request submit",
    ("scylla/src/network/connection.rs", "Connection"): "send_request",
    ("scylla/src/policies/speculative_execution.rs", ""): "execute",
}


def backlog(directory):
    summary = {"packages": {}, "targets": [], "gaps": []}
    definitions = []
    versions = set()
    for package in PACKAGES:
        report = json.loads((directory / package / "inventory.json").read_text())
        selected, other = report["profiles"]
        if (report["kind"] != "rust-function-inventory" or selected["status"] != "extracted"
                or selected["configuration"]["package"] != package or selected["id"] != "rust-dev"
                or other["status"] != "unexamined" or other["id"] != "rust-release"):
            raise ValueError(f"unexpected inventory selection for {package}")
        # Macro versions are observations of annotated functions. A crate
        # without contracts has none even with the same compiler and driver.
        observed = report["frontend"]["compiler_identity"].pop("macro_versions")
        versions.update(observed)
        if len(versions) > 1:
            raise ValueError("inconsistent annotation macro versions")
        for field in ("source_revision", "source_dirty", "frontend"):
            if summary.setdefault(field, report[field]) != report[field]:
                raise ValueError(f"inconsistent {field} across Cargo runs")
        summary["packages"][package] = {
            "macro_versions": observed,
            "configuration": selected["configuration"],
            "counts": selected["counts"],
            "unexamined": [other["id"]],
            "input_fingerprint": selected["input_fingerprint"],
        }
        definitions.extend(selected["definitions"])
    for (source, owner), functions in TARGETS.items():
        for name in functions.split():
            matches = [
                row for row in definitions
                if row["source"]["begin"]["file"] == source
                and row["qualified_name"].endswith("::" + name)
                and (not owner or "::" + owner + "::" in row["qualified_name"]
                     or "::" + owner + " as " in row["qualified_name"]
                     or "::" + owner + "<" in row["qualified_name"])
            ]
            if len(matches) != 1:
                summary["gaps"].append(dict(source=source, owner=owner, name=name, matches=len(matches)))
                continue
            row = matches[0]
            summary["targets"].append({
                key: row[key] for key in
                ("qualified_name", "target_id", "source", "body_support", "reason", "annotation")
            })
    return summary


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path, help="fresh directory under build/")
    parser.add_argument("--cargo-contracts", default="cargo-contracts")
    args = parser.parse_args()
    out = args.output.resolve()
    for package in PACKAGES:
        subprocess.run([
            args.cargo_contracts, "inventory", "--manifest-path", str(ROOT / "Cargo.toml"),
            "--package", package, "--profile", "dev", "--declared-profile", "rust-release",
            "--target-dir", str(ROOT / "target/contracts"), "--output-directory", str(out / package),
        ], cwd=ROOT, check=True)
    result = backlog(out)
    (out / "backlog.json").write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
    for package, data in result["packages"].items():
        print(package, data["counts"])
    print(len(result["targets"]), "targets,", len(result["gaps"]), "gaps")
    if result["gaps"]:
        raise SystemExit(1)
