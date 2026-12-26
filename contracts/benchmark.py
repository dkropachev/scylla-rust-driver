"""Measure Rust proof reuse and the marginal cost of stable annotations."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import time

from cpp_contracts.incremental import verify_incremental
from cpp_contracts.rust_frontend import extract_rust_shared_input
from cpp_contracts.verification import ProofTools
from scalars import ROOT, SUITES


def trial(output, verifier, phase, scope):
    source = output / "source"
    tools = ProofTools(Path("/opt/rattle/rattle"), Path("/usr/local/bin/antt"),
                       Path("/usr/local/bin/antt-core"), Path("/usr/local/bin/bazel"))
    expected = {name for suite in SUITES.values() for _, name, _, _ in suite if name.startswith("scylla::")}

    def extract():
        bundle = extract_rust_shared_input(
            source / "Cargo.toml", package="scylla", profile="dev", target_dir=output / "target",
            driver_binary=verifier / "rust/driver/target/debug/cpp-contracts-rustc-driver",
        )
        units = bundle["profiles"][0]["units"]
        if {u["qualified_name"] for u in units} != expected:
            raise RuntimeError("benchmark must include every annotated production scylla target")
        return bundle

    previous = {"cold": None, "reference": None, "warm": output / "cold/index.json", "edit": output / "warm/index.json"}
    report, _ = verify_incremental(
        extract, verifier / "environment/toolchain.lock.json", output / phase, tools,
        evidence_store=output / ("reference-store" if phase == "reference" else "store"),
        previous_index=previous[phase], max_workers=1, proof_scope=scope,
    )
    for item in report["profiles"][0]["functions"]:
        if (item["evidence_stages"]["source_contract"]["status"] != "checked"
                or (scope == "full" and item["outcome"] != "proved")):
            raise RuntimeError(f"{phase} did not check {item['qualified_name']}")


def annotation_cost(output):
    # Hold the dependency graph, proc-macro compilation and target cache
    # constant. Force scylla itself to be checked for each observation.
    source = output / "source"
    target = str(output / "stable")
    env = {**os.environ, "CARGO_INCREMENTAL": "0", "CARGO_PROFILE_DEV_DEBUG": "0"}
    args = ["cargo", "+stable", "check", "--locked", "--lib", "-p", "scylla", "--target-dir", target]
    annotations = re.compile(r"(?ms)^[ \t]*#\[cpp_contracts_macros::contract\(.*?\)\]\n")
    files = {}
    for path in (source / "scylla/src").rglob("*.rs"):
        if path.name == "contract_mutations.rs":
            continue
        text = path.read_text()
        if annotations.search(text):
            files[path] = text
    clauses = [c for text in files.values() for c in annotations.findall(text)]
    if not clauses:
        raise RuntimeError("no annotations measured")
    observations = []
    with (output / "stable.log").open("wb") as log:
        def cargo(argv):
            subprocess.run(argv, env=env, cwd=source, check=True, stdout=log, stderr=subprocess.STDOUT)
        cargo(args)
        for annotated in (True, False, False, True):
            for path, text in files.items():
                path.write_text(text if annotated else annotations.sub("", text))
            cargo(["cargo", "+stable", "clean", "-p", "scylla", "--target-dir", target])
            start = time.monotonic()
            cargo(args)
            observations.append({"annotated": annotated, "seconds": round(time.monotonic() - start, 4)})
    return {"annotations": len(clauses), "annotation_bytes": sum(len(c.encode()) for c in clauses),
            "observations": observations, "command": args}


def results(report):
    """Match exact inputs and evidence grades while allowing reuse metadata to differ."""
    return {
        (profile["id"], f["target_id"]): (
            f["binding"]["unit_fingerprint"], f["outcome"], f["binding"]["external_assumptions"],
            {name: stage["status"] for name, stage in f["evidence_stages"].items()},
        )
        for profile in report["profiles"] for f in profile["functions"]
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--verifier", type=Path, required=True)
    parser.add_argument("--scope", choices=("source-contracts", "full"), default="source-contracts")
    parser.add_argument("--phase", choices=("cold", "warm", "edit", "reference"), help=argparse.SUPPRESS)
    parser.add_argument("--skip-stable", action="store_true")
    args = parser.parse_args()
    output = args.output.resolve()
    verifier = args.verifier.resolve()
    if not output.is_relative_to(ROOT / "build"):
        parser.error("choose a new directory under build/")
    if args.phase:
        trial(output, verifier, args.phase, args.scope)
        return
    output.mkdir(parents=True, exist_ok=False)
    source = output / "source"
    subprocess.run(["git", "clone", "--quiet", "--no-hardlinks", "--single-branch", str(ROOT), source], check=True)
    shutil.copyfile(ROOT / "Cargo.lock", source / "Cargo.lock")
    summary = {
        "scope": args.scope, "package": "scylla", "profile": "dev",
        "revision": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=source, text=True).strip(),
        "cargo_lock_sha256": hashlib.sha256((source / "Cargo.lock").read_bytes()).hexdigest(),
        "peak_measure": "largest single process RSS in KiB per fresh phase process",
        "phases": {},
    }
    sharding = source / "scylla/src/routing/sharding.rs"
    original = sharding.read_text()
    for phase in ("cold", "warm", "edit", "reference"):
        if phase == "edit":
            literal = "bits.wrapping_add(0x8000_0000_0000_0000)"
            if original.count(literal) != 1:
                raise RuntimeError("expected exactly one token bias helper")
            sharding.write_text(original.replace(literal, literal[:-1] + "u64)"))
            summary["edit"] = "explicit u64 suffix on the token bias constant"
        subprocess.run([sys.executable, __file__, output, "--verifier", verifier,
                        "--scope", args.scope, "--phase", phase], check=True)
        data = json.loads((output / phase / "report.json").read_text())
        inc = data["incremental"]
        changed = [f["qualified_name"] for f in data["profiles"][0]["functions"] if not f["reused"]]
        result = {**inc["metrics"], "hits": inc["cache"]["hits"], "misses": inc["cache"]["misses"],
                  "rechecked": changed}
        print(phase, result, flush=True)
        if phase == "warm" and changed:
            raise RuntimeError("identical warm run lost evidence")
        if phase == "edit" and not {"scylla::routing::sharding::" + n for n in ("bias_token", "Sharder::shard_of")} <= set(changed):
            raise RuntimeError("edit did not invalidate both helper and caller")
        if phase == "reference":
            incremental = json.loads((output / "edit/report.json").read_text())
            agrees = (not result["hits"] and results(data) == results(incremental)
                      and data["inputs_fingerprint"] == incremental["inputs_fingerprint"])
            summary["edit_matches_fresh_verification"] = agrees
            if not agrees:
                raise RuntimeError("incremental results differ from the independent verification of the edited tree")
        summary["phases"][phase] = result
        (output / "benchmark.json").write_text(json.dumps(summary, indent=2) + "\n")
    sharding.write_text(original)
    if not args.skip_stable:
        summary["stable"] = annotation_cost(output)
    (output / "benchmark.json").write_text(json.dumps(summary, indent=2) + "\n")


if __name__ == "__main__":
    main()
