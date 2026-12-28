"""Compile the external consumer and replay dispatch and field contracts."""

import argparse
import copy
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import tomllib

import cpp_contracts
from cpp_contracts.rust_frontend.coverage import validate_coverage
from cpp_contracts.rust_frontend.extract import PINNED_NIGHTLY
from cpp_contracts.verification import ProofTools
from cpp_contracts.verification.check import invoke
from cpp_contracts.verification.dispatch import verify_dispatch
from cpp_contracts.verification.temporal import ModelClaim, verify_safety_model

from extension_sources import (
    HERE, OPEN, ROOT, digest, external_sites, helpers, instances, inventory, projections, render, require,
)

LOCK = Path(cpp_contracts.__file__).resolve().parents[1] / "environment/toolchain.lock.json"
TOOLS = ProofTools(Path("/opt/rattle/rattle"), Path("/usr/local/bin/antt"), Path("/usr/local/bin/antt-core"),
                   Path("/usr/local/bin/bazel"), timeout=120)
# Every reachable call to each item in this consumer, both profiles.
SCALAR = {
    "extension_consumer::permits_retry": {"ensures": ["result == (arg1 && !arg2)"]},
    "scylla::serialize::row::SerializeRow::is_empty": {"ensures": ["!result"]},
}
PREMISES = {
    "source": "Pinned rustc expansions, projections, substitutions and normal, terminating library operations.",
    "values": "Admissible CQL child codecs preserve normalized cells. Matching metadata passed type_check before reading.",
    "state": "Fresh sessions, truthful idempotence and no reset between calls in a credit sequence.",
}
# Alter one semantic choice at a time. Require a diagnostic at the named
# theorem, not a parse error, timeout or rejection of an unrelated goal.
CLAIMS = {
    "correspondence": ("All expanded arms implement the declared name-to-position maps.",
                       "selected write row k = 1", "selected write row k = 2"),
    "named": ("Processing any metadata sequence agrees with the declared mapping.",
              "shape unique s m ≡ plan (contract", "shape unique none m ≡ plan (contract"),
    "repeated": ("Reject a duplicate result column before its type check.",
                 "unique && s i", "unique && false"),
    "markers": ("Repeated markers write multiple cells.", "write shape) shape false none", "write shape) shape true none"),
    "incompatible": ("Retain the first incompatible field after its accepted prefix.",
                     "rest)) (reject wrong)))", "rest)) (reject absent)))"),
    "missing": ("An optional value still needs a column.", "row s = s 1 && s 2 && s 3", "row s = s 1 && s 2"),
    "excess_field": ("Strict UDT serialization rejects extra fields.",
                     "eqb i 0) (reject excess)", "eqb i 0) finish"),
    "empty": ("The empty row accepts no columns.", "complete blank s = true", "complete blank s = false"),
    "flattened": ("The flattened view includes both derived groups in schema order.",
                  "complete flat s = s 4", "complete flat s = s 5"),
    "suffix": ("The encoded prefix leaves the original suffix.", "consume _ xs = xs", "consume _ xs = end"),
    "recover": ("Every selected position recovers its own payload.",
                "cond (eqb i j) x (lookup", "cond (eqb i j) null (lookup"),
    "record_round": ("Every row permutation restores its values and defaults the skipped field.",
                     "lookup p xs 3, false", "lookup p xs 3, true"),
    "failed_child": ("Do not commit a failed child to the completed prefix.",
                     "emit _ env xs = xs", "emit (reject wrong) env xs = push null xs\nemit _ env xs = xs"),
    "nested_fields": ("Reordered UDT fields preserve their positions.",
                      "inner x y i = cond (eqb i 1)", "inner x y i = cond (eqb i 2)"),
    "defaults": ("An allowed missing UDT field defaults.", "defaulted null = scalar 0", "defaulted null = scalar 1"),
    "nested_record": ("A nested observation survives any accepted row order.",
                      "let cell = nested x y", "let cell = nested y x"),
    "nullable": ("Optional, required and defaulted nulls are distinct.",
                 "true false ok null = wrongNull", "true false ok null = decoded null"),
    "damaged": ("Raw and typed failures are distinct.", "false optional ok x = rawError", "false optional ok x = childError"),
    "ordering": ("Ordered rows check arity and field names.", "cond arity (cond a", "cond arity (cond true"),
    "positions": ("Name skipping preserves order and type checks.", "posFirst = 1", "posFirst = 2"),
    "once": ("Retry the same target at current consistency then preserve the error.",
             "retry target consistency\n", "retry target error\n"),
    "unsafe_write": ("No retry for an unconfirmed idempotence bit.", "idem && not used", "true && not used"),
    "fresh_session": ("Explicit reset restores independent credit.", "reset old = false", "reset old = old"),
    "credit": ("At most one retry per finite session prefix.", "spent rest d.1", "spent rest false"),
    "delegated": ("An external provider with the same law composes with the caller.",
                  "external idem used ≡ policy idem used", "external true used ≡ policy true used"),
}


def prove(mapping, output, context):
    code = render(mapping)
    source = output / "Expanded.antt"
    source.write_text(code)
    require(set(re.findall(r"^pub (\w+) :", code, re.M)) == CLAIMS.keys(), "untracked theorem")
    claims = [ModelClaim(name, law, {**PREMISES, **({"provider": json.dumps(OPEN)} if name == "delegated" else {})}, {})
              for name, (law, _, _) in CLAIMS.items()]
    positive = output / "positive"
    report = verify_safety_model(source, claims, LOCK, positive, TOOLS, context=context)
    require(report["passed"], "model replay, see " + str(positive))
    negative = output / "negative"
    cache = negative / "cache"
    cache.mkdir(parents=True)
    controls = {}
    for name, (_, before, after) in CLAIMS.items():
        require(code.count(before) == 1, f"ambiguous mutation {name}")
        root = negative / name
        (root / "src").mkdir(parents=True)
        (root / "src/Lib.antt").write_text(code.replace(before, after))
        shutil.copy(positive / "antt-project.json", root)
        log = root / "antt.log"
        failed = invoke([TOOLS.antt, "check", "src"], root, log, timeout=TOOLS.timeout,
                        environment={"ANTT_CACHE_DIR": str(cache)})
        error = rf"(TypeMismatch|BoundaryMismatch|NoProofFound|TacticRefused): in `{name}`:"
        require(failed["status"] == "unproved" and failed["exit_code"] and re.search(error, log.read_text()),
                f"expected semantic rejection at {name}, see {log}")
        controls[name] = failed
    return {"fingerprint": report["fingerprint"], "negative": controls}


def reject(test):
    try:
        test()
    except ValueError as err:
        require(str(err).startswith("extension correspondence: "), str(err))
        return str(err)
    raise RuntimeError("accepted mutated source or missing evidence")


def controls(expanded, profile, source, execution, internal):
    failures = {}
    for name, old, new in (
            ("writer", "self.key, spec, writer", "self.other, spec, writer"),
            ("destination", "key: f_key.unwrap_or_else", "key: f_other.unwrap_or_else"),
            ("visited", "if !visited_key", "if !visited_other"),
            ("default", "if value.is_some()", "if value.is_none()"),
            ("order", "columns, \"first\", &self.first", "columns, \"first\", &self.second"),
            ("duplicate", "DuplicatedColumn", "ColumnWithUnknownName"),
            ("nested", "value.flatten()", "value.unwrap()"),
            ("partial", "self.__scylla_remaining_count -= 1", "self.__scylla_remaining_count -= 0"),
            ("is_empty", "fn is_empty(&self) -> bool { false }", "fn is_empty(&self) -> bool { true }")):
        altered = expanded.replace(old, new, 1)
        require(altered != expanded, name)
        failures[name] = reject(lambda: projections(altered))
    failures["unchecked"] = reject(lambda: instances(profile, source, None))
    failures["weaker"] = reject(lambda: instances(profile, source, {**OPEN, "ensures": "any decision"}))
    for name in ("missing_instance", "substitution", "origin", "callee"):
        mutant = copy.deepcopy(profile)
        dispatch, = mutant["dispatch"].values()
        symbol, = [k for k, r in dispatch.items() if "<Details<T>" in r["name"]
                   and r["name"].endswith("::type_check") and "String" in r["args"]]
        row = dispatch[symbol]
        if name == "missing_instance":
            del dispatch[symbol]
        elif name == "origin":
            mutant["definitions"][row["definition"]]["expansion"][0]["kind"] = "other"
        else:
            call = next(c for c in row["calls"] if "::DeserializeValue::" in c["name"])
            if name == "callee":
                call["targets"][0]["name"] = call["targets"][0]["name"].replace("scylla::", "other::")
            else:
                call["substitution"] = call["substitution"].replace("std::string::String", "i32")
        failures[name] = reject(lambda: instances(mutant, source, OPEN))
    failures["same_target"] = reject(lambda: helpers(source, execution.replace(
        "new_cl.unwrap_or(current_consistency)", "new_cl.unwrap_or(initial_consistency)"), internal))
    failures["column"] = reject(lambda: helpers(source, execution, internal.replace(
        "value.serialize(spec.typ(), sub_writer)", "value.serialize(other.typ(), sub_writer)")))
    failures["budget"] = reject(lambda: helpers(source.replace("self.used = true", "self.used = false"),
                                               execution, internal))
    return failures


def git(*args):
    return subprocess.check_output(["git", *args], cwd=ROOT, text=True).strip()


def cargo(directory, toolchain, args, log, *, expected=0):
    cmd = ["cargo", "+" + toolchain, *args]
    run = subprocess.run(cmd, cwd=directory, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    log.write_text(run.stdout)
    require(run.returncode == expected, f"unexpected Cargo status {run.returncode}, see {log}")
    return run.stdout


def packages(path):
    return {(p["name"], p["version"], p.get("source"), p.get("checksum"))
            for p in tomllib.loads(path.read_text())["package"]}


def stage(consumer, output):
    # Stage only the tracked fixture. The temporary manifest deliberately
    # has the same directory depth as contracts/consumer.
    for rel in ("Cargo.toml", "src/lib.rs", "tests/mappings.rs"):
        (consumer / rel).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(HERE / "consumer" / rel, consumer / rel)
    shutil.copy(ROOT / "Cargo.lock", consumer)
    cargo(consumer, "stable", ["metadata", "--offline", "--format-version=1", "--filter-platform",
                               "x86_64-unknown-linux-gnu"], output / "metadata.log")
    require(packages(consumer / "Cargo.lock") - packages(ROOT / "Cargo.lock")
            == {("extension-consumer", "0.0.0", None, None)}, "unexpected consumer dependency")
    shutil.copy(consumer / "Cargo.lock", output / "consumer.lock")
    stable = cargo(consumer, "stable", ["test", "--locked"], output / "stable.log")
    require("5 passed; 0 failed" in stable and "compile fail ... ok" in stable, "missing integration tests")


def compiled_controls(consumer, output):
    # The same-type swap must still compile. The two selected tests must
    # fail at runtime for the intended assertions in this private copy.
    with tempfile.TemporaryDirectory(dir=ROOT / "build") as temp:
        tree = Path(temp)
        paths = git("ls-files", "Cargo.toml", "README.md", "scylla", "scylla-macros", "scylla-cql",
                    "scylla-cql-core", "contracts/vendor", "contracts/consumer")
        for rel in paths.splitlines():
            (tree / rel).parent.mkdir(parents=True, exist_ok=True)
            shutil.copy(ROOT / rel, tree / rel)
        changed = tree / "contracts/consumer"
        shutil.copy(consumer / "Cargo.lock", changed)
        source = changed / "src/lib.rs"
        source.write_text(source.read_text().replace("idempotent && !used", "idempotent || !used"))
        macro = tree / "scylla-macros/src/serialize/row.rs"
        before = "let serialize_field_block: syn::Block ="
        macro.write_text(macro.read_text().replace(before, """
        let mut nonflattened_columns = nonflattened_columns;
        if struct_name == "Record" { nonflattened_columns.swap(0, 1); }
        """ + before))
        tests = ["same_type_names_and_nested_positions_are_observable_on_the_wire",
                 "retry_credit_is_local_and_only_an_explicit_reset_restores_it"]
        log = cargo(changed, "stable", ["test", "--locked", "--test", "mappings", "--target-dir",
                    str(consumer / "target"), "--", "--test-threads=1", *tests],
                    output / "compiled-negative.log", expected=101)
        require(all("test " + name + " ... FAILED" in log for name in tests)
                and "0 passed; 2 failed" in log and log.count("assertion `left == right` failed") == 2
                and "RetrySameTarget(None)" in log and "DontRetry" in log, "missing concrete mutation failures")


def run(consumer, output):
    revision = git("rev-parse", "HEAD")
    require(not git("status", "--porcelain"), "dirty driver")
    source = (HERE / "consumer/src/lib.rs").read_text()
    execution = (ROOT / "scylla/src/client/execution.rs").read_text()
    internal = (ROOT / "scylla-cql-core/src/_macro_internal.rs").read_text()
    report = {"revision": revision, "inventory": inventory(), "profiles": [],
              "whole_driver": "unproved", "temporal_validity": "not-claimed",
              "source_correspondence": "structural checks plus replayed scalar dispatch"}
    helpers(source, execution, internal)
    stage(consumer, output)
    print("Stable consumer tests passed. Checking expanded implementations.", flush=True)
    expanded = []
    for profile in ("dev", "release"):
        log = output / f"{profile}.log"
        text = cargo(consumer, PINNED_NIGHTLY, ["rustc", "--locked", "--lib", "--profile", profile,
                                             "--", "-Zunpretty=expanded"], log)
        expanded.append(text)
    mapping = projections(expanded[0])
    require(projections(expanded[1]) == mapping, "profile-dependent expansion")
    report["mapping"] = mapping
    compiled_controls(consumer, output)
    print("Compiled mutations failed as expected. Replaying dispatch with both kernels.", flush=True)
    dispatch = verify_dispatch(consumer / "Cargo.toml", LOCK, output / "dispatch", TOOLS,
                               packages=["extension-consumer"], contracts=SCALAR)
    require(dispatch["passed"] and dispatch["source_correspondence"] == "replayed"
            and len(dispatch["concrete_claims"]) == 6, f"dispatch replay failed, see {output}/dispatch/report.json")
    spec = json.loads((output / "dispatch/spec.json").read_text())
    coverage = spec["coverage"]
    validate_coverage(coverage)
    require(coverage["source_revision"] == revision and coverage["source_dirty"] is False, "stale coverage")
    report["dispatch"] = dispatch["fingerprint"]
    for profile in coverage["profiles"]:
        report["profiles"].append(instances(profile, source, OPEN))
    external_sites(report["profiles"], spec["unexamined"])
    report["controls"] = controls(expanded[0], coverage["profiles"][0], source, execution, internal)
    report["controls"]["dropped_callback"] = reject(
        lambda: external_sites(report["profiles"], spec["unexamined"][:-1]))
    receipt = output / "source.json"
    receipt.write_text(json.dumps(report, indent=2) + "\n")
    context = [receipt, HERE / "Extensions.antt", HERE / "extension_sources.py", Path(__file__),
               HERE / "consumer/src/lib.rs", HERE / "consumer/tests/mappings.rs",
               ROOT / "scylla/src/client/execution.rs", ROOT / "scylla-cql-core/src/_macro_internal.rs",
               output / "dispatch/report.json", output / "dispatch/spec.json",
               output / "dev.log", output / "release.log", output / "compiled-negative.log"]
    result = prove(mapping, output, context)
    require(not git("status", "--porcelain") and git("rev-parse", "HEAD") == revision, "driver changed during replay")
    result.update(source=digest(receipt.read_text()), status="conditional", temporal_validity="not-claimed",
                  unchecked=OPEN)
    (output / "summary.json").write_text(json.dumps(result, indent=2) + "\n")
    print(f"Both kernels accepted {len(CLAIMS)} extension claims. All named mutations rejected.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    output = args.output.resolve()
    output.mkdir(parents=True)
    os.environ["CARGO_PROFILE_DEV_DEBUG"] = "0"
    os.environ["CARGO_NET_OFFLINE"] = "true"
    with tempfile.TemporaryDirectory(dir=ROOT / "build") as temp:
        run(Path(temp), output)


if __name__ == "__main__":
    main()
