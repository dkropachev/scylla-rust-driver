"""Retain both checked event certificates and the conditions on the selected paths."""

from cpp_contracts.shared.schema import canonical_digest
from cpp_contracts.verification.transfer import certificate_digest

from async_evidence import read, require
from stream_machine import NAMES


def stream_report(root, revision):
    spec = read(root / "spec.json")
    safety = read(root / "report.json")
    progress = read(root / "progress/report.json")
    require(spec["sources"] and set(spec["records"]) == set(NAMES)
            and all(s["source_revision"] == revision and s["source_dirty"] is False
                    for s in spec["sources"].values()), "missing or stale stream inputs")
    require(safety["kind"] == "rust-object-events" and safety["status"] == "conditional" and safety["passed"]
            and safety["theorem"] == "events.checked_" + canonical_digest(safety["binding"])
            and safety["binding"]["spec"] == canonical_digest(spec)
            and safety["premises"] == spec["premises"] and progress["passed"]
            and progress["kind"] == "rust-async-transfer"
            and safety["progress"] == progress["fingerprint"] == canonical_digest(progress["binding"]),
            "missing stream safety or progress proof")
    certificates = dict(events=certificate_digest(root, safety, "events"),
                        progress=certificate_digest(root / "progress", progress, "transfer"))
    return dict(profile="dev", outcome="conditional", symbols=len(spec["records"]), paths=len(spec["runs"]),
                certificates=certificates, premises=safety["premises"], handoff=safety["handoff_premises"],
                fairness=safety["fairness"])


def linkage_report(root, stream):
    static = root / "static"
    proof = read(static / "report.json")
    token = "scylla::routing::sharding::bias_token"
    require(proof["kind"] == "rust-static-exchange" and proof["passed"] and proof["entry"] == "_start"
            and proof["binding"]["spec"] == canonical_digest(read(static / "spec.json"))
            and proof["linkage"] == "checked" and proof["executable"] == "conditional"
            and "preservation.sourceToLoaded" in proof["claims"][token]["theorems"],
            "missing static exchange transfer")
    dynamic = read(root / "session.json")
    require(dynamic["kind"] == "rust-dynamic-inventory" and dynamic["upstream"] == stream["certificates"]
            and set(dynamic["placements"]) == set(NAMES) and dynamic["executable"] == "unproved",
            "stale Session linkage inventory")
    return dict(exchange=certificate_digest(static, proof, "preservation"), entry=proof["entry"],
                premises=proof["runtime"], outcome=proof["executable"], session=dynamic["executable"],
                upstream=dynamic["upstream"], obligations=dynamic["open_obligations"])
