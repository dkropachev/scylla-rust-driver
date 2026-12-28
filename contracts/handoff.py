"""Join the driver-wide compiler ledger and the selected prepared page proof."""

import argparse
import json
from pathlib import Path
import subprocess

from cpp_contracts.shared.schema import canonical_digest
from cpp_contracts.verification.check import file_hash

from async_paths import require
from handoff_proof import SAFETY, TEMPORAL, imported, projects, verify
from handoff_sources import SELECTED, SERIAL, serial_law, sources
from operation_ledger import CAUSES, obstacle, reconcile
from loan_evidence import prove as prove_loans
from test_loan_evidence import controls as loan_controls
from public_api import ROOT, check_bindings
from scalar_handoff import complete
from structured_values import prove as prove_structured
from test_handoff import controls, scalar_controls, serial_control
from test_structured_values import controls as structured_controls


def read(path):
    return json.loads(path.read_text())


def retain(path, value, validate):
    if not validate:
        path.write_text(json.dumps(value, sort_keys=True, indent=2) + "\n")
    require(canonical_digest(read(path)) == canonical_digest(value), "different retained " + path.name)


def head():
    require(not subprocess.check_output(["git", "status", "--porcelain"], cwd=ROOT), "dirty handoff checkout")
    return subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()


def annotated(base, summary, profile, specs, driver):
    """Only bind ordinary production annotations. A source-stage pass can still have unproved MIR."""
    rows = {key: r for key, r in profile["definitions"].items() if r["annotation"]}
    evidence, results = {}, {}
    for cases in summary["suites"].values():
        for case in cases:
            if case["role"] != "production":
                continue
            result = read(base / case["receipt"])
            binding = result["binding"]
            key, = [k for k, r in rows.items() if r["name"] == case["function"]
                    and r["source"]["begin"] == case["source"]]
            require(key not in evidence and case["passed"] and case["ordinary_build_match"]
                    and case["source_contract"] == result["evidence_stages"]["source_contract"]["status"] == "checked"
                    and result["outcome"] == case["outcome"] and result["target_id"] == case["target_id"]
                    and result["qualified_name"] == case["function"] and binding["fingerprint"] == case["binding"]
                    and binding["source_revision"] == summary["source_revision"] and binding["source_dirty"] is False
                    and binding["freshness"]["contract_fingerprint"] == rows[key]["annotation"],
                    "incompatible scalar binding " + key)
            results[key] = result
            model = result["evidence_stages"]["source_to_model"]
            require(binding["fingerprint"] == canonical_digest({k: v for k, v in binding.items() if k != "fingerprint"})
                    and binding["target_id"] == result["target_id"]
                    and binding["contract"]["contract_fingerprint"] == rows[key]["annotation"]
                    and model["receipt"] == binding["source_receipt"] and model["closure_status"] == "extracted",
                    "different scalar proof input " + key)
            stage = result["evidence_stages"]["source_contract"]
            kernel = result["checks"]["source_contract_kernel"]
            log = Path(kernel["log"])
            require(kernel["status"] == "checked" and kernel["exit_code"] == 0
                    and kernel["command"][1:3] == ["--kernel", "both"]
                    and kernel["command"][-3:-1] == ["--show", "obligations.source_contract"]
                    and '"obligations.source_contract" :' in log.read_text() and "axioms: none" in log.read_text()
                    and log.parent == (base / case["receipt"]).parent
                    and file_hash(log) == stage["kernel_log_sha256"] == kernel["log_sha256"]
                    and stage["kernels"] == "checked" and stage["contract_fingerprint"] == rows[key]["annotation"]
                    and result["evidence_stages"]["source_to_model"]["status"] == "checked"
                    and result["evidence_stages"]["ir_to_rattle_mir"]["status"] == case["mir"]
                    and not binding["external_assumptions"], "missing scalar replay " + key)
            evidence[key] = [dict(property="scalar annotation", receipt=case["receipt"],
                                  digest=canonical_digest(result), outcome=case["outcome"],
                                  source_contract=case["source_contract"], mir=case["mir"],
                                  assumptions=case["assumptions"])]
            if case["function"] == SERIAL:
                evidence[key][0]["negative"] = serial_control(specs["roots"][key], binding)
                evidence[key][0].update(serial_law(specs["roots"][key], binding["source_receipt"], binding["contract"]))
    require(rows.keys() == evidence.keys() and any("covers" in c[0] for c in evidence.values()),
            "missing ordinary scalar proof")
    units = complete(base, driver, profile, specs, results, evidence, summary["scope"])
    return evidence, scalar_controls(profile, specs, results, evidence, units, summary["scope"])


def dependencies(base, revision):
    summary = read(base / "summary.json")
    require(summary["passed"] and summary["source_revision"] == revision and not summary["remaining_suites"],
            "incomplete or stale selected checks")
    bindings = {}
    for name in ("limits", "attempts", "placement", "prepared", "completion", "query", "paging"):
        path = "execution-limits" if name == "limits" else name
        data = read(base / path / "binding.json")
        reference = summary[name]
        require(data["passed"] and data.get("binding", data)["source_revision"] == revision
                and (canonical_digest(data) == reference["digest"] if "digest" in reference else data == reference),
                "stale or missing " + name)
        bindings[name] = data
    for name in ("pool", "session"):
        data = read(base / name / "summary.json")
        require(data["revision"] == revision, "stale " + name)
        bindings[name] = data
    links = {k: canonical_digest(v) for k, v in bindings.items()}
    raw = {}
    for name in ("prepared", "query", "paging", "pool", "session"):
        data = read(base / name / "source.json")
        require(data.get("revision", data.get("source_revision")) == revision
                and canonical_digest(data) == bindings[name]["source"], "changed source " + name)
        raw[name] = data
    for key, required in (("prepared", ("attempts", "limits")), ("query", ("attempts", "completion", "prepared")),
                          ("paging", ("attempts", "query"))):
        require(raw[key]["dependencies"] == {k: links[k] for k in required}, "different dependencies for " + key)
    require(bindings["completion"]["dependencies"]["limits"] == links["limits"]
            and bindings["attempts"]["binding"]["pages"]["limits"] == links["limits"],
            "different execution limits")
    return summary, bindings, raw, links


def agree(trace, bindings, raw):
    """Each imported postcondition must concern the very body consumed downstream."""
    defs = trace["definitions"]
    for role in ("serialize", "execute_raw_with_consistency"):
        method = SELECTED[role]
        require(raw["prepared"]["bodies"][method] == raw["query"]["bodies"][method] == defs[role]["receipt"],
                "prepared and query bodies differ")
    for role in ("fiber", "session_page", "prepared_pages", "wrapper", "fetch_next", "execute_raw_with_consistency"):
        require(raw["paging"]["sources"][role] == defs[role]["receipt"]
                == bindings["attempts"]["binding"]["pages"]["sources"][role]
                == bindings["limits"]["binding"]["sources"][role], "paging and attempt bodies differ")
    require(bindings["limits"]["binding"]["sources"]["execute_iter"] == defs["execute_iter"]["receipt"],
            "different execution entry")
    for table, roles in (
        (bindings["placement"]["binding"]["sources"], ("token",)),
        (raw["pool"]["bindings"], ("pool",)),
        (raw["session"]["bindings"], ("execute_iter", "prepared_pages", "fetch_next")),
    ):
        for role in roles:
            source = table[SELECTED[role]]
            require(source["def_hash"] == defs[role]["compiler"] and source["body_sha256"] == defs[role]["body"],
                    "different body for " + role)


def modules(base, bindings):
    inputs = {
        "Placement": ("placement/safety", bindings["placement"]["safety"], "disabled"),
        "Pool": ("pool/safety", bindings["pool"]["safety"], "checkout isolated stale_disconnect"),
        "Prepared": ("prepared/safety", bindings["prepared"]["models"]["safety"], "agreement"),
        "Attempts": ("attempts/model", bindings["attempts"]["model"], "prefix"),
        "Query": ("query/model", bindings["query"]["model"], "execution"),
        "Paging": ("paging/model", bindings["paging"]["model"], "continuation cancelled failed"),
    }
    safety = {key: imported(base, *args) for key, args in inputs.items()}
    page = imported(base, "paging/progress", bindings["paging"]["progress"], "cleanup")
    session = imported(base, "session/progress", bindings["session"]["progress"], "release graceful forced")
    return projects(safety, page, session)


def verify_prepared(base, output, profile, specs, revision, validate):
    summary, bindings, raw, links = dependencies(base, revision)
    driver = read(base / "inventory/scylla/inventory.json")
    require(driver["source_revision"] == revision and driver["source_dirty"] is False, "stale dev inventory")
    trace = sources(driver, profile)
    agree(trace, bindings, raw)
    trace["dependencies"] = links
    trace["controls"] = controls(profile, trace, bindings, raw, agree)
    retain(output / "source.json", trace, validate)
    reports = verify(output, modules(base, bindings), validate)
    evidence, scalar_negatives = annotated(base, summary, profile, specs, driver)
    laws = {}
    for project, claims in (("handoff", SAFETY), ("progress", TEMPORAL)):
        for theorem, (conclusion, premise, _, _) in claims.items():
            laws[theorem] = dict(outcome="conditional", conclusion=conclusion, premises=premise,
                                 project=project, receipt=reports[project])
    for role, names in (
        ("execute_iter", tuple(laws)),
        ("prepared_pages", ("resume", "teardown")),
        ("session_page", ("replacement", "resume")),
        ("fiber", ("replacement", "resume")),
        ("pool", ("replacement",)),
        ("fetch_next", ("teardown", "drain")),
        ("execute_raw_with_consistency", ("resume",)),
    ):
        key = trace["definitions"][role]["id"]
        evidence[key] = [dict(property=name, outcome="conditional", source=canonical_digest(trace)) for name in names]
    return evidence, dict(properties=laws, dependencies=links, source=canonical_digest(trace),
                          source_correspondence="selected normal MIR, suspension and destruction paths",
                          full_rust_refinement="unproved", rejected=trace["controls"], rejected_scalars=scalar_negatives)


def run(base, all_features, validate):
    revision = head()
    suffix = "-all" if all_features else ""
    public = base / ("public" + suffix)
    output = base / ("handoff" + suffix)
    if not validate:
        output.mkdir()
    inventory = read(public / "coverage.json")
    spec = read(public / "specification.json")
    check_bindings(spec, inventory)
    selection = inventory["unexamined"]["features"]
    require(inventory["source_revision"] == revision and inventory["source_dirty"] is False
            and selection["except"] == dict(default_switch=True, requested=selection["axes"] if all_features else [])
            and all(file_hash(ROOT / k) == v for k, v in inventory["cargo_inputs"].items()),
            "unexpected feature selection, revision or Cargo inputs")
    summary = dict(revision=revision, inventory=inventory["fingerprint"], specification=canonical_digest(spec),
                   scope=selection["except"], outside_selection=inventory["unexamined"], profiles=[],
                   causes=CAUSES, whole_driver="unproved")
    for profile, specs in zip(inventory["profiles"], spec["profiles"], strict=True):
        evidence = {}
        if not all_features and profile["id"] == "dev":
            evidence, summary["selected"] = verify_prepared(base, output, profile, specs, revision, validate)
        transfers = prove_structured(profile, specs, output, validate)
        for key, claims in transfers.items():
            evidence.setdefault(key, []).extend(claims)
        selected = {k for k, row in profile["definitions"].items() if obstacle(row) in {"borrow", "place", "unsafe"}}
        loans, coverage = prove_loans(profile, selected, output, validate)
        for key, claims in loans.items():
            evidence.setdefault(key, []).extend(claims)
        result = reconcile(profile, specs, evidence, output, validate)
        result["loans"] = dict(coverage, rejected=loan_controls(profile))
        result["rejected_structured"] = structured_controls(profile)
        summary["profiles"].append(result)
        print(output.name, result["id"], "roots", result["roots"], "reachable definitions",
              result["reachable_definitions"], "open obligations", sum(result["blockers"].values()), flush=True)
    require(head() == revision, "checkout changed during verification")
    retain(output / "summary.json", summary, validate)
    print("Whole driver", summary["whole_driver"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("base", type=Path)
    parser.add_argument("--all-features", action="store_true")
    parser.add_argument("--validate", action="store_true", help="Recompute and compare retained checks and rows.")
    args = parser.parse_args()
    run(args.base.resolve(), args.all_features, args.validate)
