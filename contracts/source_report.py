"""Join the selected proofs to their own compiler inventories without claiming whole-driver coverage."""

import json
from pathlib import Path

from cpp_contracts.shared.schema import canonical_digest
from cpp_contracts.verification.check import file_hash

from async_evidence import counterexamples, read, require
from build_matrix import domain, selected as default_requests
from check import verdict
from event_report import linkage_report, stream_report
from progress_plan import ASYNC_PROJECTS, MODES, SUPPORT
from scalars import SUITES, targets
from selected_contracts import projects as required_projects, validate_handoff, validate_progress, validate_scalars


def project(path):
    report = read(path / "report.json")
    claims = report["concrete_claims"] if report["kind"] == "rust-dispatch" else report["claims"]
    require(report["passed"] is True and report["kernels"] and claims
            and canonical_digest(report["binding"]) == report["fingerprint"], f"incomplete proof {path}")
    if report["kind"] in ("safety-model", "temporal-model"):
        wanted = {c["theorem"] for c in claims} | {n for c in claims for n in c["countermodels"].values()}
        require(wanted == report["kernels"].keys(), f"missing model claim or control in {path}")
    else:
        require(report["kernels"].keys() == {"new", "proved"}, f"missing source kernel in {path}")
    for name, digest in report["generated"].items():
        require(file_hash(path / name) == digest, f"altered proof input {path}/{name}")
    modes = set()
    for kernel in report["kernels"].values():
        log = path / Path(kernel["log"]).name
        mode = kernel["command"][2]
        modes.add(mode)
        require(kernel["status"] == "checked" and kernel["exit_code"] == 0
                and kernel["command"][1] == "--kernel" and file_hash(log) == kernel["log_sha256"],
                f"invalid kernel receipt {log}")
        lines = log.read_text().splitlines()
        expected = ["new", "proved"] if mode == "both" else [mode]
        require([line for line in lines if line.startswith("kernel: ")] == ["kernel: " + k for k in expected]
                and lines[-1] == "passed", f"incomplete replay {log}")
    require(modes == {"both"} or (modes == {"new", "proved"} and report["kernels"].keys() == modes),
            f"missing kernel in {path}")
    return report


def check_omissions(spec, goal, observed):
    # Recheck the lasso and the remaining services against the retained
    # transition system. Speculation can have another valid initial prefix.
    replay = counterexamples(spec, goal)
    require(replay.keys() == observed.keys(), f"missing omission control for {goal}")
    for name, witness in replay.items():
        require(all(canonical_digest(observed[name][k]) == canonical_digest(value)
                    for k, value in witness.items() if k != "prefix" or goal != "selection"),
                f"changed {goal} control for {name}")


def check_lemmas(folder, name, lemmas):
    require(lemmas.keys() == SUPPORT[name], f"incomplete {name} lemmas")
    for key, lemma in lemmas.items():
        report = project(folder / key)
        if key == "rank":
            require(lemma["proof"] == report["generated"]["src/Lib.antt"] and lemma["claims"] == report["claims"],
                    "changed speculation rank")
        else:
            spec = read(folder / key / "spec.json")
            require(lemma["proof"] == report["fingerprint"] and lemma["claims"] == spec["claims"]
                    and lemma["premises"] == spec["premises"], f"changed {name} lemma {key}")
            if key == "untimed":
                check_omissions(spec, key, lemma["counterexamples"])


def progress(root, summary, full):
    completion, gate = summary["completion"], summary["async_progress"]
    require(completion == read(root / "completion/binding.json") and completion["passed"] is True
            and completion["source_correspondence"] == "checked" and completion["outcome"] == "conditional"
            and completion["source_revision"] == summary["source_revision"]
            and completion["claims"].keys() == set(MODES), "incomplete request completion")
    require(gate["passed"] is True and not gate["open_obligations"] and gate["claims"].keys() == SUPPORT.keys()
            and (not full or gate["matched_clean_replay"] is True), "incomplete async replay")
    selected = {}
    for group, section in (("async", gate), ("completion", completion)):
        for name, row in section["claims"].items():
            key = group + "/" + name
            path = ASYNC_PROJECTS[name] if group == "async" else key
            require(row["project"] == path, f"wrong project for {key}")
            folder = root / path
            report, spec = project(folder), read(folder / "spec.json")
            goal = "selection" if name == "speculation" else name
            claim = report["claims"][goal]
            require(report["kind"] == "rust-async-transfer" and report["status"] == "checked"
                    and report["fingerprint"] == row["fingerprint"] and row["premises"] == spec["premises"]
                    and claim["kind"] == "progress" and claim["premises"] == sorted(row["premises"])
                    and claim["theorem"] == row["theorem"], f"stale progress claim for {key}")
            if group == "completion":
                details = dict(outcome=completion["outcome"], omitted=row["omitted"], entries=row["entries"])
            else:
                require(row["outcome"] == "conditional" and not row["open_obligations"]
                        and row["claims"] == spec["claims"] and row["source_correspondence"] == "checked",
                        f"invalid {name} transfer")
                check_lemmas(folder.parent, name, row["lemmas"])
                details = dict(outcome=row["outcome"], omitted=row["counterexamples"], lemmas=sorted(row["lemmas"]))
            check_omissions(spec, goal, details["omitted"])
            selected[key] = dict(premises=row["premises"], project=row["project"], theorem=row["theorem"], **details)
    untimed = gate["claims"]["timeout"]["lemmas"]["untimed"]
    controls = {"async": gate["rejections"], "completion": completion["rejections"],
                "untimed": dict(premises=untimed["premises"], omitted=untimed["counterexamples"])}
    validate_progress(selected, controls)
    return selected, controls


def scalars(root, summary, full):
    require(set(summary["suites"]) == SUITES.keys() and not summary["remaining_suites"]
            and summary["reports"].keys() == {"scylla", "scylla-cql-core"}, "missing scalar suite")
    items, trusted = {}, {}
    for name, digest in summary["reports"].items():
        folder = root / name / ("verification" if full else "")
        report = read(folder / "report.json")
        require(canonical_digest(report) == digest, f"changed {name} report")
        trusted[name] = report["trusted_components"]
        for item in report["profiles"][0]["functions"]:
            key = item["target_id"]
            require(key not in items, f"duplicate scalar receipt for {key}")
            items[key] = item
    rows = []
    for suite, cases in summary["suites"].items():
        expected = {name: (function, example) for _, name, function, example in targets(suite)}
        for case in cases:
            definition, witness = expected.pop(case["name"])
            item = items.pop(case["target_id"])
            require(item == read(root / case["receipt"]) and item["outcome"] == case["outcome"]
                    and item["binding"]["external_assumptions"] == case["assumptions"]
                    and item["qualified_name"] == case["function"] and case["witness"] == witness
                    and case["function"] == definition and case["source"] == item["source"]
                    and case["binding"] == item["binding"]["fingerprint"]
                    and case["source_contract"] == item["evidence_stages"]["source_contract"]["status"]
                    and case["mir"] == item["evidence_stages"]["ir_to_rattle_mir"]["status"]
                    and case["passed"] is True and verdict(item, witness, summary["scope"]),
                    f"changed proof result for {case['name']}")
            rows.append(case)
        require(not expected, f"missing {suite} cases {list(expected)}")
    require(not items, "unaccounted scalar result")
    result = dict(cases=rows, outcomes=summary["outcomes"], trusted=trusted)
    validate_scalars(result, full)
    return result


def summarize(root, scope, revision, verifier):
    full = scope == "full"
    summary = read(root / "summary.json")
    require(summary["passed"] is True and summary["source_revision"] == revision
            and summary["verifier_revision"] == verifier and summary["coverage"]["source_dirty"] is False
            and summary["scope"] == ("full" if full else "source-contracts"), "stale selected source run")
    projects = {}
    for name, kind in required_projects(full).items():
        proof = project(root / name)
        require(proof["kind"] == kind, f"wrong proof kind for {name}")
        claims = proof["concrete_claims"] if proof["kind"] == "rust-dispatch" else proof["claims"]
        premises = proof.get("premises")
        if proof["kind"] == "rust-async-transfer":
            premises = read(root / name / "spec.json")["premises"]
        projects[name] = dict(kind=proof["kind"], claims=claims, premises=premises,
                              receipt=name + "/report.json", fingerprint=proof["fingerprint"])
        if name.startswith("source-object/"):
            profile = name.split("/")[1]
            require(proof["profile"]["profile_name"] == profile and proof["kind"] == "rust-source-object"
                    and proof["machine"] == "checked" and proof["linkage"] == "unproved"
                    and proof["executable"] == "not-claimed"
                    and proof["binding"]["spec"] == canonical_digest(read(root / name / "spec.json")),
                    f"wrong object transfer for {profile}")
            projects[name].update(profile=profile, machine=proof["machine"], linkage=proof["linkage"])
    space = domain()
    builds = []
    handoff = {}
    for suffix in ("", "-all") if full else ("",):
        directory = "handoff" + suffix
        ledger = read(root / directory / "summary.json")
        # handoff --validate independently recomputed the operation listings
        # immediately before this step, including dependency closure.
        require(ledger["whole_driver"] == "unproved" and ledger["revision"] == revision
                and [p["id"] for p in ledger["profiles"]] == ["dev", "release"], "missing operation ledger")
        if not suffix:
            handoff = ledger["selected"]
            validate_handoff(handoff)
        for profile in ledger["profiles"]:
            listing = root / directory / profile["listing"]
            require(file_hash(listing) == profile["sha256"], f"stale operations in {listing}")
            with listing.open() as stream:
                ready = sum(row["annotation"] is not None for row in map(json.loads, stream)
                            if row["category"] == "definition")
            builds.append(dict(**profile, operations=f"{directory}/{listing.name}",
                               inventory=ledger["inventory"], specification=ledger["specification"],
                               request=ledger["scope"], annotations=dict(ready=ready, pending=profile["definitions"] - ready),
                               features="including unstable" if suffix else "default"))
    setup = read(root / "setup/summary.json")
    require(setup["revision"] == revision and setup["configurations"] ==
            ["default", "openssl-010", "rustls-023", "openssl-010,rustls-023"], "missing TLS build")
    stream = stream_report(root / "stream-machine", revision)
    transfers, controls = progress(root, summary, full)
    return dict(builds=builds, projects=projects, handoff=handoff, progress=transfers, progress_controls=controls,
                scalar=scalars(root, summary, full), setup=setup, space=space, whole_driver="unproved",
                decoder_requests=[dict(defaults=d, features=list(f)) for d, f in default_requests(space)],
                stream=stream, linkage=linkage_report(root / "linkage", stream),
                async_clean_replay=full, executable_preservation="unsupported")
