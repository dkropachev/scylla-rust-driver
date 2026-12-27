"""Join the selected proofs to their own compiler inventories without claiming whole-driver coverage."""

from collections import Counter
import json
from pathlib import Path

from cpp_contracts.shared.schema import canonical_digest
from cpp_contracts.verification.check import file_hash

from async_evidence import OUTCOMES, SUPPORT, read, require
from build_matrix import domain, selected as default_requests
from check import SUITES, verdict
from event_report import linkage_report, stream_report
from scalars import EXTRA_MUTATIONS

# Each of these is required even when the enclosing shell script exits 0.
# A safety-model receipt never serves as a Rust progress transfer.
PROJECTS = """
    allocation attempts/model codec/positive execution-limits/model extensions/dispatch extensions/positive
    fallthrough frames/positive metadata/safety metadata/progress interference/stream/proof nested/transfer
    observers/model paging/model
    paging/progress placement/progress placement/safety poll-work pool/progress pool/safety ports
    prepared/progress prepared/safety progress public/model query/model reader/ReadChunks reader/ReadDispatch
    reader/turn/transfer readers retirement/age retirement/lifetime retry/model setup/safety setup/temporal
    session/model session/progress source-object/dev source-object/release writer/progress writer/safety
""".split()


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


def progress(root, summary, full):
    completion, gate = summary["completion"], summary["async_progress"]
    require(completion == read(root / "completion/binding.json") and completion["passed"]
            and completion["source_correspondence"] == "checked"
            and completion["source_revision"] == summary["source_revision"]
            and completion["claims"].keys() == {"outer", "inner", "cold", "direct", "agreement", "cancel"}
            and len(completion["claims"]["cancel"]["entries"]) == 23, "incomplete request completion")
    require(gate["passed"] and gate["claims"].keys() == SUPPORT.keys() and gate["rejections"]
            and (not full or gate["matched_clean_replay"]), "incomplete async replay")
    selected = {}
    for group, section in (("async", gate), ("completion", completion)):
        for name, row in section["claims"].items():
            folder = root / row["project"]
            report = project(folder)
            require(report["fingerprint"] == row["fingerprint"] and row["premises"]
                    and row["premises"] == read(folder / "spec.json")["premises"],
                    f"stale {group} premises for {name}")
            if group == "completion":
                require(completion["rejections"]["stall-" + name]["cycle"] and row["omitted"]
                        and all(w["cycle"] for w in row["omitted"].values()), f"missing {name} controls")
            else:
                require(row["outcome"] == "conditional" and not row["open_obligations"]
                        and row["source_correspondence"] == "checked", f"invalid {name} transfer")
            selected[group + "/" + name] = dict(outcome="conditional", premises=row["premises"],
                                                project=row["project"], theorem=row["theorem"])
    require("delivery" in selected["async/repoll"]["premises"], "dropped wake delivery premise")
    return selected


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
        expected = {}
        for area, definition, mutation, witness in SUITES[suite]:
            expected[area] = (definition, None)
            for name, args in ((mutation, witness), *EXTRA_MUTATIONS.get(area, ())):
                expected[name] = (None, args)
        for case in cases:
            definition, witness = expected.pop(case["name"])
            item = items.pop(case["target_id"])
            require(item == read(root / case["receipt"]) and item["outcome"] == case["outcome"]
                    and item["binding"]["external_assumptions"] == case["assumptions"]
                    and item["qualified_name"] == case["function"] and case["witness"] == witness
                    and (definition is None or case["function"] == definition)
                    and case["passed"] is True and verdict(item, witness, summary["scope"]),
                    f"changed proof result for {case['name']}")
            rows.append(case)
        require(not expected, f"missing {suite} cases {list(expected)}")
    counts = Counter(row["outcome"] for row in rows)
    require(not items and summary["outcomes"] == {s: counts[s] for s in OUTCOMES},
            "unaccounted scalar result")
    return dict(cases=rows, outcomes=summary["outcomes"], trusted=trusted)


def summarize(root, scope, revision, verifier):
    full = scope == "full"
    summary = read(root / "summary.json")
    require(summary["passed"] is True and summary["source_revision"] == revision
            and summary["verifier_revision"] == verifier and summary["coverage"]["source_dirty"] is False
            and summary["scope"] == ("full" if full else "source-contracts"), "stale selected source run")
    projects = {}
    for name in PROJECTS + (["public-all/model"] if full else []):
        proof = project(root / name)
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
            require(handoff["properties"] and handoff["rejected"], "missing handoff guarantees or controls")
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
    return dict(builds=builds, projects=projects, handoff=handoff, progress=progress(root, summary, full),
                scalar=scalars(root, summary, full), setup=setup, space=space, whole_driver="unproved",
                decoder_requests=[dict(defaults=d, features=list(f)) for d, f in default_requests(space)],
                stream=stream, linkage=linkage_report(root / "linkage", stream),
                async_clean_replay=full, executable_preservation="unsupported")
