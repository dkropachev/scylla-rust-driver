"""Gate source-level async claims on fresh driver adapters and checked transfers."""

import json
from pathlib import Path
import re
import subprocess
import time

from cpp_contracts.rust_frontend.refinement import check_obligations, make_obligations
from cpp_contracts.shared.schema import canonical_digest
from cpp_contracts.verification.check import VerificationError, file_hash
from cpp_contracts.verification.trace import check_concrete_progress

from cancellation_refinement import derive_cancellation, verify_cancellation
from request_refinement import derive_request, verify_requests
from speculation_refinement import derive_speculation, verify_speculation
from timeout_refinement import derive_timeout, verify_timeout

HERE = Path(__file__).resolve().parent
REQUESTS = ("capacity", "response", "repoll")
SUPPORT = {
    "capacity": {"frame", "boxed"},
    "response": {"frame", "boxed", "waker"},
    "repoll": {"frame", "boxed", "waker"},
    "cancellation": {"outer", "boxed"},
    "speculation": {"frame", "rank"},
    "timeout": {"wrapper", "runner", "generator", "untimed"},
}
OUTCOMES = ("proved", "conditional", "violated", "unsupported", "unproved", "tool-error")


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def read(path):
    return json.loads(path.read_text())


def bindings(bundle, cql, lock, proof_tools):
    """Recompute before and after the checks. Bind both ordinary selections."""
    return {
        "ordinary": canonical_digest(bundle), "cql": canonical_digest(cql),
        "driver": bundle["frontend"]["compiler_identity"]["driver_sha256"],
        "adapters": canonical_digest({p.name: file_hash(p) for p in HERE.iterdir()
                                      if p.suffix in {".py", ".antt"}}),
        "verifier": file_hash(HERE / "verifier.rev"),
        "lock": file_hash(lock),
        "proof_tools": canonical_digest(proof_tools.identity(read(lock), proof_scope="source-contracts")),
    }


def check_files(root, report):
    """Compare retained files with this invocation's in-memory tool receipts."""
    require(report["passed"] is True and canonical_digest(report["binding"]) == report["fingerprint"],
            f"{root.name} proof failed or binding changed")
    files = {"antt-project.json", "src/Lib.antt", "src/Temporal.antt"}
    if report["kind"] == "rust-async-transfer":
        files.update(("src/Transfer.antt", "spec.json"))
    require(report["generated"].keys() == files and report["kernels"]
            and {"src/" + p.name for p in (root / "src").iterdir()} == {k for k in files if k.startswith("src/")},
            f"missing or extra {root.name} replay inputs")
    retained = read(root / "report.json")
    expected = report
    if root.name == "selection":
        expected = {k: v for k, v in report.items() if k not in (
            "frame", "rank", "evidence", "witnesses", "premises")}
        expected.update(guarantee_level="relation-only", source_correspondence="unproved")
        require(canonical_digest(read(root.parent / "speculation.json")) == canonical_digest(report),
                "changed speculation receipt")
    require(canonical_digest(retained) == canonical_digest(expected), f"changed {root.name} receipt")
    for name, digest in report["generated"].items():
        require(file_hash(root / name) == digest, f"changed {root.name}/{name}")
    for key, receipt in {"antt": report["elaboration"], **report["kernels"]}.items():
        log = Path(receipt["log"])
        require(receipt["status"] == "checked" and receipt["exit_code"] == 0
                and log == root / (key + ".log") and file_hash(log) == receipt["log_sha256"],
                f"missing or changed {root.name}/{log.name}")
        if key != "antt":
            model = report["kind"] == "temporal-model"
            kernel = "both" if model else key
            theorem = "progress." + key if model else "transfer.checked_" + report["fingerprint"] + "_" + key
            lines = log.read_text().splitlines()
            require(len(lines) >= 4 and receipt["command"][1:] == ["--kernel", kernel, "--allow-native-ext", "nat", "--show",
                                               theorem, str(root / "proof-cache")]
                    and [l for l in lines if l.startswith("kernel: ")] ==
                    (["kernel: new", "kernel: proved"] if model else ["kernel: " + kernel])
                    and lines[-3].startswith(f'"{theorem}" : ') and lines[-2].endswith("axioms: none")
                    and lines[-1] == "passed", f"invalid {key} theorem receipt")


def transfer(root, report, tools, inputs=None):
    """A transfer alone checks a relation. Only the adapter can attest its Rust origin."""
    check_files(root, report)
    spec = read(root / "spec.json")
    if inputs is not None:
        require(canonical_digest(spec) == canonical_digest(make_obligations(**inputs)),
                f"stale {root.name} relation")
    require(all(spec["tools"].get(k) == v for k, v in tools.items()), "different verifier inputs")
    plan = check_obligations(spec, **{k: spec[k] for k in ("sources", "claims", "operations", "premises")})
    require(plan["status"] == "complete" and plan["fingerprint"] == report["binding"]["plan"]
            and canonical_digest(spec["sources"]) == report["binding"]["sources"]
            and report["binding"]["lock"] == tools["lock"]
            and canonical_digest(report["binding"]["tools"]) == tools["proof_tools"],
            f"unbound {root.name} proof")
    require(report["kind"] == "rust-async-transfer" and report["status"] == "checked"
            and report["claims"].keys() == spec["claims"].keys()
            and report["kernels"].keys() == {"new", "proved"}, f"incomplete {root.name} kernels")
    for kernel, receipt in report["kernels"].items():
        theorem = "transfer.checked_" + report["fingerprint"] + "_" + kernel
        require(receipt["theorem"] == theorem and receipt["command"][1:3] == ["--kernel", kernel]
                and receipt["log"] == str(root / (kernel + ".log")),
                f"wrong {root.name} theorem or kernel")
    return spec


def counterexamples(spec, goal):
    omissions = {}
    for premise in spec["concrete"]["fairness"]:
        witness = check_concrete_progress(spec, goal, omit=[premise])
        require(witness["status"] == "violated" and witness["cycle"], f"missing {premise} counterexample")
        omissions[premise] = witness
    require(omissions, f"missing {goal} fairness")
    return omissions


def assess(root, name, report, tools, inputs, untimed=None):
    require(report["guarantee_level"] == "conditional-source"
            and report["source_correspondence"] == "checked"
            and report.get("evidence"), f"{name} lacks source correspondence")
    if name == "speculation":
        project = root / "selection"
        lemmas = {k: report[k] for k in SUPPORT[name]}
        goal = "selection"
    else:
        project = root / name
        lemmas = report["lemmas"]
        goal = name
    require(lemmas.keys() == SUPPORT[name], f"missing {name} lemma")
    spec = transfer(project, report, tools, inputs)
    claim = spec["claims"][goal]
    require(claim["kind"] == "progress" and set(claim["allowed_premises"]) == spec["premises"].keys()
            and report["claims"][goal]["premises"] == claim["allowed_premises"], "wrong progress claim")
    omissions = counterexamples(spec, goal)
    if name == "speculation":
        require(report["witnesses"].keys() == omissions.keys() and all(
            all(report["witnesses"][key][k] == v for k, v in witness.items() if k != "prefix")
            for key, witness in omissions.items()), "different selection witness")
        omissions = report["witnesses"]
    else:
        require(canonical_digest(report["omitted"]) == canonical_digest(omissions)
                and report["premises"] == spec["premises"], "different witnesses or premises")
    support = {}
    for key, proof in lemmas.items():
        folder = root / key
        if key == "rank":
            check_files(folder, proof)
            require(proof["kind"] == "temporal-model"
                    and proof["kernels"].keys() == {"speculation", "frozen_clock", "stuck_attempt"}
                    and all(r["command"][1:3] == ["--kernel", "both"] for r in proof["kernels"].values()),
                    "missing termination or negative theorem")
            support[key] = {"claims": proof["claims"], "proof": proof["generated"]["src/Lib.antt"]}
        else:
            lemma = transfer(folder, proof, tools, untimed if key == "untimed" else None)
            support[key] = {"claims": lemma["claims"], "premises": lemma["premises"],
                            "proof": proof["fingerprint"]}
            if key == "untimed":
                support[key]["counterexamples"] = counterexamples(lemma, key)
                require(canonical_digest(proof["omitted"]) == canonical_digest(support[key]["counterexamples"])
                        and proof["premises"] == lemma["premises"], "changed untimed premises")
            elif key == "waker":
                require(lemma["claims"].keys() == {"repoll"}
                        and all(spec["sources"][k] == s for k, s in lemma["sources"].items()),
                        "waker belongs to a different request")
            else:
                role = "frame." + key if name == "timeout" else "execute" if name == "speculation" else key
                require(lemma["claims"].keys() == {"saved-awaitee", "frame-consumed"}
                        and lemma["sources"] == {"frame": spec["sources"][role]},
                        f"wrong {key} frame")
    return {
        "outcome": "conditional", "source_correspondence": "checked",
        "fingerprint": report["fingerprint"], "theorem": report["claims"][goal]["theorem"],
        "project": f"async/{root.name}/{project.name}", "lemmas": support,
        "dependencies": report.get("dependencies", {}),
        "rattle_correspondence": report["rattle_correspondence"],
        "relation": canonical_digest(spec), "claims": spec["claims"], "premises": spec["premises"],
        "states": len(spec["concrete"]["states"]), "edges": len(spec["concrete"]["transitions"]),
        "sources": {k: {key: v[key] for key in ("def_path", "def_hash", "body_sha256", "target_id")}
                    for k, v in spec["sources"].items()},
        "counterexamples": omissions, "open_obligations": [],
    }


def replay_identity(root):
    """Compare all portable evidence, including logs. Never load code from an archive."""
    anchor = read(root / "requests/capacity/report.json")
    original = Path(anchor["elaboration"]["cwd"]).parents[1]
    require(original.is_absolute() and original.name == "async", "invalid evidence root")
    rank = read(root / "speculation/rank/report.json")
    require(canonical_digest(rank["binding"]) == rank["fingerprint"], "stale induction binding")
    records = {}

    def normalize(item):
        # AnTT embeds its working directory in logs. Its elaborator also
        # prints elapsed time. First verify each unmodified log digest.
        if "log_sha256" in item:
            relative = Path(item["log"]).relative_to(original)
            require(".." not in relative.parts and relative.suffix == ".log", "unexpected log path")
            require(file_hash(root / relative) == item["log_sha256"], "changed proof log")
            item["log_sha256"] = str(relative)
        return item

    for path in root.rglob("*"):
        relative = path.relative_to(root)
        if "proof-cache" in relative.parts or not path.is_file():
            continue
        require(not path.is_symlink(), "expected a retained file")
        if path.suffix == ".json":
            data = json.loads(path.read_text(), object_hook=normalize)
            text = json.dumps(data, sort_keys=True).replace(rank["fingerprint"], "<induction>")
        elif path.name == "antt.log":
            text = re.sub(r", in [0-9.]+ s$", ", in <seconds>", path.read_text().rstrip())
        else:
            text = path.read_text()
        records[str(relative)] = canonical_digest(text.replace(str(original) + "/", "<output>/"))
    return records


def check_replay(root, fresh):
    expected = replay_identity(fresh)
    actual = replay_identity(root)
    changed = sorted(k for k in expected.keys() | actual.keys() if expected.get(k) != actual.get(k))
    require(not changed, f"replay differs in {changed[:5]}")


def _derive(name, bundle, inventory, cql, tools, reports):
    if name in REQUESTS:
        return derive_request(inventory, name, tools, cql=cql), None
    if name == "cancellation":
        return derive_cancellation(inventory, tools), None
    if name == "speculation":
        return derive_speculation(bundle, tools), None
    return (derive_timeout(bundle, tools, reports, cql=cql),
            derive_timeout(bundle, tools, reports, cql=cql, timed=False))


def _failure(report):
    statuses = {report.get("status")}
    for child in (report.get("elaboration", {}), *report.get("lemmas", {}).values(), *report.get("kernels", {}).values(),
                  report.get("rank", {}), report.get("frame", {})):
        if child and child.get("passed") is not True:
            statuses.add(_failure(child))
    return next((s for s in ("tool-error", "violated", "unsupported") if s in statuses), "unproved")


def prove(root, bundle, inventory, cql, lock, proof_tools, tools):
    """Run the adapters in dependency order. No prior verdict is an input."""
    reports, rows, elapsed = {}, {}, {}
    for group, names, verify in (
        ("requests", REQUESTS, verify_requests),
        ("cancellation", ("cancellation",), verify_cancellation),
        ("speculation", ("speculation",), verify_speculation),
        ("timeout", ("timeout",), verify_timeout),
    ):
        started = time.monotonic()
        folder = root / group
        options = {"cql": cql} if group in ("requests", "timeout") else {}
        try:
            if group == "timeout":
                require(reports.keys() == SUPPORT.keys() - {"timeout"}, "missing prerequisite source proof")
                options["reports"] = dict(reports)
            result = verify(bundle, lock, folder, proof_tools, tools, **options)
            require(result.keys() == set(names), f"unexpected {group} claims")
            for name in names:
                report = result[name]
                if not report["passed"]:
                    rows[name] = dict(outcome=_failure(report), source_correspondence="unproved",
                                      open_obligations=[report.get("reason", "incomplete transfer")],
                                      witness=report.get("witness"))
                    continue
                inputs, untimed = _derive(name, bundle, inventory, cql, tools, reports)
                rows[name] = assess(folder, name, report, tools, inputs, untimed)
                reports[name] = report
        except (KeyError, TypeError, ValueError, OSError, subprocess.SubprocessError,
                AttributeError, IndexError, RecursionError) as exc:
            error = isinstance(exc, (VerificationError, OSError, subprocess.SubprocessError))
            for name in names:
                rows.setdefault(name, dict(outcome="tool-error" if error else "unsupported",
                                           source_correspondence="unproved", open_obligations=[str(exc)]))
        elapsed[group] = round(time.monotonic() - started, 3)
        print("async", group, elapsed[group], "seconds", [rows[name]["outcome"] for name in names], flush=True)
    return rows, elapsed


def verify_async(root, bundle, inventory, cql, lock, proof_tools, *, replay=None, refresh=None):
    from test_async_evidence import check_evidence

    started = time.monotonic()
    result = {"passed": False, "claims": {}, "open_obligations": [], "scope": "ordinary rust-dev MIR"}
    try:
        tools = bindings(bundle, cql, lock, proof_tools)
        rows, times = prove(root / "async", bundle, inventory, cql, lock, proof_tools, tools)
        result.update(claims=rows, seconds=times, inputs=tools)
        require(rows.keys() == SUPPORT.keys() and all(r["outcome"] == "conditional" for r in rows.values()),
                "missing source evidence")
        result["rejections"] = check_evidence(root / "async", bundle, inventory, cql, tools)
        if replay:
            check_replay(replay, root / "async")
            result["matched_archive"] = True
        if refresh:
            new_bundle, new_inventory, new_cql = refresh()
            require(bindings(new_bundle, new_cql, lock, proof_tools) == tools, "compiler selection changed")
            fresh = root / "replay/async"
            checked, elapsed = prove(fresh, new_bundle, new_inventory, new_cql, lock, proof_tools, tools)
            result["replay_seconds"] = elapsed
            require(canonical_digest(checked) == canonical_digest(rows), "independent source results differ")
            check_replay(root / "async", fresh)
            result["matched_clean_replay"] = True
        require(bindings(bundle, cql, lock, proof_tools) == tools, "changed proof inputs")
        result["passed"] = True
    except (ValueError, TypeError, KeyError, IndexError, OSError, AssertionError, subprocess.SubprocessError) as exc:
        result["open_obligations"].append(f"{type(exc).__name__} {exc}")
        print("async progress incomplete", result["open_obligations"], flush=True)
    result["wall_seconds"] = round(time.monotonic() - started, 3)
    result["outcomes"] = {k: sum(row["outcome"] == k for row in result["claims"].values()) for k in OUTCOMES}
    return result


def markdown(result):
    lines = ["", "## Rust async progress", "",
             f"Source gate **{'passed' if result['passed'] else 'incomplete'}** "
             f"in {result['wall_seconds']} seconds for {result['scope']}. "
             "Executable correspondence and whole-driver behavior remain open.", ""]
    lines.extend("- " + reason for reason in result["open_obligations"])
    for name, row in result["claims"].items():
        lines += [f"### {name} ({row['outcome']})", ""]
        if row["open_obligations"]:
            lines.extend("- Open — " + reason for reason in row["open_obligations"])
            continue
        path = row["project"]
        lines += [f"[{row['theorem']}]({path}/report.json) uses a [relation]({path}/spec.json) "
                  f"with {row['states']} states and {row['edges']} edges. "
                  f"Supporting proofs cover {', '.join(row['lemmas'])}. "
                  "No open driver obligations within this scope.", ""]
        if name == "speculation":
            lines += ["[progress.speculation](async/speculation/rank/report.json) uses natural induction "
                      "to cover arbitrary finite work across repeated selections.", ""]
        if name == "timeout":
            lines += ["A silent peer is permitted. Expiry cancels outstanding work and can leave an orphan "
                      "holding its stream ID. The deadline gives no wall-clock bound.", ""]
        lines += ["<details><summary>Definitions and MIR body digests</summary>", ""]
        lines.extend(f"- `{s['def_path']}` — `{s['body_sha256']}`" for s in row["sources"].values())
        lines += ["", "</details>", ""]
        for title, item in [(name, row), *([("untimed", row["lemmas"]["untimed"])] if name == "timeout" else [])]:
            lines += [f"External premises for {title}", ""]
            lines.extend(f"- {k} ({v['owner']}) — {v['statement']}" for k, v in item["premises"].items())
            lines += ["", "Omitting each fairness premise admits an infinite execution.", ""]
            for k, w in item["counterexamples"].items():
                cycle = ", ".join(dict.fromkeys(str(e) for _, e, _ in w["cycle"]))
                lines.append(f"- {k} — repeat `{cycle}`" + (f" from `{w['stalled']}`" if "stalled" in w else ""))
            lines.append("")
    return lines
