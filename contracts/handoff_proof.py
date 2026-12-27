"""Check theorems over the exact modules of independently checked subsystem projects."""

import json
from pathlib import Path
import re

from cpp_contracts.shared.schema import canonical_digest
from cpp_contracts.verification.check import file_hash, invoke
from cpp_contracts.verification.temporal import RULES

from async_paths import require
from connection_setup import HERE, LOCK, TOOLS

SAFETY = {
    "replacement": (
        "A policy-eligible retry uses a first-live checkout. Old-owner removal and retirement preserve its member and slot.",
        "The placement rule applies to the candidate. Use current probes, a distinct replacement and stable Arc identities.",
        "tables next)", "tables lost)"),
    "resume": (
        "The resumed EXECUTE carries the target's prepared ID, original bound bytes, size, last retry level and latest continuation.",
        "Uniform compatible preparations in this epoch. Opaque tokens interpreted for the same operation. "
        "The attempt and page histories are for this dispatch. The plan maps each position to its actual target.",
        "sent 10", "sent 7"),
    "teardown": (
        "Draining a final failed page exposes exactly the delivered prefix plus the unread suffix at racing cancellation.",
        "The same final error is accepted on both paths. The channel hands off at most one buffered and one unpublished page.",
        "failure e", "failure (suc e)"),
}
TEMPORAL = {
    "drain": (
        "After admission closes, disposing the remaining guards through completion, failure or pager cancellation permits a tracked join.",
        "A finite guard count after last tentative admission. Each active request settles or drops. Workers run, abort or finish. "
        "Cleanup and outstanding blocking jobs terminate. Untracked pager tasks are outside the join.",
        "Leads closed joined", "Leads closed (guard (suc zero))"),
}


def commands(root, name, theorem=None):
    if theorem:
        return [TOOLS.antt_core, "--kernel", "both", "--allow-native-ext", "nat",
                "--show", name + "." + theorem, root / "proof-cache"]
    return [TOOLS.antt, "check", "src"]


def receipt(root, name, result, theorem=None):
    log = root / ((theorem or "antt") + ".log")
    require(result["command"] == list(map(str, commands(root, name, theorem)))
            and result["status"] == "checked" and result["exit_code"] == 0
            and result["log"] == str(log) and file_hash(log) == result["log_sha256"],
            "invalid kernel receipt " + str(log))
    if theorem:
        text = log.read_text()
        require(f'"{name}.{theorem}" :' in text and "axioms: none" in text, "missing theorem " + theorem)


def imported(base, project, expected, names):
    root = base / project
    report = json.loads((root / "report.json").read_text())
    require(report["passed"] and canonical_digest(report) == expected
            and report["fingerprint"] == canonical_digest(report["binding"]), "stale model " + project)
    source = root / "src/Lib.antt"
    require(file_hash(source) == report["generated"]["src/Lib.antt"] and
            all(file_hash(Path(path)) == digest for path, digest in report["binding"]["files"].items()),
            "changed subsystem inputs " + project)
    package = report["binding"]["package"]
    receipt(root, package, report["elaboration"])
    claims = {c["theorem"]: c for c in report["claims"]}
    for theorem in names.split():
        require(claims[theorem]["model_status"] == "conditional"
                and claims[theorem]["premises"], "missing dependency premise " + theorem)
        receipt(root, package, report["kernels"][theorem], theorem)
    return source.read_text()


def projects(safety, page, session):
    # Existing standalone progress packages each declare Temporal.
    # Declare it once here so both use the same Leads and Choice types.
    progress = {"Temporal": RULES.read_text()}
    for key, text in (("PageProgress", page), ("SessionProgress", session)):
        require(text.count("pub mod Temporal\n") == 1, "missing temporal rules in " + key)
        progress[key] = text.replace("pub mod Temporal\n", "")
    return {"handoff": ({**safety, "Lib": (HERE / "Handoff.antt").read_text()}, SAFETY),
            "progress": ({**progress, "Lib": (HERE / "HandoffProgress.antt").read_text()}, TEMPORAL)}


def mutation(code, theorem, description):
    _, _, before, after = description
    start = code.index(f"pub {theorem} :")
    end = code.index(f"\n{theorem} ", start)
    statement = code[start:end]
    require(statement.count(before) == 1, "ambiguous mutation " + theorem)
    return code[:start] + statement.replace(before, after) + code[end:]


def files(name, root, modules, validate):
    manifest = dict(name=name, mounts={"std": str(TOOLS.antt_root / "lib"),
                                       "native": str(TOOLS.antt_root / "lib/native")})
    manifest["native-extensions"] = ["nat"]
    expected = {"src/" + module + ".antt": code for module, code in modules.items()}
    expected["antt-project.json"] = json.dumps(manifest) + "\n"
    if not validate:
        (root / "src").mkdir(parents=True)
        for path, text in expected.items():
            (root / path).write_text(text)
    require({p.stem for p in (root / "src").iterdir()} == modules.keys()
            and all((root / path).read_text() == text for path, text in expected.items()),
            "different proof modules " + name)
    return {path: file_hash(root / path) for path in expected}


def verify(output, packages, validate=False):
    tools = TOOLS.identity(json.loads(LOCK.read_text()), proof_scope="source-contracts")
    reports = {}
    for name, (modules, laws) in packages.items():
        root = output / name
        inputs = files(name, root, modules, validate)
        require(set(re.findall(r"^pub (\w+) :", modules["Lib"], re.M)) == laws.keys(),
                "unaccounted handoff claim")
        path = root / "report.json"
        if not validate:
            cache = root / "proof-cache"
            cache.mkdir()
            elaboration = invoke(commands(root, name), root, root / "antt.log", timeout=TOOLS.timeout,
                                 environment={"ANTT_CACHE_DIR": str(cache)})
            receipt(root, name, elaboration)
            kernels, rejected = {}, {}
            for theorem, spec in laws.items():
                kernels[theorem] = invoke(commands(root, name, theorem), root, root / (theorem + ".log"),
                                          timeout=TOOLS.timeout)
                receipt(root, name, kernels[theorem], theorem)
                negative = root / "negative" / theorem
                files(name, negative, {**modules, "Lib": mutation(modules["Lib"], theorem, spec)}, False)
                rejected[theorem] = invoke(commands(negative, name), negative, negative / "antt.log",
                                            timeout=TOOLS.timeout, environment={"ANTT_CACHE_DIR": str(negative / "proof-cache")})
            data = dict(inputs=inputs, tools=tools, elaboration=elaboration, kernels=kernels, rejected=rejected)
            path.write_text(json.dumps(data, indent=2) + "\n")
        data = json.loads(path.read_text())
        require(data["inputs"] == files(name, root, modules, True) and data["tools"] == tools
                and data["kernels"].keys() == data["rejected"].keys() == laws.keys(), "changed proof inputs")
        receipt(root, name, data["elaboration"])
        for theorem, spec in laws.items():
            receipt(root, name, data["kernels"][theorem], theorem)
            negative = root / "negative" / theorem
            files(name, negative, {**modules, "Lib": mutation(modules["Lib"], theorem, spec)}, True)
            result = data["rejected"][theorem]
            log = negative / "antt.log"
            diag = rf"(TypeMismatch|BoundaryMismatch|NoProofFound|TacticRefused): .*?in `{theorem}`[):]"
            require(result["status"] == "unproved" and result["exit_code"] and result["log"] == str(log)
                    and result["log_sha256"] == file_hash(log) and re.search(diag, log.read_text()),
                    "unexpected negative control for " + theorem)
        reports[name] = canonical_digest(data)
    return reports
