"""Required negative controls against a real, freshly checked proof chain."""

from copy import deepcopy
import json
from pathlib import Path
import shutil
from tempfile import TemporaryDirectory

from cpp_contracts.rust_frontend.refinement import make_obligations
from cpp_contracts.shared.schema import canonical_digest
from request_refinement import derive_request
from test_cancellation_refinement import check_cancellation
from test_request_refinement import check_requests
from test_speculation_refinement import check_rejections as check_speculation
from test_timeout_refinement import check_rejections as check_timeout


def check_evidence(root, bundle, inventory, cql, tools):
    from async_evidence import assess, replay_identity

    check_requests(inventory, tools, cql=cql)
    check_cancellation(inventory, tools)
    check_speculation(bundle)
    check_timeout(bundle)
    folder = root / "requests"
    inputs = derive_request(inventory, "capacity", tools, cql=cql)
    receipt = json.loads((folder / "capacity/report.json").read_text())
    baseline = replay_identity(root)
    rejected = []

    def reject(name, check):
        try:
            check()
        except (ValueError, FileNotFoundError):
            rejected.append(name)
            return
        raise AssertionError(f"accepted {name}")

    def evaluate(report=receipt, policy=inputs, identity=tools):
        return assess(folder, "capacity", report, identity, policy)

    reject("relation only", lambda: evaluate(dict(receipt, guarantee_level="relation-only")))
    reject("missing frame", lambda: evaluate(dict(receipt, lemmas={})))
    reject("different claim", lambda: evaluate(json.loads((folder / "response/report.json").read_text())))
    for key in tools:
        reject("changed " + key, lambda: evaluate(identity={**tools, key: "0" * 64}))
    for name in ("premise", "fairness", "edge", "MIR"):
        edited = deepcopy(inputs)
        if name == "premise":
            edited["premises"]["queue"]["statement"] = "No receiver service."
        elif name == "fairness":
            del edited["concrete"]["fairness"]["queue"]
        elif name == "edge":
            edited["concrete"]["transitions"].popitem()
        else:
            edited["sources"]["frame"]["body_sha256"] = "0" * 64
        reject("changed " + name, lambda: evaluate(policy=edited))

    # Test the same comparison used by scheduled and explicit replay. Alter
    # copies only, keeping the original artifact available for inspection.
    with TemporaryDirectory(dir=root.parent) as scratch:
        copy = Path(scratch) / "async"
        shutil.copytree(root, copy, ignore=shutil.ignore_patterns("proof-cache"))

        def compare():
            if replay_identity(copy) != baseline:
                raise ValueError("replay differs")

        compare()
        for file in ("requests/boxed/new.log", "requests/frame/proved.log",
                     "requests/waker/report.json", "speculation/rank/src/Lib.antt",
                     "cancellation/cancellation/spec.json", "timeout/untimed/report.json"):
            (copy / file).unlink()
            reject("omitted " + file, compare)
            shutil.copyfile(root / file, copy / file)
        for field in ("lemmas", "kernels", "premises"):
            altered = deepcopy(receipt)
            if field == "lemmas":
                altered[field]["frame"] = altered[field]["boxed"]
            if field == "kernels":
                altered[field]["proved"]["theorem"] = "other"
            if field == "premises":
                altered[field]["queue"]["statement"] = "Changed."
            (copy / "requests/capacity/report.json").write_text(json.dumps(altered))
            reject("tampered " + field, compare)
    # A changed semantic input must invalidate a warm proof. Regenerating
    # the unedited relation independently must still select the same plan.
    fresh = derive_request(inventory, "capacity", tools, cql=cql)
    if canonical_digest(make_obligations(**fresh)) != evaluate()["relation"]:
        raise AssertionError("independent relation differs")
    return rejected
