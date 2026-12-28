"""Check the request summary and corrupt copies of the matrix's retained evidence."""

from copy import deepcopy
import json
from pathlib import Path
import shutil
import sys
import tempfile
import unittest

from request_replay import CASE, JUSTICE, RECEIPTS, progress_digest, request_premises, validate_request_replay


def request_receipt():
    row = dict(status="conditional", profiles=["dev"], source_correspondence="adapter-replayed",
               model_validity="checked", justice=9, sources=71, certificate="a" * 64, receipts=RECEIPTS.copy(),
               premises=deepcopy(request_premises()),
               omitted={k: dict(status="violated", cycle=[["s", "wait", "s"]], justice=sorted(JUSTICE - {k}))
                        for k in JUSTICE})
    return dict(row, digests={stage: progress_digest(row) for stage in RECEIPTS})


class RequestReplay(unittest.TestCase):
    def test_only_the_dev_transfer_is_conditional(self):
        validate_request_replay(request_receipt())
        for change in (dict(profiles=["dev", "release"]), dict(status="checked"), dict(certificate=""),
                       dict(source_correspondence="unproved"), dict(model_validity="diagnostic"),
                       dict(receipts={}), dict(sources=0), dict(justice=8)):
            with self.subTest(change=change), self.assertRaisesRegex(ValueError, "incomplete dev request"):
                validate_request_replay(dict(request_receipt(), **change))

    def test_every_omission_has_a_cycle_under_the_other_eight_conditions(self):
        for name in JUSTICE:
            for change in (dict(status="checked"), dict(cycle=[]), dict(cycle=[["s", "poll", "t"]]),
                           dict(justice=sorted(JUSTICE))):
                row = request_receipt()
                row["omitted"][name].update(change)
                with self.subTest(name=name, change=change), self.assertRaises(ValueError):
                    validate_request_replay(row)
            row["omitted"].pop(name)
            with self.assertRaises(ValueError):
                validate_request_replay(row)

    def test_changed_statement_or_missing_cold_proof(self):
        row = request_receipt()
        row["premises"]["poll3/response/network"]["statement"] = "a reply may arrive"
        with self.assertRaises(ValueError):
            validate_request_replay(row)
        for name in request_premises():
            row = request_receipt()
            del row["premises"][name]
            row["digests"] = {stage: progress_digest(row) for stage in RECEIPTS}
            with self.subTest(name=name), self.assertRaisesRegex(ValueError, "premises"):
                validate_request_replay(row)
        row = request_receipt()
        del row["digests"]["empty"]
        with self.assertRaises(ValueError):
            validate_request_replay(row)


def live_controls(root):
    from cpp_contracts.verification.check import file_hash
    from cpp_contracts.verification.replay import workspace_coverage
    from nested_request import PROGRESS, request_summary

    evidence = {stage: json.loads((root / stage / "replay.json").read_text())["evidence"]
                for stage in RECEIPTS}
    summary = request_summary(root, evidence)
    print(summary["sources"], "dev sources,", summary["justice"], "omitted-premise cycles")

    def reject(reason, check, *args, **kwargs):
        try:
            check(*args, **kwargs)
        except ValueError as error:
            if reason not in str(error):
                raise
            print("Rejected", reason)
            return
        raise AssertionError("accepted " + reason)

    premise = evidence["primed"]["progress"][CASE]["premises"]["poll3/response/network"]
    premise["statement"] = "a reply may arrive"
    reject("different request caller, premises", request_summary, root, evidence)

    with tempfile.TemporaryDirectory(dir=root) as scratch:
        copied = shutil.copytree(root / "primed", Path(scratch) / "primed",
                                 ignore=shutil.ignore_patterns("proof-cache"))
        progress = copied / "progress" / CASE
        # A different compiler source set must fail even with an updated outer file digest.
        spec = progress / "spec.json"
        original = spec.read_bytes()
        changed = json.loads(original)
        changed["sources"]["caller"]["profile"]["workspace_sources"] = "0" * 64
        spec.write_text(json.dumps(changed))
        index = copied / "replay.json"
        old = index.read_bytes()
        replay = json.loads(old)
        replay["files"][str(spec.relative_to(copied))] = file_hash(spec)
        index.write_text(json.dumps(replay))
        reject("outside the selected build", workspace_coverage, copied, progress=PROGRESS)
        spec.write_bytes(original)
        index.write_bytes(old)
        for kernel in ("new", "proved"):
            log = progress / "transfer" / (kernel + ".log")
            data = log.read_bytes()
            log.unlink()
            reject("missing or altered replay files", workspace_coverage, copied, progress=PROGRESS)
            log.write_bytes(data)


if __name__ == "__main__":
    if len(sys.argv) == 2 and not sys.argv[1].startswith("-"):
        live_controls(Path(sys.argv.pop()))
    unittest.main()
