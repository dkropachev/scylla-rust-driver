"""Run rejection controls on the same production observations as stream_machine."""

from copy import deepcopy
import json
from pathlib import Path
import tempfile
import unittest

from cpp_contracts.shared.schema import canonical_digest
from cpp_contracts.verification import events, trace, transfer
from scalar_preservation import ROOT, TOOLS
from stream_machine import ERROR, FREE, NAMES, PENDING, Stream, WAITING


class ProductionStream(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        root = ROOT / "build/check/stream-machine"
        cls.spec = json.loads((root / "spec.json").read_text())
        report = json.loads((root / "report.json").read_text())
        if (not report["passed"] or report["status"] != "conditional"
                or report["binding"]["spec"] != canonical_digest(cls.spec)):
            raise ValueError("missing or changed production object proof")
        for folder in (root, root / "progress"):
            proof = json.loads((folder / "report.json").read_text())
            transfer.check_certificate_freshness(proof, folder)
            if not proof["passed"] or set(proof["kernels"]) != {"new", "proved"}:
                raise ValueError("incomplete production replay")

    def stream(self, role=None, opcode=None, mutation=None):
        records = deepcopy(self.spec["records"])
        if opcode:
            data = bytes.fromhex(records[role]["text"])
            old, new = bytes.fromhex(opcode), bytes.fromhex(mutation)
            self.assertEqual(len(old), len(new))
            self.assertEqual(data.count(old), 1)
            records[role]["text"] = data.replace(old, new).hex()
        return Stream(records, self.spec["frame"])

    def reject(self, facts, theorem):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "spec.json").write_text(json.dumps(facts))
            with self.assertRaises(trace.TransferFailure) as caught:
                transfer.check_certificate(
                    dict(kernels={}), root, TOOLS, "negative", events.certificate(facts, "negative"),
                    project="events", modules=events.MODULES,
                )
            self.assertEqual(caught.exception.stage, "elaboration")
            self.assertIn(theorem, (root / "antt.log").read_text())

    def test_production(self):
        stream = self.stream()
        self.assertEqual({k: r["instance"] for k, r in stream.records.items()}, NAMES)
        self.assertEqual(stream.evidence(self.spec["facts"]["orders"]), self.spec["facts"])
        self.assertEqual(stream.runs, self.spec["runs"])
        self.assertEqual(len(self.spec["facts"]["orders"]), 6)

    def test_both_publications_missed(self):
        facts = deepcopy(self.spec["facts"])
        facts["orders"].append(dict(first_fence="left", left_observes=False, right_observes=False, first_lock=None))
        self.reject(facts, "permitted6")

    def test_wrong_bitmap_slice(self):
        # Read the slice length from the segment array instead.
        s = self.stream("allocate", "488b38488b7008", "488b38488b7010")
        with self.assertRaisesRegex(ValueError, "different bitmap slice"):
            s.slot("allocate", FREE)

    def test_bypassed_barrier(self):
        records = deepcopy(self.spec["records"])
        table = records["fence"]["jump"]
        table[4] = table[2]
        with self.assertRaises(ValueError):
            Stream(records, self.spec["frame"]).slot("shutdown", WAITING, waiting=True)

    def test_wrong_admission_gate(self):
        s = self.stream("shutdown", "4883c710e8", "4883c750e8")
        with self.assertRaisesRegex(ValueError, "wrong keyspace shutdown"):
            s.slot("shutdown", WAITING, waiting=True)

    def test_wrong_saved_tag(self):
        # Emit capacity state 3 instead of the response state 4.
        s = self.stream("poll", "c6412004", "c6412003")
        facts = deepcopy(self.spec["facts"])
        facts["poll"][1]["pending"] = s.poll(4, PENDING)
        self.assertEqual(facts["poll"][1]["pending"]["tag"], 3)
        self.reject(facts, "poll1pending")

    def test_wrong_resume_target(self):
        records = deepcopy(self.spec["records"])
        table = records["poll"]["jump"]
        table[4] = table[3]
        with self.assertRaisesRegex(ValueError, "unexpected machine call"):
            Stream(records, self.spec["frame"]).poll(4, ERROR)

    def test_skipped_live_drop(self):
        # Suppress the destructor in the non-null Option arm.
        s = self.stream("option", "7502", "7402")
        facts = deepcopy(self.spec["facts"])
        facts["cancel"][4] = s.cancel(4)
        self.assertEqual(facts["cancel"][4], ["dispose"])
        self.reject(facts, "cancel4")

    def test_unwind_without_drop(self):
        # The landing pad tests the live ticket flag with a zero mask.
        s = self.stream("child", "f684248700000001", "f684248700000000")
        facts = deepcopy(self.spec["facts"])
        facts["poll"][1]["panicked"] = s.poll(4, "panic")
        self.assertNotIn("destroy", facts["poll"][1]["panicked"]["events"])
        self.reject(facts, "poll1panicked")

    def test_stale_registration(self):
        # Overwrite the wrong half of the saved Waker.
        with self.assertRaisesRegex(ValueError, "stored waker"):
            self.stream("register", "48894808488b442468", "48894800488b442468").slot("register", WAITING)

    def test_no_wake_after_shutdown(self):
        s = self.stream("shutdown", "741f", "eb1f")
        facts = deepcopy(self.spec["facts"])
        facts["shutdown"][1] = s.slot("shutdown", WAITING, waiting=True)
        self.assertNotIn("wake", facts["shutdown"][1]["events"])
        self.reject(facts, "slot1shutdown")

    def test_missing_delivery_or_scheduler(self):
        plan = events.lower_handoff(self.spec["handoff"], self.spec["facts"], {})
        for key in ("delivery", "scheduler"):
            witness = trace.check_concrete_progress(plan, "repoll", omit=[key])
            self.assertEqual(witness["status"], "violated")
            self.assertTrue(witness["cycle"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
