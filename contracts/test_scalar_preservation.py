"""Inject changes into rustc's production scalar MIR while retaining source and contracts."""

from copy import deepcopy
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from cpp_contracts.rust_frontend import extract_rust_shared_input
from cpp_contracts.rust_frontend.extract import REPO_ROOT
from cpp_contracts.verification.preservation import verify_preservation
from scalar_preservation import HELPERS, ROOT, TOOLS


@unittest.skipUnless(TOOLS.antt.is_file() and TOOLS.antt_core.is_file(), "requires pinned proof image")
class ProductionControls(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        # Build both real Cargo profiles once. Reuse only for rejection
        # controls, each with its own copy of the observed compiler facts.
        cls.bundles = {
            profile: extract_rust_shared_input(
                ROOT / "Cargo.toml", package="scylla", profile=profile, panic="unwind",
                preservation_roots=list(HELPERS.values()), codegen=True,
                target_dir=ROOT / "build/preservation-target" / profile,
            ) for profile in ("dev", "release")
        }

    def check_mutation(self, area, mutate, *, profile="dev", theorem="preserves0", rejection=None):
        def changed(*args, **kwargs):
            bundle = deepcopy(self.bundles[profile])
            unit, = [u for u in bundle["profiles"][0]["units"] if u["qualified_name"] == HELPERS[area]]
            trees = unit["source_receipt"]["preservation"]
            mutate(trees["mir"]["blocks"] if profile == "dev" else trees["sites"])
            return bundle

        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / area
            with patch("cpp_contracts.rust_frontend.preservation.extract_rust_shared_input", changed):
                report = verify_preservation(
                    ROOT / "Cargo.toml", REPO_ROOT / "environment/toolchain.lock.json", output, TOOLS,
                    package="scylla", roots=[HELPERS[area]], profile=profile, codegen=True,
                    target_dir=ROOT / "build/preservation-target" / profile,
                )
            self.assertFalse(report["passed"])
            if rejection is not None:
                self.assertEqual(report["status"], "unsupported")
                self.assertIn(rejection, report["reason"])
            else:
                self.assertEqual(report.get("stage"), "elaboration", report.get("reason"))
                self.assertIn(theorem, (output / "antt.log").read_text())

    def test_wrong_bias(self):
        def mutate(blocks):
            add, = [b for b in blocks if b.get("callee", "").endswith("::wrapping_add")]
            self.assertEqual(add["args"][1], {"u64": 1 << 63})
            add["args"][1] = {"u64": 1 << 62}

        self.check_mutation("token-bias", mutate)

    def test_reversed_branch(self):
        def mutate(blocks):
            branch, = [b for b in blocks if b["kind"] == "switch"]
            case, = branch["cases"]
            case["target"], branch["otherwise"] = branch["otherwise"], case["target"]
            branch["successors"] = [case["target"], branch["otherwise"]]

        self.check_mutation("timeout-floor", mutate)

    def test_wrong_inlined_bias(self):
        def change(sites):
            site, = sites
            block, = site["region"]["blocks"]
            stmt, = block["statements"]
            self.assertEqual(stmt["value"]["args"][1], {"u64": 1 << 63})
            stmt["value"]["args"][1] = {"u64": 1 << 62}

        self.check_mutation("token-bias", change, profile="release", theorem="inlined0p0")

    def test_wrong_inlined_timeout(self):
        def change(sites):
            block, = [b for b in sites[0]["region"]["blocks"] if b["statements"]]
            stmt, = block["statements"]
            self.assertEqual(stmt["value"], {"u64": 1})
            stmt["value"] = {"u64": 2}

        self.check_mutation("timeout-floor", change, profile="release", theorem="inlined0p0")

    def test_wrong_folded_timeout(self):
        def change(sites):
            bypass, = [b for b in sites[0]["region"]["blocks"] if b["kind"] == "goto" and b["previous"]]
            self.assertEqual(bypass["previous"]["value"], {"u64": 2**64 - 1})
            bypass["previous"]["value"] = {"u64": 0}

        self.check_mutation("timeout-floor", change, profile="release", theorem="inlined0p1")

    def test_missing_timeout_site(self):
        def change(sites):
            self.assertEqual(len(sites), 5)
            sites.pop()

        self.check_mutation("timeout-floor", change, profile="release", rejection="incomplete or duplicated")

    def test_wrong_bypass_join(self):
        def change(sites):
            bypass, = [b for b in sites[0]["region"]["blocks"] if b["kind"] == "goto" and b["previous"]]
            bypass["target"] = bypass["block"]

        self.check_mutation("timeout-floor", change, profile="release", rejection="unsupported inline bypass")

    def test_lost_timeout_at_consumer(self):
        def change(sites):
            site, = [s for s in sites if s["owner"].endswith("::connection_report")]
            region = site["region"]
            switch, = [b for b in region["blocks"] if b["kind"] == "switch"]
            consumer = region["continuation"][switch["otherwise"]]["consumer"]
            self.assertEqual(consumer["variant"], "ConnectReport")
            consumer["fields"][0] = {"u64": 0}

        self.check_mutation("timeout-floor", change, profile="release", rejection="missing at consumer")


if __name__ == "__main__":
    unittest.main()
