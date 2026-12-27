"""Inject changes into rustc's production scalar MIR while retaining source and contracts."""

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
    def check_mutation(self, area, mutate):
        def changed(*args, **kwargs):
            bundle = extract_rust_shared_input(*args, **kwargs)
            unit, = [u for u in bundle["profiles"][0]["units"] if u["qualified_name"] == HELPERS[area]]
            mutate(unit["source_receipt"]["preservation"]["mir"]["blocks"])
            return bundle

        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / area
            with patch("cpp_contracts.rust_frontend.preservation.extract_rust_shared_input", changed):
                report = verify_preservation(
                    ROOT / "Cargo.toml", REPO_ROOT / "environment/toolchain.lock.json", output, TOOLS,
                    package="scylla", roots=[HELPERS[area]], profile="dev",
                    target_dir=ROOT / "build/preservation-target/dev",
                )
            self.assertFalse(report["passed"])
            self.assertEqual(report.get("stage"), "elaboration", report.get("reason"))
            self.assertIn("preserves0", (output / "antt.log").read_text())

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


if __name__ == "__main__":
    unittest.main()
