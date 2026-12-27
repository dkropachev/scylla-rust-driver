"""Inject changes into production MIR, LLVM and ELF while retaining source and contracts."""

from copy import deepcopy
from pathlib import Path
import hashlib
import tempfile
import unittest
from unittest.mock import patch

from cpp_contracts.rust_frontend import extract_rust_shared_input
from cpp_contracts.rust_frontend.extract import REPO_ROOT
from cpp_contracts.rust_frontend.preservation import derive_preservation
from cpp_contracts.verification.preservation import verify_preservation
from scalar_machine import release_sites
from scalar_preservation import HELPERS, ROOT, TOOLS, check_llvm_targets


@unittest.skipUnless(TOOLS.antt.is_file() and TOOLS.antt_core.is_file(), "requires pinned proof image")
class ProductionControls(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        # Build both real Cargo profiles once. Reuse only for rejection
        # controls, each with its own copy of the observed compiler facts.
        cls.bundles = {
            profile: extract_rust_shared_input(
                ROOT / "Cargo.toml", package="scylla", profile=profile, panic="unwind",
                preservation_roots=list(HELPERS.values()), codegen=True, llvm=True, machine=True,
                target_dir=ROOT / "build/preservation-target" / profile,
            ) for profile in ("dev", "release")
        }

    def check_mutation(self, area, mutate, *, profile="dev", theorem="preserves0",
                       rejection=None, llvm=False, machine=False):
        def changed(*args, **kwargs):
            bundle = deepcopy(self.bundles[profile])
            unit, = [u for u in bundle["profiles"][0]["units"] if u["qualified_name"] == HELPERS[area]]
            trees = unit["source_receipt"]["preservation"]
            mutate(trees["llvm"] if llvm or machine else trees["mir"]["blocks"] if profile == "dev" else trees["sites"])
            return bundle

        sites = None
        if machine and profile == "release":
            name = HELPERS[area]
            sites = {name: release_sites(HELPERS)[name]}
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / area
            with patch("cpp_contracts.rust_frontend.preservation.extract_rust_shared_input", changed):
                report = verify_preservation(
                    ROOT / "Cargo.toml", REPO_ROOT / "environment/toolchain.lock.json", output, TOOLS,
                    package="scylla", roots=[HELPERS[area]], profile=profile, codegen=True, llvm=llvm or machine,
                    machine=machine, inline_sites=sites,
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

    def test_unjustified_dev_overflow_flag(self):
        def change(emitted):
            only, = emitted
            only["body"] = only["body"].replace("add i64 %bits", "add nuw i64 %bits")

        self.check_mutation("token-bias", change, llvm=True, theorem="emits0")

    def test_llvm_inline_faults(self):
        def replace(old, new):
            def change(emitted):
                body = emitted[0]["body"]
                self.assertIn(old, body)
                emitted[0]["body"] = body.replace(old, new, 1)

            return change

        self.check_mutation("token-bias", replace("xor i64 %_72, -9223372036854775808", "xor i64 %_72, 0"),
                            profile="release", llvm=True, theorem="emitsInline0r")
        self.check_mutation("timeout-floor", replace("i64 -1, i64 %spec.store.select", "i64 0, i64 %spec.store.select"),
                            profile="release", llvm=True, theorem="emitsInline0r")
        self.check_mutation("timeout-floor", replace("icmp samesign ugt i128", "icmp samesign ult i128"),
                            profile="release", llvm=True, rejection="unsupported LLVM inline instruction")
        self.check_mutation("timeout-floor", replace("trunc nuw i128", "trunc nsw i128"),
                            profile="release", llvm=True, rejection="unsupported LLVM inline instruction")
        self.check_mutation("token-bias", lambda emitted: emitted.pop(),
                            profile="release", llvm=True, rejection="missing or duplicated LLVM")

    def test_swapped_llvm_destination(self):
        bundle = deepcopy(self.bundles["release"])
        name = HELPERS["timeout-floor"]
        unit, = [u for u in bundle["profiles"][0]["units"] if u["qualified_name"] == name]
        target, = unit["source_receipt"]["preservation"]["llvm"]
        target["body"] = target["body"].replace("ptr %report, i64 160", "ptr %report, i64 184")
        with patch("cpp_contracts.rust_frontend.preservation.extract_rust_shared_input", return_value=bundle):
            spec = derive_preservation(ROOT/"Cargo.toml", package="scylla", roots=[name],
                                       profile="release", codegen=True, llvm=True)
        with self.assertRaisesRegex(ValueError, "LLVM timeout destination"):
            check_llvm_targets("release", "timeout-floor", spec["claims"][name])

    def test_changed_shift_count_origin(self):
        def change(emitted):
            target, = [e for e in emitted if e["symbol"].endswith("19with_computed_shard")]
            line, = [s for s in target["body"].splitlines()
                     if " = extractvalue { i16, i8 }" in s and s.endswith(", 1")]
            target["body"] = target["body"].replace(line, "  " + line.split()[0] + " = add i8 0, 0")

        self.check_mutation("token-bias", change, profile="release", llvm=True,
                            rejection="shift-count producer")

    def test_unmasked_poison_escape(self):
        def change(emitted):
            target, = emitted
            cast, = [s.split()[0] for s in target["body"].splitlines() if " = trunc nuw i128 %_24.i " in s]
            anchor = "  store i64 %_4.sroa.0.0.i,"
            self.assertIn(anchor, target["body"])
            target["body"] = target["body"].replace(anchor, f"  %extra = add i64 {cast}, 1\n" + anchor, 1)

        self.check_mutation("timeout-floor", change, profile="release", llvm=True,
                            rejection="escaping speculative LLVM value")

    def test_changed_object_bytes(self):
        def replace(symbol, old, new, offset=None):
            def change(emitted):
                target, = [e for e in emitted if symbol in e["symbol"]]
                obj = target["object"]
                raw = bytearray.fromhex(obj["text"])
                pos = raw.index(bytes.fromhex(old)) if offset is None else offset
                stop = pos + len(bytes.fromhex(old))
                self.assertEqual(raw[pos:stop].hex(), old)
                raw[pos:stop] = bytes.fromhex(new)
                obj["text"] = raw.hex()
                obj["function"]["bytes_sha256"] = hashlib.sha256(raw).hexdigest()
            return change

        self.check_mutation("timeout-floor", replace("positive_timeout", "4883ff0074", "4883ff0075"),
                            machine=True, theorem="assembles0")
        self.check_mutation("token-bias", replace("19with_computed_shard", "80", "40", 0x2F),
                            machine=True, profile="release", theorem="assemblesInline0r")
        self.check_mutation("timeout-floor", replace("20DriverConfigReporter6report", "490f45", "490f44", 0x35F),
                            machine=True, profile="release", theorem="assemblesInline0r")
        self.check_mutation("token-bias", replace("10ReplicaSet6chooseNtNtC", "80", "40", 0x7A3),
                            machine=True, profile="release", rejection="inconsistent hoisted constant producers")
        self.check_mutation("token-bias", replace("18ReplicaSetIterator", "4989f7", "4989d7", 0x55E),
                            machine=True, profile="release", rejection="hoisted constant copy")
        self.check_mutation("token-bias", replace("10ReplicaSet6chooseNtNtNt", "4989d4", "4189d4", 0xB0),
                            machine=True, profile="release", rejection="hoisted constant copy")
        self.check_mutation("timeout-floor", replace("20DriverConfigReporter6report", "01", "02", 0x676),
                            machine=True, profile="release", rejection="unexpected interleaved caller store")
        self.check_mutation("timeout-floor", replace("20DriverConfigReporter6report", "0801", "1001", 0xC72),
                            machine=True, profile="release", rejection="inline spill")
        self.check_mutation("timeout-floor", replace("20DriverConfigReporter6report", "0001", "f800", 0xC7A),
                            machine=True, profile="release", rejection="inline spill")


if __name__ == "__main__":
    unittest.main()
