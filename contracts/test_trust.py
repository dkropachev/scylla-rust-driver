"""Replay dependency substitution and lost runtime notification at the source boundary."""

from pathlib import Path
import shutil
import subprocess
from tempfile import TemporaryDirectory
import unittest

from cpp_contracts.rust_frontend import PINNED_NIGHTLY
from cpp_contracts.rust_frontend.inventory import inventory_rust
from cpp_contracts.rust_frontend.refinement import make_obligations, rust_source
from cpp_contracts.verification.trace import check_concrete_progress
from request_evidence import ROOT, check_header
from request_refinement import derive_request


# An unchanged consumer observes the bytes actually produced by the linked crate.
PROBE = """
//! Report the stream ID as received by a big-endian peer.
use scylla_cql::frame::{SerializedRequest, request::options::Options};
fn main() {
    let mut request = SerializedRequest::make(&Options, None, false).unwrap();
    request.set_stream(1);
    println!("{:02x}{:02x}", request.get_data()[2], request.get_data()[3]);
}
"""


def observe(workspace):
    inventory = inventory_rust(workspace / "Cargo.toml", package="scylla-cql",
                               target_dir=workspace / "target")
    unit, = [u for u in inventory["profiles"][0]["definitions"]
             if u["qualified_name"] == "scylla_cql::frame::SerializedRequest::set_stream"]
    encoded = subprocess.check_output(
        ["cargo", "+" + PINNED_NIGHTLY, "run", "--quiet", "--locked",
         "-p", "scylla-cql", "--example", "stream_probe"],
        cwd=workspace, text=True,
    )
    return unit, rust_source(inventory, unit), encoded.strip()


class TrustBoundary(unittest.TestCase):
    def test_repoll_depends_on_delivery(self):
        inventory = inventory_rust(ROOT / "Cargo.toml", package="scylla")
        tools = {"driver": inventory["frontend"]["compiler_identity"]["driver_sha256"]}
        spec = make_obligations(**derive_request(inventory, "repoll", tools, cql=None))
        self.assertIn("delivery", spec["claims"]["repoll"]["allowed_premises"])
        self.assertEqual(check_concrete_progress(spec, "repoll")["status"], "checked")
        stalled = check_concrete_progress(spec, "repoll", omit=["delivery"])
        self.assertEqual(stalled["status"], "violated")
        self.assertTrue(stalled["cycle"])
        for start, _, end in stalled["cycle"]:
            self.assertEqual((start, end), ("issued.waiting", "issued.waiting"))

    def test_same_version_different_codec(self):
        # Never edit the live driver checkout or ask the verifier to accept
        # the temporary workspace as clean source evidence.
        with TemporaryDirectory() as scratch:
            root = Path(scratch).resolve()
            subprocess.run(["git", "checkout-index", "--all", f"--prefix={root}/"],
                           cwd=ROOT, check=True)
            lock = root / "Cargo.lock"
            shutil.copyfile(root / "contracts/baseline.lock", lock)
            subprocess.run(["git", "apply", "contracts/experiment.patch"], cwd=root, check=True)
            pinned = lock.read_bytes()
            example = root / "scylla-cql/examples/stream_probe.rs"
            example.parent.mkdir(exist_ok=True)
            example.write_text(PROBE)
            original, before, wire = observe(root)
            self.assertEqual(check_header(original)["ids"], 32768)
            self.assertEqual(wire, "0001")

            module = root / "scylla-cql/src/frame/mod.rs"
            code = module.read_text()
            self.assertEqual(code.count("stream.to_be_bytes()"), 1)
            module.write_text(code.replace("stream.to_be_bytes()", "stream.to_le_bytes()"))
            substituted, after, wire = observe(root)
            self.assertEqual(lock.read_bytes(), pinned)
            self.assertEqual(wire, "0100")
            self.assertNotEqual(before["source_sha256"], after["source_sha256"])
            self.assertNotEqual(before["body_sha256"], after["body_sha256"])
            with self.assertRaisesRegex(ValueError, "unsupported stream ID write"):
                check_header(substituted)


if __name__ == "__main__":
    unittest.main()
