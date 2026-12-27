"""Reject changed dependencies, patches and runtime assumptions on successful clients."""

from copy import deepcopy
import json
from pathlib import Path
import shutil
import struct
import tempfile
import unittest

from cpp_contracts.executable.target_x86_64 import parse_elf64_object_bytes
from linkage import ROOT, TOKEN, check_dynamic, exchange, peer, runtime_link, static_link

OUT = ROOT / "build/check/linkage"


class Evidence(unittest.TestCase):
    def setUp(self):
        self.spec = json.loads((OUT / "static/spec.json").read_text())
        self.claim = self.spec["claims"][TOKEN]
        self.dynamic = json.loads((OUT / "session.json").read_text())
        self.records = json.loads((OUT.parent / "stream-machine/spec.json").read_text())["records"]

    def test_incompatible_dependency_and_wrong_relocation(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp) / "image"
            shutil.copytree(OUT / "static/image", folder)
            provider = folder / "provider.o"
            raw = provider.read_bytes()
            fn = parse_elf64_object_bytes(raw, file_path="provider.o").get_function(self.claim["trees"]["symbol"])
            changed = bytearray(raw)
            changed[fn.file_offset] ^= 1
            provider.write_bytes(changed)
            peer(folder / "client")
            with self.assertRaisesRegex(ValueError, "provider"):
                static_link.observe(folder, self.claim, exchange())
            provider.write_bytes(raw)
            # The linked call still reaches the right symbol, but the retained RELA targets request.
            binary = folder / "client"
            changed = bytearray(binary.read_bytes())
            shoff, = struct.unpack_from("<Q", changed, 40)
            rela, = struct.unpack_from("<Q", changed, shoff + 64*3 + 24)
            struct.pack_into("<I", changed, rela + 24 + 12, 6)
            binary.write_bytes(changed)
            peer(binary)
            with self.assertRaisesRegex(ValueError, "relocation"):
                static_link.observe(folder, self.claim, exchange())

    def test_session_runtime_and_coverage(self):
        folder = OUT / "dynamic"
        check_dynamic(folder, self.dynamic, self.records)
        for key in self.dynamic["open_obligations"]:
            changed = deepcopy(self.dynamic)
            del changed["open_obligations"][key]
            with self.assertRaisesRegex(ValueError, "obligations"):
                check_dynamic(folder, changed, self.records)
        self.dynamic["runtime"]["providers"]["malloc"]["path"] = "/lib/other.so"
        with self.assertRaisesRegex(ValueError, "assumptions"):
            check_dynamic(folder, self.dynamic, self.records)

    def test_wrong_linked_event_call(self):
        # Change the real relocated call operand in memory, with no source change.
        folder = OUT / "dynamic"
        image = bytearray((folder / "session").read_bytes())
        segment, = [s for s in self.dynamic["elf"]["segments"] if s["type"] == 1 and s["flags"] == 5]
        entry = self.dynamic["placements"]["poll"]
        patch = next(p for p in entry["patches"] if p["kind"] == 4)
        image[segment["offset"] + patch["place"] - segment["virtual_address"]] ^= 1
        selected = {k: v["source"] for k, v in self.dynamic["placements"].items()}
        with self.assertRaisesRegex(ValueError, "displacement"):
            runtime_link._placements(folder, image, self.records, selected)


if __name__ == "__main__":
    unittest.main()
