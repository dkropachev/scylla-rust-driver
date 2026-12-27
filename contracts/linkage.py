"""Check a loaded CQL token client and inventory the real Session executable."""

import argparse
import json
import os
from pathlib import Path
import select
import subprocess

from cpp_contracts.rust_frontend import runtime_link, static_link
from cpp_contracts.shared.schema import canonical_digest
from cpp_contracts.verification import events, transfer
from cpp_contracts.verification.preservation import verify_preservation
from scalar_preservation import ROOT, HELPERS, LAWS, TOOLS
from stream_machine import NAMES, derive

TOKEN = HELPERS["token-bias"]
RUNTIME_OBLIGATIONS = {"entry", "providers", "allocation", "runtime", "request"}


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def word(value):
    return value.to_bytes(4, "big")


def exchange():
    # One established v4 connection, stream 7, ONE and SKIP_METADATA.
    select_token = b"SELECT token(pk) FROM ks.t WHERE pk = 7"
    query = word(len(select_token)) + select_token + b"\0\1\2"
    rows = b"".join(map(word, (2, 4, 1, 1, 8)))  # ROWS, NO_METADATA, 1 column/row, 8 bytes
    return dict(request=b"\4\0\0\7\7" + word(len(query)) + query,
                prefix=b"\x84\0\0\7\x08" + word(len(rows) + 8) + rows,
                error=b"\x84\0\0\7\0" + word(6) + bytes(6))  # SERVER_ERROR


def peer(executable):
    frames = exchange()
    replies = [(frames["prefix"] + token.to_bytes(8, "big"), 0,
                (token ^ (1 << 63)).to_bytes(8, "little")) for token in (0, 7, 2**63-1, 2**63, 2**64-1)]
    replies.extend(((frames["error"], 1, b""), (b"", 2, b"")))
    runs = []
    for reply, status, result in replies:
        with subprocess.Popen([executable], env={}, stdin=subprocess.PIPE, stdout=subprocess.PIPE) as child:
            try:
                require(select.select([child.stdout], [], [], 5)[0], "client did not submit")
                request = os.read(child.stdout.fileno(), 4096)
                require(request == frames["request"], "wrong CQL request")
                output, _ = child.communicate(reply, timeout=5)
                require(child.returncode == status and output == result, "unexpected response or exit")
                runs.append(dict(request=request.hex(), reply=reply.hex(), result=output.hex(), status=status))
            finally:
                if child.poll() is None:
                    child.kill()
    return runs


def static(output, lock):
    proof = verify_preservation(
        ROOT / "Cargo.toml", lock, output, TOOLS, exchange=exchange(), package="scylla", roots=[TOKEN],
        profile="dev", codegen=True, llvm=True, machine=True, target_dir=ROOT / "build/preservation-target/dev")
    require(proof["passed"], proof.get("reason"))
    spec = json.loads((output / "spec.json").read_text())
    claim = spec["claims"][TOKEN]
    require(proof["linkage"] == "checked" and proof["executable"] == "conditional"
            and proof["entry"] == "_start" and proof["runtime"] == static_link.RUNTIME
            and proof["binding"]["spec"] == canonical_digest(spec)
            and "preservation.sourceToLoaded" in proof["claims"][TOKEN]["theorems"]
            and claim["contract"]["raw_clauses"] == {"requires": [], "modifies": [], "ensures": [LAWS["token-bias"]]},
            "missing loaded token contract")
    runs = peer(output / "image/client")
    require(canonical_digest(static_link.observe(output / "image", claim, exchange())) == canonical_digest(spec["linkage"]),
            "linked client changed during peer runs")
    (output / "observations.json").write_text(json.dumps(runs, indent=2) + "\n")
    return transfer.certificate_digest(output, proof, "preservation")


def stream_inputs(directory, lock):
    spec = json.loads((directory / "spec.json").read_text())
    proof = json.loads((directory / "report.json").read_text())
    progress = json.loads((directory / "progress/report.json").read_text())
    git = ["git", "-c", "safe.directory=" + str(ROOT), "-C", str(ROOT)]
    revision = subprocess.check_output([*git, "rev-parse", "HEAD"], text=True).strip()
    require(spec["sources"] and all(s["source_revision"] == revision and s["source_dirty"] is False
                                    for s in spec["sources"].values())
            and not subprocess.check_output([*git, "status", "--porcelain"]), "stale stream sources")
    binding = events._binding(spec, derive, lock, TOOLS)
    require(proof["binding"] == binding and proof["theorem"] == "events.checked_" + canonical_digest(binding)
            and proof["passed"] and proof["status"] == "conditional" and proof["progress"] == progress["fingerprint"]
            and progress["passed"] and set(spec["records"]) == set(NAMES),
            "missing stream events or progress evidence")
    return spec["records"], dict(events=transfer.certificate_digest(directory, proof, "events"),
                                 progress=transfer.certificate_digest(directory / "progress", progress, "transfer"))


def check_dynamic(directory, report, records):
    require(report["executable"] == "unproved" and report["open_obligations"].keys() == RUNTIME_OBLIGATIONS
            and report["placements"].keys() == records.keys() == NAMES.keys(),
            "missing event placements or runtime obligations")
    require((directory / "observations.txt").read_text().splitlines()
            == ["cancelled after dispatch", "success VOID", "error SERVER_ERROR"], "incomplete Session run")
    require((directory / "session.rs").read_bytes() == (ROOT / "contracts/session.rs").read_bytes(),
            "changed Session client")
    current = runtime_link.observe(directory, records)
    require(all(report[k] == v for k, v in current.items()), "changed runtime assumptions or inputs")


def check(output, verifier, streams):
    output.mkdir(parents=True)
    lock = verifier / "environment/toolchain.lock.json"
    records, dependencies = stream_inputs(streams, lock)
    folder = output / "dynamic"
    report = runtime_link.capture(folder, ROOT / "contracts/session.rs", ROOT / "build/stream-target", records)
    check_dynamic(folder, report, records)
    (output / "session.json").write_text(json.dumps(dict(report, upstream=dependencies), indent=2) + "\n")
    certificate = static(output / "static", lock)
    print(f"Checked _start and token bias through both kernels ({certificate}).")
    print(f"Session matched {len(records)} event symbols. Whole-program proof remains open.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--verifier", required=True, type=Path)
    parser.add_argument("--streams", required=True, type=Path)
    args = parser.parse_args()
    check(args.output.resolve(), args.verifier.resolve(), args.streams.resolve())
