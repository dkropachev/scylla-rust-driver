"""Check framing source correspondence and independent AnTT safety claims."""

import argparse
import json
from pathlib import Path
import re
import time

import cpp_contracts
from cpp_contracts.verification import ProofTools
from cpp_contracts.verification.check import invoke
from cpp_contracts.verification.temporal import ModelClaim, verify_safety_model

from async_paths import require

HERE = Path(__file__).resolve().parent
MODEL = HERE / "Frames.antt"
PREMISES = {
    "bytes": "Finite octets in order. read_exact and limited read_buf obey their bounds. A frame ends at its declared length.",
    "codec": "The peer uses the negotiated codec. The selected libraries return their specified bytes or an error.",
    "parser": "Prefix readers return the validated suffix. Each opcode parser and error conversion meets its contract.",
    "execution": "Ordinary Rust execution, finite calls, sufficient resources, no panic or abort.",
}
COUNTERS = {"bytes": "lying_peer", "codec": "wrong_codec", "parser": "lost_payload"}
# Mutate the indicated conclusion or remove a required hypothesis in just
# that theorem. An unrelated or syntactic rejection fails the control.
CLAIMS = {
    "fragmented": ("Every completed chunking preserves input order and the following bytes.",
                   "≡ (concatenate rs, tail)", "≡ (concatenate rs, end)"),
    "resources": ("The header and compressor scratch sizes fit a signed 32-bit allocation.",
                  "n ≤ 268435456", "n ≤ 2147483647"),
    "negotiation": ("Activate only the requested and offered algorithm.",
                    "negotiate c false ≡ plain", "negotiate c false ≡ c"),
    "plain_body": ("An unflagged body bypasses the codec even after negotiation.",
                   "f % 2 ≡ 0", "f % 2 ≡ 1"),
    "unnegotiated": ("Reject compressed input without a negotiated algorithm.",
                     "decode lib plain", "decode lib snap"),
    "oversize_output": ("Reject excess expansion independently of the wire length.",
                        "268435456 < n", "268435455 < n"),
    "mismatch": ("The declared decoded size must agree with actual output.",
                 "n ≡ false", "n ≡ true"),
    "lz4_body": ("Remove the LZ4 size prefix and return exactly the library output.",
                 "expand lib lz", "expand lib snap"),
    "snappy_body": ("Use the entire Snappy block including the library length prefix.",
                    "expand lib snap wire", "expand lib snap (drop 4 wire)"),
    "ordered": ("Trace, warnings and custom payload precede the message in that order.",
                "p.message op d", "p.message op c"),
    "no_extensions": ("Compression alone consumes no extension prefixes.",
                      "parse p 1", "parse p 3"),
    "failed_codec": ("A codec error never reaches any payload parser.",
                     "op invalid ≡ invalid", "op invalid ≡ output end"),
    "failed_prefix": ("The first prefix failure stops the pipeline.",
                      "p.uuid xs ≡ invalid", "p.uuid xs ≡ output xs"),
    "wrong_version": ("Discard frames of wrong direction or version.",
                      "eqb v 132 ≡ false", "eqb v 132 ≡ true"),
    "wrong_opcode": ("Discard unknown response opcodes.", "known op ≡ false", "known op ≡ true"),
    "opcode_table": ("Recognize all eight response opcodes.", "known 16", "known 15"),
    "oversize_wire": ("Reject an oversized header before body allocation.",
                      "268435456 < n", "268435455 < n"),
    "truncated": ("A body truncated at EOF cannot be accepted.", "length xs < n", "length xs ≤ n"),
    "complete": ("A complete body leaves the arbitrary next frame intact.",
                 "≡ frame f s op xs tail", "≡ frame f s op xs end"),
    "header": ("Recover flags, big-endian stream, opcode and body through the nine wire bytes.",
               "write 132 f s op", "write 132 f 0 op"),
    "accepted_frame": ("The specified parser receives exactly the decoded remainder. Preserve the full suffix.",
                       "p.message op payload", "p.message op wire"),
    "rejected_body": ("An isolated codec failure leaves the outer cursor unchanged.",
                      "response s op invalid tail", "response s op invalid wire"),
    "routing": ("Send a nonnegative stream to its slot before parsing.",
                "s < 32768", "s < 32769"),
    "event_error": ("Subscribed malformed events and unexpected responses are fatal.",
                    "12 true false ≡ fatal", "12 true false ≡ ignore"),
    "arbitrary_body": ("On any complete input the split has exact extent and recovers the input.",
                       "length (take n input) ≡ n", "length (take n input) ≡ suc n"),
    "short_lz": ("Reject an incomplete LZ4 prefix.", "length xs < 4", "length xs < 5"),
    "outbound": ("A request carries client direction, flags, stream, opcode and encoded byte count.",
                 "octet 4 (octet", "octet 132 (octet"),
}


def prove(root, context):
    code = MODEL.read_text()
    require(set(re.findall(r"^pub (\w+) :", code, re.M)) == CLAIMS.keys() | set(COUNTERS.values()),
            "untracked framing claims")
    tools = ProofTools(Path("/opt/rattle/rattle"), Path("/usr/local/bin/antt"),
                       Path("/usr/local/bin/antt-core"), Path("/usr/local/bin/bazel"), timeout=120)
    lock = Path(cpp_contracts.__file__).resolve().parents[1] / "environment/toolchain.lock.json"
    claims = [ModelClaim(name, law, PREMISES, COUNTERS if name == "accepted_frame" else {})
              for name, (law, _, _) in CLAIMS.items()]
    report = verify_safety_model(MODEL, claims, lock, root / "positive", tools, context=context)
    require(report["passed"], "framing kernel replay failed")
    cache = root / "negative/cache"
    cache.mkdir(parents=True)
    project = (root / "positive/antt-project.json").read_bytes()
    results = {}
    for name, (_, before, after) in CLAIMS.items():
        start = code.index(f"pub {name} :")
        end = code.index(f"\n{name} ", start)
        statement = code[start:end]
        require(statement.count(before) == 1, "ambiguous control for " + name)
        work = root / "negative" / name
        (work / "src").mkdir(parents=True)
        (work / "src/Lib.antt").write_text(code[:start] + statement.replace(before, after) + code[end:])
        (work / "antt-project.json").write_bytes(project)
        log = work / "antt.log"
        result = invoke([tools.antt, "check", "src"], work, log, timeout=tools.timeout,
                        environment={"ANTT_CACHE_DIR": str(cache)})
        diagnostic = rf"(TypeMismatch|BoundaryMismatch|NoProofFound|TacticRefused): in `{name}`:"
        require(result["status"] == "unproved" and result["exit_code"] and re.search(diagnostic, log.read_text()),
                f"expected rejection of {name}, see {log}")
        results[name] = result
    return results


def main():
    from frame_sources import correspondence

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("base", type=Path, help="check directory with ordinary compiler inventories")
    base = parser.parse_args().base.resolve()
    root = base / "frames"
    root.mkdir()
    start = time.monotonic()
    source = correspondence(base)
    (root / "source.json").write_text(json.dumps(source, indent=2) + "\n")
    print("Framing source checks and mutations passed", flush=True)
    controls = prove(root, [root / "source.json", Path(__file__), HERE / "frame_sources.py",
                            HERE / "reader_evidence.py", HERE / "request_evidence.py", HERE / "async_paths.py"])
    summary = {"revision": source["revision"], "model": "conditional", "temporal": "separate reader suite",
               "whole_driver": "unproved", "negatives": controls, "seconds": time.monotonic() - start}
    (root / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(f"Both kernels accepted {len(CLAIMS)} framing claims and {len(COUNTERS)} counterexamples. "
          "Every altered claim failed.")


if __name__ == "__main__":
    main()
