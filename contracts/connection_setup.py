"""Check compiler-derived setup gates and replay independent safety and temporal models."""

import argparse
from hashlib import sha256
import json
from pathlib import Path
import re
import resource
import subprocess
import time

import cpp_contracts
from cpp_contracts.rust_frontend.interference import async_constructor
from cpp_contracts.rust_frontend.inventory import inventory_rust
from cpp_contracts.rust_frontend.refinement import rust_source
from cpp_contracts.verification import ProofTools
from cpp_contracts.verification.temporal import ModelClaim, ProgressClaim, verify_progress_model, verify_safety_model

from async_paths import require
from frame_sources import handshake, span
from setup_controls import mutation_checks
from setup_paths import NET, SSL, STEPS, SYNC, TLS, inspect

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
LOCK = Path(cpp_contracts.__file__).resolve().parents[1] / "environment/toolchain.lock.json"
FEATURES = ("openssl-010", "rustls-023")
TOOLS = ProofTools(Path("/opt/rattle/rattle"), Path("/usr/local/bin/antt"),
                   Path("/usr/local/bin/antt-core"), Path("/usr/local/bin/bazel"), timeout=120)

# The control for each assumption is a checked negative example. Mutations
# of extracted decisions are an independent test of the source adapter.
SAFETY = (
    ("only_passed", "A linear continuation succeeds exactly when every gate passes.",
     "poll", "Pending does not return success.", "early_ready"),
    ("continuations", "The observed MIR branches agree with the gate interpreter.",
     "residual", "A failed check takes its error continuation.", "ignored_failure"),
    ("all_rounds", "Every challenge in a finite exchange requires evaluation before success.",
     "callback", "A failed evaluation does not provide another token.", "skipped_challenge"),
    ("auth_required", "AUTHENTICATE needs an authenticator and a confirmed exchange.",
     "startup", "No provider can be skipped on AUTHENTICATE.", "missing_provider"),
    ("tls_required", "A selected backend and identity setup must succeed before handoff.",
     "peer", "The configured library enforces its verifier for the supplied IP.", "rejected_peer"),
    ("usable", "Only a fully admitted connection can become usable.",
     "publication", "The first router failure stays visible at the handoff check.", "late_failure"),
    ("before_handoff", "The control connection cannot skip registration.",
     "registration", "A control connection requires a READY reply to REGISTER.", "skipped_register"),
    ("cleanup", "Interruption releases the socket or requests abort and preserves the reason.",
     "owner", "Dropping the unique task handle requests abort.", "leaked"),
    ("redacted", "Provider text, warning text and peer detail do not affect authentication diagnostics.",
     "projection", "Only the public stage and class are emitted.", "exposed"),
)
TEMPORAL = (
    ProgressClaim("exchange", "A live finite dialogue eventually settles, possibly with an error.",
                  {"peer": "A live request receives a terminal or challenge response, or detected failure.",
                   "provider": "A live callback settles, or the router signals failure.",
                   "finite": "There are only finitely many challenges before a terminal observation."},
                  {"peer": "no_peer", "provider": "no_provider", "finite": "endless"}),
    ProgressClaim("released", "An interrupted router is eventually destroyed.",
                  {"drop": "The interrupted setup future is dropped.",
                   "service": "The aborted router gets executor service and its destructors terminate."},
                  {"drop": "retained", "service": "no_executor"}),
)


def materialize(rows):
    require(rows and any(loop for _, loop, _ in rows) and
            {end for _, _, end in rows} == {"paused", "completed", "rejected", "repeat"},
            "missing continuation class")
    body = "empty"
    for checks, looping, end in sorted(rows):
        sequence = "end"
        for check in reversed(checks):
            sequence = f"(gate {check} {sequence})"
        body = f"(path {sequence} {str(looping).lower()} {end}\n  {body})"
    template = (HERE / "Setup.antt").read_text()
    require(template.count("-- MIR ROWS") == 1, "missing source projection")
    return template.replace("-- MIR ROWS", "abbrev observed : Rows\nobserved = " + body)


def prove(root, rows):
    context = [root / "source.json", Path(__file__), HERE / "setup_paths.py", HERE / "setup_controls.py",
               HERE / "async_paths.py", HERE / "frame_sources.py", HERE / "Setup.antt"]
    model = root / "Setup.antt"
    model.write_text(materialize(rows))
    claims = tuple(ModelClaim(name, law, {premise: statement}, {premise: negative})
                   for name, law, premise, statement, negative in SAFETY)
    for name, source, suite, verify in (
        ("safety", model, claims, verify_safety_model),
        ("temporal", HERE / "SetupProgress.antt", TEMPORAL, verify_progress_model),
    ):
        wanted = {c.theorem for c in suite} | {n for c in suite for n in c.countermodels.values()}
        require(set(re.findall(r"^pub (\w+) :", source.read_text(), re.M)) == wanted, "untracked setup theorem")
        receipt = verify(source, suite, LOCK, root / name, TOOLS, context=context)
        require(receipt["passed"] and receipt["kernels"].keys() == wanted, "failed setup " + name)
        print(f"{name}: both kernels accepted {len(suite)} theorems and {len(wanted) - len(suite)} controls",
              flush=True)


# Guard reviewed source for opaque arguments, literals and external adapters.
# The semantic checks on paths and call operands run independently.
REVIEWED = {
    "<authentication::PlainTextAuthenticator as authentication::AuthenticatorProvider>::start_authentication_session":
        "62dafceebfdedb8c5bda364994d9a4992e2474dfe991b8ce69df879f1011f933",
    "network::connection::Connection::decode_response":
        "a3c809118ecfc74b3444bb989e170d367ca4977430ecc69dbe3812000297baf0",
    "network::connection::Connection::handle_event":
        "1617c49b3fa46167a3fbee2dbaf4146b7b53a20c4bad68e9b169b532061620aa",
    "network::connection::Connection::perform_authenticate":
        "0ad098fa5e99fa4358cce49cd22bcda9b929eba31dc8f64876720cbf6b55921b",
    "network::connection::Connection::set_features":
        "0b529a902740e2f318f9a2311326097ca291c97a79116cd48248e8387b7e851d",
    "network::connection::connect_with_source_ip_and_port":
        "708013b7fa907ea6dda93d770a1152043476dab2196ef19e28c2b263c2079857",
    "network::tls::TlsConfig::new_with_global_context":
        "1bfbb0b4c59a15676b00d6b31a52fa1cc7cb9cd1deafa342f5bca9f6d8eeddd2",
    "network::tls::TlsProvider::new_with_global_context":
        "2b9792f930269f2cfc306218c52c136bf5d68ee83e4f252faa75e3f4ac24599d",
    "network::connection::Connection::get_options":
        "30eaafccdf7f2c3485281486422ec9efdfe5b16c6a8cef00cef555d658788545",
    "network::connection::Connection::redacted_setup_error":
        "bfaef5bab3f23b96e2fb09cd7469f4f446a17fb9eecca62c69f7170e2d91f5f3",
    NET + "open_connection": "78e8c1aacd9b15a8389c7ebda8cce5d259eb8942165e20371dd9b6782b4818f4",
}
OPENSSL_CONTEXT = SSL + "OpenSsl010Config::new_ssl"
SESSION = "client::session::Session::connect"


def selection(inventory, revision, features):
    profile, = inventory["profiles"]
    config = profile["configuration"]
    require(inventory["source_revision"] == revision and inventory["source_dirty"] is False
            and profile["status"] == "extracted" and profile["id"] == "rust-dev" + ("-" + "+".join(features) if features else "")
            and config["package"] == "scylla" and set(config["features"]) == {"default", *features},
            "unexpected setup inventory revision or features")
    required = set(STEPS) | set(SYNC)
    reviewed = dict(REVIEWED)
    if "openssl-010" not in features:
        required.remove(SSL + "new_ssl")
    else:
        reviewed[OPENSSL_CONTEXT] = "f2cdf741a9028f79fff4c812db442d4307433d65e90e329c2b00cf844ca9f4a8"
    if not features:
        required.difference_update((TLS + "TlsConfig::new_tls", TLS + "TlsProvider::make_tls_config"))
    wanted = required | reviewed.keys() | {SESSION}
    sources, graphs = {}, {}
    for unit in profile["definitions"]:
        receipt = unit["source_receipt"]
        name = receipt["def_path"]
        if name not in wanted:
            continue
        require(name not in sources, "duplicate setup definition")
        sources[name] = rust_source(inventory, unit)
        data = span(unit["source"])
        digest = sha256(data).hexdigest()
        require(digest == sources[name]["source_sha256"] == reviewed.get(name, digest),
                "stale setup source " + name)
        if name == SESSION:
            body = " ".join(data.decode().split())
            require("let tls_provider = if let Some(tls_context) = config.tls_context {" in body and
                    "let provider = TlsProvider::new_with_global_context(tls_context); Some(provider) } else { None }" in body
                    and "timestamp_generator: config.timestamp_generator, tls_provider, authenticator: config.authenticator, "
                        "connect_timeout: config.connect_timeout, address_translator: config.address_translator," in body,
                    "wrong session configuration forwarding")
        if name in required:
            graphs[name] = async_constructor(receipt) if name in STEPS else receipt["effects"]
    require(sources.keys() == wanted and graphs.keys() == required, "missing setup methods " + str(wanted - sources.keys()))
    for name, graph in graphs.items():
        for block in graph["blocks"]:
            target = block.get("callee")
            if target in sources:
                require(block["def_hash"] == sources[target]["def_hash"], "wrong callee in " + name)
    return sources, graphs


def check(inventory, revision, features):
    sources, graphs = selection(inventory, revision, features)
    proof = {"bindings": sources, "paths": {}, "handshake": handshake(graphs[NET + "open_connection"]["blocks"])}
    rows = set()
    for name, graph in graphs.items():
        evidence, observed = inspect(name, graph, features)
        proof["paths"][name] = evidence
        rows.update(observed)
    if features == FEATURES:
        proof["negative"] = mutation_checks(graphs, features)
    return proof, rows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path, help="fresh proof directory")
    args = parser.parse_args()
    root = args.output.resolve()
    root.mkdir(parents=True)
    start = time.monotonic()

    def head():
        require(not subprocess.check_output(["git", "status", "--porcelain"], cwd=ROOT), "dirty driver")
        return subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()

    revision = head()
    profiles, rows = {}, set()
    for features in ((), FEATURES[:1], FEATURES[1:], FEATURES):
        name = ",".join(features) or "default"
        inventory = inventory_rust(ROOT / "Cargo.toml", package="scylla", features=features, target_dir=root / "target")
        profiles[name], observed = check(inventory, revision, features)
        del inventory
        rows.update(observed)
        print("Setup compiler paths checked:", name, flush=True)
    require(revision == head(), "driver changed during extraction")
    source = {"revision": revision, "profiles": profiles, "gate_sequences": sorted(rows),
              "source_correspondence": "selected normal MIR, resume and cancellation paths",
              "unproved": ["opaque provider implementations", "full Rust refinement", "executable preservation"],
              "unsupported": ["panic, abort, exhaustion", "other profiles and feature combinations"]}
    (root / "source.json").write_text(json.dumps(source, indent=2) + "\n")
    prove(root, rows)
    summary = {"revision": revision, "configurations": list(profiles), "safety": "conditional",
               "progress": "conditional", "whole_driver": "unproved", "seconds": time.monotonic() - start,
               "max_self_kib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
               "max_child_kib": resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss}
    (root / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")


if __name__ == "__main__":
    main()
