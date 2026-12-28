"""Bind production scalar obligations and mutations to compiled definitions."""

import argparse
import os
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SUITES = {
    "scalars": (
        ("token-bias", "scylla::routing::sharding::bias_token", "wrong_bias", [0]),
        ("timeout-floor", "scylla::client::driver_config::positive_timeout", "missing_floor", [0]),
    ),
    "vint": (
        ("vint-width", "scylla_cql_core::frame::types::vint_width", "wrong_width", [0]),
        ("vint-mask", "scylla_cql_core::frame::types::vint_flags", "wrong_mask", [0]),
    ),
    "vint-words": (
        ("pack", "scylla_cql_core::frame::types::vint_pack", "lost_flags", [128, 32768]),
        ("payload", "scylla_cql_core::frame::types::vint_payload", "kept_flags", [32896, 32768]),
        ("word-round-trip", "scylla_cql_core::frame::types::vint_word_round_trip", "lost_payload_bit", [129, 32768]),
    ),
    "cursor": (
        ("value-length", "scylla_cql_core::frame::types::classify_length", "malformed_length", [-3]),
        ("raw-bytes", "scylla_cql_core::frame::types::read_raw_bytes", "missing_consume", [1, 2]),
    ),
    "zigzag": (
        ("zigzag-encode", "scylla_cql_core::frame::types::zig_zag_encode", "wrong_encode", [-(1 << 63)]),
        ("zigzag-decode", "scylla_cql_core::frame::types::zig_zag_decode", "wrong_decode", [1]),
    ),
    "roundtrip": (
        ("decode-encode", "scylla_cql_core::frame::types::zig_zag_round_trip", "wrong_round_trip", [0]),
        ("encode-decode", "scylla_cql_core::frame::types::zig_zag_reverse", "wrong_reverse", [0]),
    ),
    "consistency": (
        ("serial", "scylla_cql_core::frame::types::Consistency::is_serial", "missing_local_serial", [9]),
    ),
    "speculation": (
        ("launch-budget", "scylla::policies::speculative_execution::reserve_retry", "free_retry", [1]),
    ),
    "retry": (
        ("reset", "scylla::<policies::retry::default::DefaultRetrySession as policies::retry::retry_policy::RetrySession>::reset",
         "partial_reset", [False, False, True]),
        ("retry-limit", "scylla::policies::retry::default::DefaultRetrySession::take_retry", "second_retry", [True, False, False, False, 2]),
        ("read-eligibility", "scylla::policies::retry::default::retry_read", "missing_reply", [2, 2, False]),
        ("write-eligibility", "scylla::policies::retry::default::retry_write", "missing_idempotency", [False, True]),
    ),
    "downgrade": (
        ("insufficient", "scylla::policies::retry::downgrading_consistency::insufficient", "enough_is_short", [2, 2]),
        ("acknowledged", "scylla::policies::retry::downgrading_consistency::acknowledged", "ignore_zero", [0]),
        ("reduction", "scylla::policies::retry::downgrading_consistency::reduction", "forget_each_quorum", [0, True]),
    ),
    "stream-ids": (
        ("stream-id", "scylla::network::connection::stream_slots::stream_id", "overlapping_blocks", [1, 0]),
        ("stream-mask", "scylla::network::connection::stream_slots::stream_mask", "wrong_stream_mask", [0]),
    ),
    "streams": (
        ("orphan", "scylla::network::connection::stream_slots::needs_orphan_tracking", "premature_release", [1]),
        ("claim", "scylla::network::connection::stream_slots::claim_bit", "relaxed_claim", [0, 1]),
        ("unique-winner", "scylla::network::connection::stream_slots::won_claim", "duplicate_claim", [1, 1]),
        ("release", "scylla::network::connection::stream_slots::clear_bit", "wrong_clear", [1, (1 << 64) - 2]),
    ),
    "ranges": (
        ("port-method", "scylla::routing::sharding::Sharder::shard_of_source_port", "wrong_source_port", [2, 0, 1]),
        ("token-shift", "scylla::routing::sharding::Sharder::shard_of", "wrong_shift", [1, 63, 0]),
        ("first-port", "scylla::routing::sharding::first_candidate", "wrong_candidate", [1024, 0, 2]),
        ("range-end", "scylla::routing::sharding::within_range", "wrong_range", [65536, 65535]),
    ),
    "routing": (
        ("source-port", "scylla::routing::sharding::route_port", "wrong_port", [1, 2]),
        ("token-scale", "scylla::routing::sharding::scale_token", "wrong_scale", [1 << 63, 1]),
    ),
}


# Additional faults exercise exactly the same positive obligation.
EXTRA_MUTATIONS = {
    "raw-bytes": (("reject_exact_length", [1, 1]),),
    "value-length": (("swapped_sentinels", [-1]),),
    "token-scale": (("narrow_product", [1 << 63, 2]),),
    "retry-limit": (
        ("wrong_flag", [False, False, False, False, 3]),
        ("missing_serial_guard", [False, False, False, True, 1]),
    ),
}


# Composition theorems live alongside the negative fixtures and have no
# counterpart in an ordinary driver build.
COMPOSITION = {"scylla_cql_core::frame::types::" + name for name in
               ("zig_zag_reverse", "zig_zag_round_trip", "vint_word_round_trip")}


def case_role(function, witness):
    if witness is not None:
        return "mutation"
    return "composition" if function in COMPOSITION else "production"


def targets(suite):
    """Yield the source plan before looking up compiler-generated identities."""
    for area, production, mutation, witness in SUITES[suite]:
        yield area, area, production, None
        crate = production.split("::", 1)[0]
        if area in ("reset", "retry-limit"):
            mutation_module = "scylla::policies::retry::default::DefaultRetrySession"
        elif suite in ("roundtrip", "consistency", "downgrade") or area in ("orphan", "value-length", "port-method", "token-shift", "word-round-trip"):
            mutation_module = production.rsplit("::", 1)[0]
        else:
            mutation_module = crate + "::contract_mutations"
        for name, example in ((mutation, witness), *EXTRA_MUTATIONS.get(area, ())):
            yield area, name, mutation_module + "::" + name, example


def plan(bundle, suite):
    from cpp_contracts.suites import Case, Suite

    profile = bundle["profiles"][0]
    cases = []
    witnesses = {}
    contracts = {}
    for area, name, function, example in targets(suite):
        unit, = [u for u in profile["units"] if u["qualified_name"] == function]
        fingerprint = unit["contract"]["contract_fingerprint"]
        if example is None:
            contracts[area] = fingerprint
        else:
            if contracts[area] != fingerprint:
                raise ValueError(f"{name} must exercise the production contract")
            witnesses[unit["target_id"]] = example
        expected = "proved" if example is None else "violated"
        cases.append(Case(name, unit["target_id"], profile["id"], (area,), expected))
    return Suite("driver-" + suite, tuple(contracts), tuple(cases), require_negative_per_area=True), witnesses


def main():
    from cpp_contracts.rust_frontend import extract_rust_shared_input
    from cpp_contracts.suites.rust import run_rust_suite
    from cpp_contracts.verification import ProofTools

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path, help="fresh directory under the driver build/ directory")
    parser.add_argument("--verifier", type=Path, required=True)
    parser.add_argument("--suite", choices=SUITES, default="scalars")
    args = parser.parse_args()
    verifier = args.verifier.resolve()
    os.environ["RUSTFLAGS"] = "--cfg scylla_contract_mutations"
    package = SUITES[args.suite][0][1].split("::", 1)[0].replace("_", "-")
    selection = dict(package=package, profile="dev", declared_profiles=("rust-release",),
                     target_dir=ROOT / "build/proof-target",
                     driver_binary=verifier / "rust/driver/target/debug/cpp-contracts-rustc-driver")
    manifest = ROOT / "Cargo.toml"
    suite, witnesses = plan(extract_rust_shared_input(manifest, **selection), args.suite)
    tools = ProofTools(Path("/opt/rattle/rattle"), Path("/usr/local/bin/antt"),
                       Path("/usr/local/bin/antt-core"), Path("/usr/local/bin/bazel"))
    report = run_rust_suite(suite, manifest, verifier / "environment/toolchain.lock.json",
                            args.output, tools, counterexamples=witnesses, **selection)
    for case in report["cases"]:
        print(case["name"], case["outcome"], case["reason"] or "")
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
