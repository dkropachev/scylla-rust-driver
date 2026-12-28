"""Join the ordinary MIR, proof build, and workspace call sites for each checked scalar."""

from dataclasses import asdict
from hashlib import sha256
import json

from cpp_contracts.rust_frontend.effects import at, result, trace_effects
from cpp_contracts.rust_frontend.refinement import rust_source
from cpp_contracts.shared.schema import canonical_digest

from async_paths import require
from public_api import ROOT, PROGRESS
from scalar_laws import LAWS, PUBLIC, check_contract, check_public
from scalars import SUITES

NAMES = {area: name for cases in SUITES.values() for area, name, _, _ in cases}
CONFIG = ("crate_name", "features", "target_triple", "mir_stage", "cfg", "overflow_checks",
          "debug_assertions", "pointer_width", "panic", "opt_level")
GET = "std::num::NonZero::<T>::get"
WRAP = "core::num::<impl u64>::wrapping_add"
LENGTH = "core::slice::<impl [T]>::len"
SPLIT = "core::slice::<impl [T]>::split_at"
OR = "std::sync::atomic::Atomic::<u64>::fetch_or"
AND = "std::sync::atomic::Atomic::<u64>::fetch_and"
PROVIDERS = {
    GET: "NonZeroU16::get returns the stored positive count.",
    WRAP: "u64::wrapping_add adds modulo 2^64.",
    LENGTH: "The shared byte slice keeps its length and contents for the duration of the borrow.",
    SPLIT: "An in-bounds split returns adjacent shared prefix and suffix views with the input lifetime.",
    OR: "One terminating Acquire fetch_or returns the previous word at its linearization point.",
    AND: "One terminating Release fetch_and returns the previous word at its linearization point.",
}
CALLS = {
    "token-bias": [WRAP],
    "token-shift": [NAMES["token-bias"], GET, NAMES["token-scale"]],
    "port-method": [GET, NAMES["source-port"]],
    "first-port": [NAMES["source-port"]],
    "raw-bytes": [LENGTH, LENGTH, SPLIT],
    "claim": [OR], "release": [AND],
}
ASSERTS = set("stream-id stream-mask launch-budget token-scale source-port first-port token-shift "
              "zigzag-encode zigzag-decode vint-width vint-mask".split())


def compiler_digest(invocation, path):
    # Decode the compiler's workspace tokens. In a /driver mount the
    # input name client/driver_config.rs may itself contain a token.
    matches = [digest for key, digest in invocation["inputs"].items()
               if key.startswith("<workspace>/") and key.replace("<workspace>", str(ROOT)) == str(ROOT / path)]
    require(len(matches) == 1, "missing or ambiguous scalar source " + path)
    return matches[0]


def cursor(source, invocation):
    """The scalar theorem gives success and length. Check both returned payloads and the only write."""
    count, buf = ("arg", 1), at(("arg", 2), "*")
    view = ("ref", at(buf, "*"))
    length = ("call", "core", LENGTH, view)
    guard = ("Lt", result(0), count)
    error = ("construct", "frame::frame_errors::LowLevelDeserializationError", "TooFewBytesReceived",
             count, result(2))
    prefix, suffix = (("ref", at(result(2), index, "*")) for index in (0, 1))
    expected = [
        (length, ("branch", guard, True), length,
         ("return", ("construct", "std::result::Result", "Err", error))),
        (length, ("branch", guard, False), ("call", "core", SPLIT, view, count),
         ("write", buf, suffix), ("return", ("construct", "std::result::Result", "Ok", prefix))),
    ]
    # MIR aggregate fields are positional. Pin the field order of the error variant.
    path = "scylla-cql-core/src/frame/frame_errors.rs"
    declaration = (ROOT / path).read_bytes()
    require(sha256(declaration).hexdigest() == compiler_digest(invocation, path)
            and declaration.count(b"TooFewBytesReceived { expected: usize, received: usize }") == 1,
            "different short-read error fields")
    paths = trace_effects(source["effects"])
    require(source["cursor_split"] and paths["status"] == "observed" and
            [p["events"] for p in paths["paths"]] == expected, "different cursor outcome or error-only call")
    return dict(success="Return the first count bytes and advance to the remaining suffix.",
                failure="Return TooFewBytesReceived with expected count and original length. Preserve the cursor.",
                lifetime="Both shared slices retain the original lifetime.", paths=paths["graph_fingerprint"])


def initial_state(driver):
    new, = [u for u in driver["profiles"][0]["definitions"]
            if u["qualified_name"] == NAMES["retry-limit"].rsplit("::", 1)[0] + "::new"]
    paths = trace_effects(new["source_receipt"]["effects"])
    require(paths["status"] == "observed" and [p["events"] for p in paths["paths"]] == [
        (("return", ("construct", "policies::retry::default::DefaultRetrySession",
                     "DefaultRetrySession", False, False, False)),)], "different initial retry state")
    return rust_source(driver, new)["body_sha256"]


def ordinary(inventory, invocation, row, binding):
    """The mutation cfg changes unit fingerprints. Keep the two original identities."""
    proof = binding["source_receipt"]
    unit, = [u for u in inventory["profiles"][0]["definitions"] if u["target_id"] == binding["target_id"]]
    origin = rust_source(inventory, unit)
    source = unit["source_receipt"]
    config = origin["profile"]
    selection = binding["profile_configuration"]
    changed = ["scylla_contract_mutations", None]
    require(config["profile_name"] == selection["profile_name"] == "dev"
            and changed in selection["cfg"] and changed not in config["cfg"]
            and all(config[k] == invocation[k] ==
                    ([v for v in selection[k] if v != changed] if k == "cfg" else selection[k]) for k in CONFIG),
            "different scalar configuration " + row["name"])
    start = unit["source"]["begin"]
    path = start["file"]
    full = (ROOT / path).read_bytes()
    text = full.replace(b"\r\n", b"\n")[start["offset"]:unit["source"]["end"]["offset"]]
    require(origin["source_dirty"] is False and origin["source_revision"] == binding["source_revision"]
            and start == row["source"]["begin"] and row["name"] == unit["qualified_name"] == binding["qualified_name"]
            and sha256(full).hexdigest() == compiler_digest(invocation, path)
            and sha256(text).hexdigest() == origin["source_sha256"]
            and all(unit["freshness"][k] == binding["freshness"][k] for k in
                    ("source_fingerprint", "ir_fingerprint", "contract_fingerprint"))
            and proof["rustc_args_sha256"] == selection["rustc_args_sha256"]
            and source["rustc_args_sha256"] == config["rustc_args_sha256"]
            and all(source[k] == proof[k] for k in source.keys() | proof.keys()
                    if k not in ("rustc_args_sha256", "expanded_calls")), "different scalar MIR " + row["name"])
    return unit


def check_calls(area, row, source):
    """Graph uses are deduplicated. Boundary calls still include both slice lengths."""
    sites = row["boundaries"]["calls"]
    require([c["name"] for c in sites] == CALLS.get(area, []), "different MIR calls " + area)
    require(not row["async"] and not row["unsafe"] and not row["ffi"] and not row["foreign"]
            and not row["boundaries"]["unsafe_blocks"] and not row["boundaries"]["raw_uses"]
            and all(c["abi"] == "Rust" and not c["unsafe"] and not c["foreign"] and not c["ffi"]
                    and c["crate"] == ("core" if c["name"] in PROVIDERS else "scylla") for c in sites),
            "unexpected scalar boundary " + area)
    uses = {(kind, c["name"], c["target"]) for c in sites for kind in ("call", "function-item")}
    if area in ASSERTS:
        uses.add(("assert", "panic runtime", None))
    if area == "stream-id":
        bits, = [u for u in row["uses"] if u["kind"] == "constant"]
        uses.add(("constant", "scylla::network::connection::stream_slots::BLOCK_BITS", bits["target"]))
    require(len(uses) == len(row["uses"]) and uses == {(u["kind"], u["detail"], u["target"]) for u in row["uses"]},
            "different scalar dependencies " + area)
    if area == "raw-bytes":
        effects = source["effects"]["blocks"]
        require(all(c["source"] == effects[c["block"]]["source"] and c["target"] == effects[c["block"]]["def_hash"]
                    for c in sites), "different slice call sites")
    if area in {"claim", "release"}:
        event = source["atomic_event"]
        site, = sites
        require(event["source"] == site["source"] and event["def_hash"] == site["target"]
                and site["name"].endswith("::" + event["operation"]) and event["ordering"] == LAWS[area].ordering,
                "different atomic event")
    return sites


def check_expansions(row, binding, ordinary_unit, results, units, scope):
    """The frontend substitutes actual arguments and guards every return by the callee requirements."""
    sites = [c for c in row["boundaries"]["calls"] if c["name"] not in PROVIDERS]
    calls = binding["source_receipt"].get("expanded_calls", [])
    plain = ordinary_unit["source_receipt"].get("expanded_calls", [])
    proofs = binding.get("callee_proofs", {})
    require(len(sites) == len(calls) == len(plain) == len(ordinary_unit["dependencies"])
            and {c["target_id"] for c in calls} == proofs.keys(), "missing callee proof " + row["name"])
    used = {}
    for site, call, original in zip(sites, calls, plain, strict=True):
        key = site["target"]
        require(key in results, "missing scalar callee " + site["name"])
        result = results[key]
        target = result["binding"]
        leaf = units[key]
        proof = proofs[call["target_id"]]
        require(site["name"] == target["qualified_name"] and site["source"] == call["source"]
                and call["target_id"] == target["target_id"] == leaf["target_id"]
                and call["contract_fingerprint"] == target["contract"]["contract_fingerprint"]
                and call["unit_fingerprint"] == target["unit_fingerprint"]
                and original == {**call, "unit_fingerprint": leaf["unit_fingerprint"]}
                and proof == dict(unit_fingerprint=target["unit_fingerprint"],
                                  contract_fingerprint=call["contract_fingerprint"],
                                  binding_fingerprint=target["fingerprint"], proof_scope=scope,
                                  evidence_stages=result["evidence_stages"]),
                "different callee or arguments " + site["name"])
        used[key] = dict(digest=canonical_digest(result), arguments=call["arguments"], source=site["source"],
                         requires=target["contract"]["raw_clauses"]["requires"])
    return used


def complete(base, driver, profile, specs, results, evidence, scope):
    """Refine each annotated operation under a named source contract. Never promote an emitted copy."""
    core = json.loads((base / "inventory/scylla-cql-core/inventory.json").read_text())
    inventories = {"scylla": driver, "scylla-cql-core": core}
    rows = profile["definitions"]
    keys = {rows[key]["name"]: key for key in results}
    require(len(keys) == len(results) and keys.keys() == {NAMES[a] for a in LAWS},
            "different production scalar selection")
    units = {}
    for key, result in results.items():
        row, binding = rows[key], result["binding"]
        units[key] = ordinary(inventories[binding["source_receipt"]["package"]],
                              profile["invocations"][row["unit"]], row, binding)
    for area, law in LAWS.items():
        key = keys[NAMES[area]]
        row, binding = rows[key], results[key]["binding"]
        source = binding["source_receipt"]
        check_contract(area, source, binding["contract"])
        calls = check_calls(area, row, source)
        callees = check_expansions(row, binding, units[key], results, units, scope)
        premises = dict(local=PROGRESS["local"])
        premises.update({c["name"]: PROVIDERS[c["name"]] for c in calls if c["name"] in PROVIDERS})
        for target in callees:
            for call in rows[target]["boundaries"]["calls"]:
                premises[call["name"]] = PROVIDERS[call["name"]]
        if area == "stream-id":
            premises["BLOCK_BITS"] = "Use rustc's evaluated 64-bit block width."
        claim, = evidence[key]
        statement = dict(name=row["name"], signature=row["signature"], **asdict(law),
                         panics="forbidden", progress_if=["local"], premises=premises,
                         projections=source["parameter_projections"], variants=source["result_variants"])
        if area == "raw-bytes":
            statement.update(cursor(source, profile["invocations"][row["unit"]]))
        if area == "reset":
            claim["initial_state"] = initial_state(driver)
        require((area in PUBLIC) == (key in specs["roots"]), "different operation visibility " + area)
        if area in PUBLIC:
            check_public(area, specs["roots"][key])
            specification = specs["roots"][key]
        else:
            specification = statement
        claim.update(operation=statement, covers=canonical_digest(specification), source_outcome="conditional",
                     assumptions=list(premises), definition=canonical_digest(row), callees=callees,
                     ordinary=units[key]["unit_fingerprint"], compiler=source["def_hash"],
                     source=binding["freshness"]["source_fingerprint"],
                     mir_body=binding["freshness"]["ir_fingerprint"], calls=calls)
    return units
