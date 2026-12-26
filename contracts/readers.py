"""Check the normal MIR paths connecting the CQL value and cursor routines."""

from collections import Counter

from cpp_contracts.shared.schema import canonical_digest

PREFIX = "scylla_cql_core::frame::types::"
RESULT = "std::result::Result"
BRANCH = "std::ops::Try::branch"
RESIDUAL = "std::ops::FromResidual::from_residual"


def constructor(kind, variant, *fields):
    return {"type": kind, "variant": variant, "fields": list(fields)}


def call(name, *args, constants=()):
    return {"crate": "core", "call": name, "args": list(args), "constants": list(constants)}


def path(events, value):
    return {"events": events, "return": value}


def propagate(events):
    branch = len(events) - 1
    failure = {"payload": branch, "variant": "Break"}
    return path(events + [{"match": branch, "variant": "Break"}, call(RESIDUAL, failure)], branch + 2)


def expected_paths(units):
    def local(name, *args, constants=()):
        receipt = units[name]["source_receipt"]
        return dict(call("frame::types::" + name, *args, constants=constants),
                    crate="scylla_cql_core", def_hash=receipt["def_hash"])

    chunk = [
        call("core::slice::<impl [T]>::split_first_chunk", "input", constants=("N",)),
        call("std::option::Option::<T>::ok_or", 0, constructor("std::io::ErrorKind", "UnexpectedEof")),
        call(BRANCH, 1),
    ]
    pair = {"payload": 2, "variant": "Continue"}
    success = chunk + [{"match": 2, "variant": "Continue"}, {"advance": {"tuple": pair, "index": 1}}]
    copy = {"copy": {"tuple": pair, "index": 0}}
    integer = [
        local("read_array", "cursor", constants=("4",)),
        call(RESULT + "::<T, E>::map", 0, {"crate": "core", "function": "core::num::<impl i32>::from_be_bytes"}),
    ]

    def ok(tag, *fields):
        return constructor(RESULT, "Ok", constructor("frame::types::RawValue", tag, *fields))

    header = [local("read_int", "cursor"), call(BRANCH, 0)]
    length = {"payload": 1, "variant": "Continue"}
    classify = header + [{"match": 1, "variant": "Continue"}, local("classify_length", length)]
    data = classify + [{"match": 3, "variant": "Bytes"},
                       local("read_raw_bytes", {"usize": length}, "cursor"), call(BRANCH, 5)]
    invalid = constructor("frame::frame_errors::LowLevelDeserializationError", "InvalidValueLength", length)
    return {
        "read_array": [path(success, constructor(RESULT, "Ok", copy)), propagate(chunk)],
        "read_int": [path(integer, 1)],
        "read_value": [
            propagate(header), propagate(data),
            path(data + [{"match": 6, "variant": "Continue"}], ok("Value", {"payload": 6, "variant": "Continue"})),
            path(classify + [{"match": 3, "variant": "Invalid"}], constructor(RESULT, "Err", invalid)),
            *(path(classify + [{"match": 3, "variant": tag}], ok(tag)) for tag in ("Null", "Unset")),
        ],
    }


def normalize(item):
    # Keep the full identities of local callees. Core paths are stable within the pinned compiler.
    events = [{k: v for k, v in event.items()
               if k != "source" and not (k == "def_hash" and event.get("crate") == "core")}
              for event in item["events"]]
    return path(events, item["return"])


def reader_paths(inventory):
    leaves = ("read_raw_bytes", "classify_length")
    units = {}
    for name in (*leaves, "read_array", "read_int", "read_value"):
        units[name], = [u for u in inventory["profiles"][0]["definitions"] if u["qualified_name"] == PREFIX + name]
    checks = {}
    checks["tags"] = units["classify_length"]["source_receipt"]["result_variants"] == [
        {"name": tag, "tag": i} for i, tag in enumerate(("Bytes", "Null", "Unset", "Invalid"))]
    checks["width"] = units["read_value"]["source_receipt"]["pointer_width"] >= 32
    for name, expected in expected_paths(units).items():
        actual = units[name]["source_receipt"]["reader_paths"] or []
        checks[name] = (Counter(canonical_digest(normalize(p)) for p in actual)
                        == Counter(map(canonical_digest, expected)))
    return {
        "scope": "normal MIR paths with core library calls left symbolic",
        "targets": {name: {"id": u["target_id"], "fingerprint": u["unit_fingerprint"]}
                    for name, u in units.items()},
        "checks": checks, "passed": all(checks.values()),
    }


def verify_readers(root, lock, output, tools):
    from cpp_contracts.verification.temporal import ModelClaim, verify_safety_model

    premises = {
        "slice": "A successful slice split yields two adjacent views of the original bytes.",
        "cursor": "A failed split does not advance. A successful split advances by its width.",
        "header": "A four-byte big-endian header gives the bit representation of an i32.",
        "tags": "The four ValueLength tags correspond to Bytes, Null, Unset and Invalid.",
        "vint": "The first byte, when present, determines how many extra bytes are needed.",
    }
    theorems = {
        "raw_short": "A failed payload split leaves the cursor unchanged.",
        "raw_success": "A successful split consumes exactly the requested length.",
        "raw_partition": "The suffix is the entry slice after the requested prefix.",
        "short_header": "A short value header fails without advancing.",
        "short_payload": "A truncated value consumes the header only.",
        "value": "A complete nonnegative length selects Value and consumes the header and payload.",
        "null_value": "Minus one selects Null and consumes four bytes.",
        "unset_value": "Minus two selects Unset and consumes four bytes.",
        "invalid": "Other negative lengths fail after the header.",
        "bounds": "Consumption cannot exceed the size of the entry slice.",
        "vint_short": "A truncated VInt suffix preserves the bytes after its header.",
        "vint_valid": "A complete VInt consumes the header and the declared extra bytes.",
        "prefix_byte": "A payload view starts exactly after the length header.",
        "trailing_byte": "The suffix after a value preserves each trailing byte.",
        "trailing_index": "Every valid index in the suffix lies within the original slice.",
        "vint_trailing": "The VInt remainder preserves each trailing byte.",
        "truncated_view": "All input after a truncated value's header is still available.",
    }
    return verify_safety_model(
        root / "contracts/Readers.antt", [ModelClaim(k, v, premises, {}) for k, v in theorems.items()],
        lock, output, tools, context=[__file__, root / "contracts/wire.py", root / "scylla-cql-core/src/frame/types.rs"],
    )
