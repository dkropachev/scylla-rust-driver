"""Bind the byte model to ordinary promoted MIR, independently of kernel checks."""

from copy import deepcopy
from hashlib import sha256
import json
import subprocess

from cpp_contracts.rust_frontend.effects import at, trace_effects
from cpp_contracts.rust_frontend.interference import async_constructor
from cpp_contracts.rust_frontend.refinement import rust_source
from cpp_contracts.shared.schema import canonical_digest

from async_paths import Path, RESULT, require
from cancellation_refinement import _inspect
from reader_evidence import reader_paths, check_frame
from request_evidence import ROOT, selected, wire_binding

A, B, C, D = (("arg", i) for i in range(1, 5))
LIMIT = ("usize", 268435456)
BODY_ERROR = "scylla_cql_core::frame::frame_errors::FrameBodyExtensionsParseError"
REQUEST_ERROR = "scylla_cql_core::frame::frame_errors::CqlRequestSerializationError"
CONNECTION = "network::connection::Connection::"
OPCODE = "<frame::response::ResponseOpcode as std::convert::TryFrom<u8>>::try_from"
OPCODES = {0: "Error", 2: "Ready", 3: "Authenticate", 6: "Supported", 8: "Result", 12: "Event",
           14: "AuthChallenge", 16: "AuthSuccess"}
NONE = ("construct", "std::option::Option", "None")
MAP = "result::Result::<T, E>::map_err"
VEC = "std::vec::Vec::<T, A>::"
SNAP = "snap::raw::"
SLICE = "core::slice::<impl [T]>::"


def ref(value, *fields):
    return ("ref", at(value, *fields) if fields else value)


def ok(p, value):
    p.finish(("return", ("construct", RESULT, "Ok", value)))


def error(p, kind, variant, *args):
    p.finish(("return", ("construct", RESULT, "Err", ("construct", kind, variant, *args))))


def opcode(p):
    unknown = ("otherwise", "u8", tuple(OPCODES))
    case = p.branch(A, unknown, *(("u8", i) for i in OPCODES))
    if case == unknown:
        err = p.call("scylla_cql_core", "scylla_cql_core::frame::TryFromPrimitiveError::<T>::new",
                     "string-literal", A)
        p.finish(("return", ("construct", RESULT, "Err", err)))
    else:
        ok(p, ("construct", "frame::response::ResponseOpcode", OPCODES[case[1]]))
    return str(case)


def decompress(p):
    # trace_effects enumerates both alternatives on the second switch.
    # Both operands must be the original immutable codec argument. Only
    # equal tags are feasible, but check the decoder on every arm.
    def closure(i):
        return ("closure", f"frame::decompress::{{closure#{i}}}")

    first = p.branch(B, "Lz4", "Snappy")
    wire = ref(A, "*")
    if first == "Lz4":
        parts = p.call("core", SLICE + "split_first_chunk", wire)
        split = p.propagate(p.core("option::Option::<T>::ok_or_else", parts, closure(0)))
        if split is None:
            return "short"
        n = p.call("core", "core::num::<impl u32>::from_be_bytes", at(split, 0, "*"))
        size = ("cast", "u32 as usize", "usize", n)
        wire = ref(split, 1, "*")
    else:
        length = p.call("snap", SNAP + "decompress_len", wire)
        size = p.propagate(p.core(MAP, length, closure(1)))
        if size is None:
            return "bad-snappy-prefix"
    if p.branch(("Gt", size, LIMIT), True, False):
        error(p, BODY_ERROR, "BodyTooLarge", size)
        return first + "-oversize"
    body = p.call("alloc", "std::vec::from_elem", ("u8", 0), size)
    second = p.branch(B, "Lz4", "Snappy")
    if second == "Snappy":
        decoder = p.call("snap", SNAP + "Decoder::new")
    dest = ("mut", at(p.core("ops::DerefMut::deref_mut", ("mut", body)), "*"))
    if second == "Snappy":
        decoded = p.call("snap", SNAP + "Decoder::decompress", ("mut", decoder), wire, dest)
    else:
        decoded = p.call("lz4_flex", "lz4_flex::decompress_into", wire, dest)
    actual = p.propagate(p.core(MAP, decoded, closure(3 if second == "Snappy" else 2)))
    route = first + "-" + second
    if actual is None:
        return route + "-error"
    if p.branch(("Ne", actual, size), True, False):
        error(p, BODY_ERROR, "DecompressedLengthMismatch", size, actual)
        return route + "-mismatch"
    ok(p, body)
    return route + "-exact"


def extensions(p):
    def flag(mask):
        return p.branch(("Ne", ("BitAnd", A, ("u8", mask)), ("u8", 0)), True, False)

    body, flags = C, 0
    if flag(1):
        flags = 1
        if p.branch(B, "Some", "None") == "None":
            error(p, BODY_ERROR, "NoCompressionNegotiated")
            return "unnegotiated"
        wire = ref(p.core("ops::Deref::deref", ref(C)), "*")
        payload = p.propagate(p.call("scylla_cql", "frame::decompress", wire, at(B, "Some", 0)))
        if payload is None:
            return "failed-codec"
        body = p.core("convert::Into::into", payload)
    fields = []
    for mask, parser, variant in ((2, "frame::types::read_uuid", "TraceIdParse"),
                                  (8, "scylla_cql_core::frame::types::read_string_list", "WarningsListParse"),
                                  (4, "frame::types::read_bytes_map", "CustomPayloadMapParse")):
        if not flag(mask):
            fields.append(p.call("alloc", "std::vec::Vec::<T>::new") if mask == 8 else NONE)
            continue
        flags |= mask
        r = p.call("scylla_cql", "frame::types::parse_prefix", ("mut", body), ("function", parser))
        value = p.propagate(p.core(MAP, r, ("function", BODY_ERROR + "::" + variant)))
        if value is None:
            return variant + str(flags)
        fields.append(value if mask == 8 else ("construct", "std::option::Option", "Some", value))
    ok(p, ("construct", "frame::ResponseBodyWithExtensions", "ResponseBodyWithExtensions", *fields, body))
    return "payload-" + str(flags)


def deserialize(p):
    view = ("mut", ref(p.core("ops::Deref::deref", ref(C)), "*"))
    tag = p.branch(B, *OPCODES.values())
    args = ()
    if tag != "Ready":
        if tag == "Result":
            parsed = p.call("scylla_cql", "frame::response::result::Result::deserialize", C, D, ref(A, "*"))
        elif tag == "Error":
            parsed = p.call("scylla_cql_core", "scylla_cql_core::frame::response::error::Error::deserialize",
                            ref(A, "*"), view)
        else:
            module = {"Supported": "supported", "Event": "event"}.get(tag, "authenticate")
            parsed = p.call("scylla_cql", f"frame::response::{module}::{tag}::deserialize", view)
        value = p.propagate(parsed)
        if value is None:
            return tag + "-error"
        args = (value,)
    ok(p, ("construct", "frame::response::Response", tag, *args))
    return tag


def compression(p):
    handle = p.core("ops::Deref::deref", ref(A, "*", ".router_handle"))
    cell = p.call("std", "std::sync::OnceLock::<T>::get", ref(handle, "*", ".compression"))
    return p.core("option::Option::<&T>::copied", cell)


def parse_task(p):
    parsed = p.call("scylla", CONNECTION + "parse_response", B, compression(p),
                    ref(A, "*", ".features", ".protocol_features"), C)
    value = p.propagate(parsed)
    if value is None:
        return "error"
    ok(p, value)
    return "response"


def serialize(p):
    enabled = p.branch(C, True, False)
    request = p.call("scylla_cql", "scylla_cql::frame::SerializedRequest::make", ref(B, "*"),
                     compression(p) if enabled else NONE, D)
    p.finish(("return", request))
    return "negotiated" if enabled else "plain"


def request_size(p):
    if p.branch(("Gt", A, LIMIT), True, False):
        error(p, REQUEST_ERROR, "BodyTooLarge", A)
        return "oversize"
    ok(p, ("cast", "usize as u32", "u32", A))
    return "bounded"


def to_bytes(p):
    method = "frame::request::SerializableRequest::"
    hint = p.call("scylla_cql", method + "serialized_size_hint", ref(A, "*"))
    if p.propagate(p.call("scylla_cql", "frame::request_size", at(hint, 0))) is None:
        return "oversized-hint"
    vec = p.call("alloc", "std::vec::Vec::<T>::with_capacity", at(hint, 0))
    if p.propagate(p.call("scylla_cql", method + "serialize", ref(A, "*"), ("mut", vec))) is None:
        return "serializer-error"
    size = p.call("alloc", VEC + "len", ref(vec))
    if p.propagate(p.call("scylla_cql", "frame::request_size", size)) is None:
        return "oversized-result"
    ok(p, p.core("convert::Into::into", vec))
    return "bytes"


def add(p, left, right):
    sum_ = ("AddWithOverflow", left, right)
    require(p.next()[1] == ("assert", at(sum_, 1), False), "unchecked buffer addition")
    return at(sum_, 0)


def compress(p):
    wire, dest = ref(A, "*"), ("mut", at(C, "*"))
    n = p.call("core", SLICE + "len", wire)
    checked = p.propagate(p.call("scylla_cql", "frame::request_size", n))
    if checked is None:
        return "excess-input"
    codec = p.branch(B, "Lz4", "Snappy")
    if codec == "Lz4":
        encoded = p.call("lz4_flex", "lz4_flex::compress", wire)
        total = add(p, p.core("mem::size_of"), p.call("alloc", VEC + "len", ref(encoded)))
        if p.propagate(p.call("scylla_cql", "frame::request_size", total)) is None:
            return "excess-lz4"
        if p.propagate(p.call("alloc", VEC + "try_reserve_exact", dest, total)) is None:
            return "lz4-capacity"
        p.call("bytes", "bytes::BufMut::put_u32", dest, checked)
        view = p.core("ops::Index::index", ref(encoded), ("construct", "std::ops::RangeFull", "RangeFull"))
        p.call("alloc", VEC + "extend_from_slice", dest, ref(view, "*"))
    else:
        old = p.call("alloc", VEC + "len", ref(C, "*"))
        capacity = p.call("snap", SNAP + "max_compress_len", p.call("core", SLICE + "len", wire))
        if p.propagate(p.call("alloc", VEC + "try_reserve_exact", dest, capacity)) is None:
            return "snap-capacity"
        p.call("alloc", VEC + "resize", dest, add(p, old, capacity), ("u8", 0))
        encoder = p.call("snap", SNAP + "Encoder::new")
        view = p.core("ops::IndexMut::index_mut", dest, ("construct", "std::ops::RangeFrom", "RangeFrom", old))
        encoded = p.call("snap", SNAP + "Encoder::compress", ("mut", encoder), wire, ("mut", at(view, "*")))
        size = p.propagate(p.core(MAP, encoded, ("closure", "frame::compress_append::{closure#0}")))
        if size is None:
            return "snap-error"
        if p.branch(("Gt", size, LIMIT), True, False):
            p.call("alloc", VEC + "truncate", dest, old)
            error(p, REQUEST_ERROR, "BodyTooLarge", size)
            return "excess-snap"
        p.call("alloc", VEC + "truncate", dest, add(p, old, size))
    ok(p, ("tuple",))
    return codec


PATHS = {
    OPCODE: (opcode, 9),
    "frame::request_size": (request_size, 2),
    "frame::request::SerializableRequest::to_bytes": (to_bytes, 4),
    "frame::compress_append": (compress, 8),
    "frame::decompress": (decompress, 16),
    "frame::parse_response_body_extensions": (extensions, 32),
    "frame::response::Response::deserialize": (deserialize, 15),
    CONNECTION + "parse_task_response": (parse_task, 2),
    CONNECTION + "serialize_request": (serialize, 2),
}


def inspect_paths(name, graph):
    check, count = PATHS[name]
    trace = trace_effects(graph)
    require(trace["status"] == "observed" and len(trace["paths"]) == count, "missing paths at " + name)
    routes = []
    for raw in trace["paths"]:
        require(raw["returned"], "no return for " + name)
        p = Path(raw)
        # Ignore only destruction of temporary local buffers and errors.
        # Preserve original event indices to check the same values throughout.
        p.events = [(i, e) for i, e in p.events if e[0] != "drop"]
        routes.append(check(p))
    require(len(set(routes)) == count, "duplicated route at " + name)
    if name == "frame::decompress":
        for i, closure in enumerate(graph["closures"]):
            trace_error = trace_effects(closure["effects"])
            path, = trace_error["paths"]
            expected = "SnapDecompressError" if i % 2 else "Lz4DecompressError"
            require(trace_error["status"] == "observed" and closure["def_path"] == f"{name}::{{closure#{i}}}"
                    and path["events"][-1][1][:3] == ("construct", BODY_ERROR, expected),
                    "wrong decoder error mapping")
        require(len(graph["closures"]) == 4, "missing error mapping")
    return {"routes": routes, "trace": canonical_digest(trace)}

# Debug assertions, cursor callbacks, logging and captured closures are
# opaque in some effects receipts. Pin the reviewed Rust spans as well as
# checking selected calls and operands. Hashes detect changes only.
REVIEWED = {
    CONNECTION + "get_options": "30eaafccdf7f2c3485281486422ec9efdfe5b16c6a8cef00cef555d658788545",
    CONNECTION + "parse_response": "6c190d01bf05137f028f22081c067cb4e4b2800c5ba54c6a799956905c488da2",
    CONNECTION + "decode_response": "a3c809118ecfc74b3444bb989e170d367ca4977430ecc69dbe3812000297baf0",
    CONNECTION + "startup": "8952266e9bfcb92e51e43a2f8e9c407f17239198f0152afe45cb5d5b05694402",
    "network::connection::open_connection": "78e8c1aacd9b15a8389c7ebda8cce5d259eb8942165e20371dd9b6782b4818f4",
    "frame::SerializedRequest::make": "b3a551fe39cb7f8596cde94d80220f9d7c5d8b6ebd20886e3f84ad6477c51ef7",
    "frame::compress_append": "fc11117f6195b002435ee0308a2fbd2c612bb7a431b60b53297b29f380509c6c",
    "frame::decompress": "6795ec0528e75d92e0717b4f26e235f9bb8cddced428a17ba3014b54ae9b8a6f",
    "frame::types::parse_prefix": "912ba16822218456481c290361335373de4f70b4b11164bce975a988c26d0cd6",
    "frame::types::read_bytes_map": "1125916d028ef77b46408e23f482989dbba7629a344c7262fab7643e5c035acb",
    "frame::types::read_uuid": "e04c7ecc52f6d4328b0ef1c76a680c941008c3f69b3b25f3df3fe0ff7b3d8c61",
    "frame::Compression::as_str": "1426c7023a6a28f0a3823401660e228c058d75662e282bc11036b8c245311c6d",
    "frame::types::read_string_list": "5a82111fa192b2f003df3e1d8967e61eefdc7677708afbc7cc51f9b19b354f47",
}


def span(source):
    begin, end = source["begin"], source["end"]
    require(begin["file"] == end["file"], "unexpected multi-file span")
    data = (ROOT / begin["file"]).read_bytes().replace(b"\r\n", b"\n")
    return data[begin["offset"]:end["offset"]]


def bridge(units):
    for name, expected in (
        (CONNECTION + "decode_response", ["frame::parse_response_body_extensions",
                                        "frame::response::Response::deserialize"]),
        ("frame::types::parse_prefix", ["FnOnce::call_once", "Bytes::len", "Buf::advance"]),
        ("frame::SerializedRequest::make", ["SerializableRequest::to_bytes", "frame::compress_append",
                                           "frame::request_size", "SerializableRequest::serialize",
                                           "u32>::to_be_bytes", "[T]>::copy_from_slice"]),
    ):
        calls = [d["qualified_name"] for d in units[name]["dependencies"]]
        require(all(sum(call.endswith(target) for call in calls) == 1 for target in expected),
                "missing bridge calls at " + name)
    for parent, child, count in (
        ("frame::parse_response_body_extensions", "frame::decompress", 1),
        ("frame::parse_response_body_extensions", "frame::types::parse_prefix", 3),
        ("frame::request::SerializableRequest::to_bytes", "frame::request_size", 2),
        ("frame::compress_append", "frame::request_size", 2),
        (CONNECTION + "parse_task_response", CONNECTION + "parse_response", 1),
        (CONNECTION + "parse_response", CONNECTION + "decode_response", 1),
    ):
        blocks = units[parent]["source_receipt"]["effects"]["blocks"]
        targets = [b["def_hash"] for b in blocks if b.get("callee") == child]
        require(targets == [units[child]["source_receipt"]["def_hash"]] * count, "unbound " + child)


def handshake(blocks):
    def call(suffix):
        b, = [b for b in blocks if b.get("callee", "").endswith(suffix)]
        return b

    def following(b):
        return blocks[b["normal"]]

    def value(b, operand):
        local = operand["move"]
        v, = [s["value"] for s in b["facts"]["assignments"] if s.get("dest") == local]
        return v

    def reaches(start, target):
        todo, seen = [start], set()
        while todo:
            n = todo.pop()
            if n == target:
                return True
            if n not in seen and not blocks[n]["cleanup"]:
                seen.add(n)
                todo.extend(blocks[n]["successors"])
        return False

    offered = call("::Iterator::any")
    select = call("::Compression::as_str")
    guard = following(offered)
    require(guard["kind"] == "switch" and guard["facts"]["discr"] == {"move": offered["facts"]["dest"]}
            and span(offered["source"]) == b"supported_compression.iter().any(|c| c == compression_str)",
            "unbound compression offer")
    no, = [c["target"] for c in guard["cases"] if c["value"] == 0]
    publish = call("::OnceLock::<T>::set")
    cell, codec = publish["facts"]["args"]
    chosen = value(select, select["facts"]["args"][0])["ref"]
    handle = blocks[guard["otherwise"]]
    startup = call(CONNECTION + "startup")
    insert = following(following(publish))
    require(handle.get("callee") == "std::ops::Deref::deref" and following(handle) == publish
            and value(handle, handle["facts"]["args"][0])["ref"][-1] == ".router_handle"
            and value(publish, cell) == {"ref": [*handle["facts"]["dest"], "*", ".compression"]}
            and value(publish, codec) == {"copy": chosen}
            and insert["callee"].endswith("::insert")
            and b"Cow::Borrowed(options::COMPRESSION)" in span(insert["source"])
            and b"Cow::Borrowed(compression_str)" in span(insert["source"])
            and reaches(call(CONNECTION + "get_options")["normal"], select["block"])
            and reaches(insert["normal"], startup["block"]) and reaches(no, startup["block"])
            and not reaches(no, publish["block"]), "wrong negotiated compressor")
    return [b["block"] for b in (offered, guard, publish, insert, startup)]


def mutations(units, reader):
    """Check changed rustc facts before any receipt or source freshness test."""
    rejected = {}

    def reject(label, run, expected):
        try:
            run()
        except ValueError as exc:
            require(expected in str(exc), f"{label} missed expected diagnostic: {exc}")
            rejected[label] = str(exc)
        else:
            raise AssertionError("accepted framing mutation " + label)

    def changed(name):
        return deepcopy(units[name]["source_receipt"]["effects"])

    def weaken(statements):
        op, = [x["value"] for x in statements if isinstance(x.get("value"), dict) and x["value"].get("operation") == "Gt"]
        require(op["args"][1] == {"usize": LIMIT[1]}, "unexpected bound mutation site")
        op["args"][1]["usize"] += 1

    frame = deepcopy(reader)
    weaken([s for b in frame["blocks"] for s in b.get("facts", {}).get("assignments", [])])
    reject("wire-limit", lambda: check_frame("frame_decode", frame), "unexpected branch")
    for name in ("frame::request_size", "frame::decompress"):
        graph = changed(name)
        weaken([s for b in graph["blocks"] for s in b.get("statements", [])])
        reject(name + "-limit", lambda: inspect_paths(name, graph), "unexpected branch")
    for name, callee in (
        ("frame::decompress", "::decompress_into"),
        ("frame::parse_response_body_extensions", "::decompress"),
        ("frame::response::Response::deserialize", "result::Result::deserialize"),
        ("frame::compress_append", "Encoder::compress"),
        (CONNECTION + "parse_task_response", "Connection::parse_response"),
        (CONNECTION + "serialize_request", "SerializedRequest::make"),
    ):
        graph = changed(name)
        block, = [b for b in graph["blocks"] if b.get("callee", "").endswith(callee)]
        block["args"].reverse()
        reject(name + "-operands", lambda: inspect_paths(name, graph), "unexpected arguments or call")
    # Reverse the second switch on the codec argument. All symbols,
    # signatures, arguments and path counts remain intact.
    graph = changed("frame::decompress")
    _, dispatch = [b for b in graph["blocks"] if any(isinstance(s.get("value"), dict) and s["value"].get("tag") == [2]
                                                     for s in b.get("statements", []))]
    a, b = dispatch["cases"]
    a["target"], b["target"] = b["target"], a["target"]
    reject("wrong-compressor", lambda: inspect_paths("frame::decompress", graph), "unexpected arguments or call")
    blocks = deepcopy(async_constructor(units["network::connection::open_connection"]["source_receipt"])["blocks"])
    call, = [b for b in blocks if b.get("callee", "").endswith("::OnceLock::<T>::set")]
    assignment, = [s for s in call["facts"]["assignments"] if "copy" in s.get("value", {})]
    assignment["value"]["copy"] = [1, ".wrong"]
    reject("wrong-negotiation", lambda: handshake(blocks), "wrong negotiated compressor")
    graph = changed(OPCODE)
    graph["blocks"][0]["cases"][0]["value"] = 1
    reject("request-opcode", lambda: inspect_paths(OPCODE, graph), "unexpected branch")
    return rejected


def correspondence(base):
    revision = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    require(not subprocess.check_output(["git", "status", "--porcelain"], cwd=ROOT), "dirty driver")
    inventories, units, bindings, paths = {}, {}, {}, {}
    for package in ("scylla", "scylla-cql", "scylla-cql-core"):
        inv = inventories[package] = json.loads((base / "inventory" / package / "inventory.json").read_text())
        profile, = [p for p in inv["profiles"] if p["status"] == "extracted"]
        require(inv["source_dirty"] is False and inv["source_revision"] == revision
                and profile["configuration"]["package"] == package and profile["id"] == "rust-dev"
                and profile["configuration"]["features"] == (["default"] if package == "scylla" else []),
                "wrong driver revision or profile")
        for row in profile["definitions"]:
            receipt = row["source_receipt"]
            name = receipt["def_path"]
            if name not in REVIEWED and name not in PATHS:
                continue
            require(name not in units, "duplicate framing definition")
            units[name] = row
            bindings[name] = rust_source(inv, row)
            digest = sha256(span(row["source"])).hexdigest()
            require(digest == bindings[name]["source_sha256"] == REVIEWED.get(name, digest),
                    "changed framing source " + name)
            if name in PATHS:
                paths[name] = inspect_paths(name, receipt["effects"])
    require(units.keys() == REVIEWED.keys() | PATHS.keys(), "missing framing definition")
    bridge(units)
    negotiated = handshake(async_constructor(units["network::connection::open_connection"]["source_receipt"])["blocks"])
    driver, cql = inventories["scylla"], inventories["scylla-cql"]
    slots = selected(driver)["slots"]
    _inspect(driver)  # shared storage, router shutdown, matching stream and guard
    wire_binding(driver, cql, slots)
    reader, digest = reader_paths(driver, cql, slots)
    frame, = [u for u in cql["profiles"][0]["definitions"] if u["source_receipt"]["def_path"] ==
              "frame::read_response_frame"]
    negative = mutations(units, async_constructor(frame["source_receipt"]))
    return {"revision": revision, "source_correspondence": "ordinary compiler paths and reviewed source spans",
            "bindings": bindings, "paths": paths, "handshake": negotiated, "reader": reader,
            "reader_paths": digest, "mutations": negative, "arbitrary_rust_refinement": "unproved"}
