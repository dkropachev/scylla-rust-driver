"""Bind byte consumption, stream lookup, event service and failure paths to ordinary promoted MIR."""

from cpp_contracts.rust_frontend.effects import at
from cpp_contracts.rust_frontend.interference import async_constructor
from cpp_contracts.rust_frontend.refinement import rust_source
from cpp_contracts.rust_frontend.suspension import _await_paths
from cpp_contracts.shared.schema import canonical_digest

from async_paths import FRAME, RESULT, check_paths, require, yields
from request_evidence import CONNECTION, ROLES, _reader, _text, body_source

IO = "tokio::io::AsyncReadExt::"
POLL = "std::future::Future::poll"
INPUT = ("mut", at(FRAME, 0, "*"))
HEADER = "scylla_cql_core::frame::frame_errors::FrameHeaderParseError"
MAP = "result::Result::<T, E>::map_err"
EVENT = CONNECTION + "Connection::handle_event"


def _restart(path):
    require(path.index == len(path.events) and path.path["restart"] == 0 and not path.path["changed"],
            "expected unchanged loop captures")


def _returned(path, arg):
    path.finish(("return", ("construct", RESULT, "Err", arg)))


def _body(path, frame):
    body = at(FRAME, 1)
    more = path.call("bytes", "bytes::BufMut::has_remaining_mut", ("ref", body))
    if not path.branch(more, True, False):
        path.finish(("return", ("construct", RESULT, "Ok", ("tuple",))))
        return "filled"
    future = path.call("tokio", IO + "read_buf", INPUT, ("mut", body))
    suspend, = yields(frame)
    output = path.poll(future, suspend, poll_fn=POLL)
    if output is None:
        return "waiting"
    handler = ("closure", frame["def_path"] + "::{closure#0}", ("ref", body))
    count = path.propagate(path.core(MAP, output, handler))
    if count is None:
        return "io"
    if path.branch(("Eq", count, ("usize", 0)), True, False):
        left = path.call("bytes", "bytes::BufMut::remaining_mut", ("ref", body))
        _returned(path, ("construct", HEADER, "ConnectionClosed", left, at(FRAME, 2)))
        return "eof"
    _restart(path)
    return "chunk"


def _slice(path, size):
    index, event = path.next()
    array = ("buffer", index)
    require(event == ("initialize", array, ("repeat", ("u8", 0), size)), "wrong array length")
    view = path.core("ops::IndexMut::index_mut", ("mut", array), ("construct", "std::ops::RangeFull", "RangeFull"))
    return array, ("mut", at(view, "*"))


def _frame(path, frame):
    header, small, dynamic = yields(frame)
    raw, target = _slice(path, 9)
    read = path.call("tokio", IO + "read_exact", INPUT, target)
    result = path.poll(read, header, poll_fn=POLL)
    if result is None:
        return "header-pending"
    if path.propagate(path.core(MAP, result, ("function", HEADER + "::HeaderIoError"))) is None:
        return "header-error"
    version, flags, high, low, op = [("offset", raw, i, 9) for i in range(5)]
    if path.branch(("Ne", ("BitAnd", version, ("u8", 128)), ("u8", 128)), True, False):
        _returned(path, ("construct", HEADER, "FrameFromClient"))
        return "client"
    masked = ("BitAnd", version, ("u8", 127))
    if path.branch(("Ne", masked, ("u8", 4)), True, False):
        _returned(path, ("construct", HEADER, "VersionNotSupported", masked))
        return "version"
    stream = path.call("core", "core::num::<impl i16>::from_be_bytes", ("array", high, low))
    opcode = path.propagate(path.core("convert::TryFrom::try_from", op))
    if opcode is None:
        return "opcode"

    # Check the array tail and the value of the promoted opcode against
    # their defining Rust expressions in reader_paths.
    length = path.call("core", "core::num::<impl u32>::from_be_bytes", ("opaque", 24, "assignment", 16))
    size = ("cast", "u32 as usize", "usize", length)
    if path.branch(("Gt", size, ("usize", 268435456)), True, False):
        _returned(path, ("construct", HEADER, "BodyTooLarge", size))
        return "oversized"
    test = path.core("cmp::PartialEq::eq", ("ref", opcode), ("ref", at(("promoted", frame["def_hash"], 0), "*")))
    void = ("ref", at("byte-string", "*"))
    cast = ("cast", "PointerCoercion(Unsize, Implicit)", "&[u8]")
    fixed = False
    if path.branch(test, True, False):
        n = path.call("core", "core::slice::<impl [T]>::len", (*cast, void))
        fixed = path.branch(("Eq", size, n), True, False)
    if fixed:
        data, target = _slice(path, 4)
    else:
        vec = path.call("alloc", "std::vec::Vec::<T>::with_capacity", size)
        data = path.call("bytes", "bytes::BufMut::limit", vec, size)
        target = ("mut", data)
    read = path.call("scylla_cql", "frame::read_response_body", INPUT, target, size)
    result = path.poll(read, small if fixed else dynamic, poll_fn=POLL)
    if result is None:
        return "body-pending"
    if path.propagate(result) is None:
        return "body-error"
    if not fixed:
        body = path.core("convert::Into::into", path.call("bytes", "bytes::buf::Limit::<T>::into_inner", data))
        route = "dynamic"
    elif path.branch(path.core("cmp::PartialEq::eq", ("ref", data), void), True, False):
        body = path.call("bytes", "bytes::Bytes::from_static", (*cast, void))
        route = "static"
    else:
        body = path.call("bytes", "bytes::Bytes::copy_from_slice", (*cast, ("ref", data)))
        route = "copied"
    params = ("construct", "frame::FrameParams", "FrameParams", version, flags, stream)
    path.finish(("return", ("construct", RESULT, "Ok", ("tuple", params, opcode, body))))
    return route


def _logging(path):
    # Ignore only the diagnostic prefix. Every such path must still return
    # the exact error, without completing a stream or sending another event.
    while path.index + 2 < len(path.events):
        _, e = path.next()
        # An unexpected event logs a constant diagnostic. In particular,
        # no field of a misdirected authentication response is formatted.
        if e == ("call", "core", "std::fmt::Arguments::<'a>::from_str", "string-literal"):
            continue
        require(e[0] == "branch" or e[0] == "call" and (
            e[1] in ("tracing_core", "tracing") or e[1] == "core" and e[2] in (
                "std::cmp::PartialOrd::le", "std::ops::Fn::call", "std::fmt::Arguments::<'a>::new",
                "core::fmt::rt::Argument::<'_>::new_display", "core::fmt::rt::Argument::<'_>::new_debug")),
            "unexpected effects in logging")


def _event(path, frame):
    defaults = path.core("default::Default::default")
    parsed = path.call("scylla", CONNECTION + "Connection::parse_response",
                       at(FRAME, 0), at(FRAME, 1), ("ref", defaults), ("construct", "std::option::Option", "None"))
    if path.branch(parsed, "Ok", "Err") == "Err":
        error = at(parsed, "Err", 0)
        kind = path.branch(error, "BodyExtensionsParseError", "CqlResponseParseError")
        payload = at(error, kind, 0)
        if kind == "CqlResponseParseError":
            subtype = path.branch(payload, "CqlEventParseError", "CqlResultParseError", "CqlSupportedParseError",
                                  "CqlAuthenticateParseError", "CqlAuthSuccessParseError",
                                  "CqlAuthChallengeParseError", "CqlErrorParseError")
            if subtype != "CqlEventParseError":
                unexpected = path.call("scylla_cql_core",
                                       "scylla_cql::frame::frame_errors::CqlResponseParseError::to_response_kind",
                                       ("ref", payload))
                _returned(path, ("construct", "errors::CqlEventHandlingError", "UnexpectedResponse", unexpected))
                return "other-malformed"
            payload = at(payload, subtype, 0)
        _returned(path, path.core("convert::Into::into", payload))
        return kind
    response = at(parsed, "Ok", 0, ".response")
    if path.branch(response, "Event", "Error", "Ready", "Authenticate", "AuthSuccess",
                   "Supported", "AuthChallenge", "Result") != "Event":
        _logging(path)
        unexpected = path.call("scylla_cql", "scylla_cql::frame::response::Response::to_response_kind",
                               ("ref", response))
        _returned(path, ("construct", "errors::CqlEventHandlingError", "UnexpectedResponse", unexpected))
        return "other-response"
    send = path.call("tokio", "tokio::sync::mpsc::Sender::<T>::send", ("ref", at(FRAME, 2, "*")),
                     at(response, "Event", 0))
    suspend, = yields(frame)
    outcome = path.poll(send, suspend)
    if outcome is None:
        return "queue-full"
    mapped = path.core(MAP, outcome, ("closure", frame["def_path"] + "::{closure#0}"))
    path.finish(("return", mapped))
    return "send-result"


def _negative(path, frame, order, response):
    if order == "Less":
        _restart(path)
        return "reserved"
    sender = path.core("option::Option::<T>::as_ref", ("ref", at(FRAME, 2)))
    if path.branch(sender, "Some", "None") == "None":
        _restart(path)
        return "no-sender"
    cell = path.call("std", "std::sync::OnceLock::<T>::get", ("ref", at(FRAME, 3, "*")))
    codec = path.core("option::Option::<&T>::copied", cell)
    future = path.call("scylla", EVENT, response, codec, ("ref", at(sender, "Some", 0, "*")))
    outcome = path.poll(future, yields(frame)[1])
    if outcome is None:
        return "event-pending"
    mapped = path.core(MAP, outcome, ("function", "errors::BrokenConnectionErrorKind::CqlEventHandlingError"))
    if path.propagate(mapped) is None:
        return "event-error"
    _restart(path)
    return "sent"


def _invalid(path, stream):
    _logging(path)
    error = ("construct", "errors::BrokenConnectionErrorKind", "UnexpectedStreamId", stream)
    _returned(path, path.core("convert::Into::into", error))
    return "unknown"


def _routes(path, frame):
    return _reader(path, frame, event=_negative, invalid=_invalid)


CHECKS = {
    "reader": (ROLES["reader"], _routes, {"waiting", "read-error", "matching", "unknown", "event-error",
                                         "event-pending", "sent", "no-sender", "reserved"}),
    "event": (EVENT, _event, {"send-result", "queue-full", "other-response", "other-malformed",
                              "BodyExtensionsParseError", "CqlResponseParseError"}),
    "frame_decode": ("frame::read_response_frame", _frame, {"header-pending", "header-error", "version",
                      "client", "opcode", "oversized", "body-error", "body-pending", "dynamic", "static", "copied"}),
    "body": ("frame::read_response_body", _body, {"chunk", "eof", "io", "filled", "waiting"}),
}


def _expressions(frames, body):
    # The frontend cannot reconstruct the array tail or inspect closure
    # bodies. Check the defining pattern and actual map_err call spans.
    prefix = """let mut raw_header = [0u8; HEADER_SIZE];
        reader .read_exact(&mut raw_header[..]) .await .map_err(FrameHeaderParseError::HeaderIoError)?;
        let [version, flags, stream_hi, stream_lo, opcode, length @ ..] = raw_header;"""
    require(body.startswith(" ".join(prefix.split())), "unbound header tail")

    def expressions(role, suffix):
        return [" ".join(_text(block["source"]).split()) for block in frames[role]["blocks"]
                if block.get("callee", "").endswith(suffix)]

    require(expressions("frame_decode", "u32>::from_be_bytes") == ["u32::from_be_bytes(length)"]
            and expressions("frame_decode", "::eq") == ["opcode == ResponseOpcode::Result",
                                                        "raw_body == VOID_RESULT_BODY"]
            and expressions("frame_decode", "::from_static") == ["Bytes::from_static(&VOID_RESULT_BODY)"],
            "unbound length or static result")
    require(expressions("body", "::map_err") == [
        "reader .read_buf(&mut body) .await "
        ".map_err(|err| FrameHeaderParseError::BodyChunkIoError(body.remaining_mut(), err))"],
        "wrong body read error")
    require(expressions("event", "::map_err") == [
        "event_sender .send(event) .await .map_err(|_| CqlEventHandlingError::SendError)"],
        "wrong event send result")


def check_frame(role, frame):
    name, classify, expected = CHECKS[role]
    proof = check_paths(frame, lambda path: classify(path, frame), expected)
    require(proof["passed"], f"unsupported {name}: {proof['reason']}")
    # The first poll ends at a suspension. Independently link each resume
    # to a poll of the saved future in promoted and lowered MIR.
    resumes = _await_paths(frame, direct_drop=False)
    require(resumes["status"] == "linked", f"unlinked resume in {name}: {resumes.get('reason')}")
    return {"paths": proof, "resumes": resumes}


def reader_paths(driver, cql, slots):
    """Use together with derive_request, which binds the CQL dependency and validates slot operations."""
    sources, frames, proofs, bodies = {}, {}, {}, {}
    for role, (name, _, _) in CHECKS.items():
        inventory = cql if name.startswith("frame::") else driver
        unit, = [u for u in inventory["profiles"][0]["definitions"] if u["source_receipt"]["def_path"] == name]
        bodies[role] = body_source(unit)
        frame = frames[role] = async_constructor(unit["source_receipt"])
        sources[role] = rust_source(inventory, unit)
        proofs[role] = check_frame(role, frame)
    _expressions(frames, bodies["frame_decode"])
    for owner, child, count in (("reader", "event", 1), ("frame_decode", "body", 2)):
        targets = [b["def_hash"] for b in frames[owner]["blocks"] if b.get("callee") == sources[child]["def_path"]]
        require(targets == [sources[child]["def_hash"]] * count, "unbound " + child)
    # Cargo assigns a separate crate hash to the standalone CQL package.
    # Require the same external dependency as the checked request codec.
    setter, = [b for b in slots["source_receipt"]["effects"]["blocks"]
               if b.get("callee") == "scylla_cql::frame::SerializedRequest::set_stream"]
    decoder, = [b for b in frames["reader"]["blocks"]
                if b.get("callee") == "scylla_cql::" + sources["frame_decode"]["def_path"]]
    require(setter["def_hash"].split("-")[0] == decoder["def_hash"].split("-")[0], "different CQL dependency")
    return sources, canonical_digest(proofs)
