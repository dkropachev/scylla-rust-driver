"""Decode the normal live-request fragment of the ordinary scylla build."""

from hashlib import sha256
from pathlib import Path

from cpp_contracts.rust_frontend.effects import at, result, trace_effects
from cpp_contracts.rust_frontend.memory import guarded_paths, publication_orders, rmw
from cpp_contracts.rust_frontend.suspension import trace_poll_paths
from cpp_contracts.shared.schema import canonical_digest

from async_paths import FRAME, Path as PollPath, require, yields
from keyspace_evidence import ORDERED, inspect_order
from ownership import POLL, SELF, STREAM, UNIT, borrow, core, local, ownership_paths
from slot_layout import check_layout
from slot_loops import allocate, slot_loops
from synchronization import MODULE, SLOT, completion_paths, request_paths, slot_order

ROOT = Path(__file__).resolve().parents[1]
CONNECTION = "network::connection::"
ROUTER = CONNECTION + "RouterHandle::"
SLOTS = MODULE + "StreamSlots::"
ROLES = {
    **ORDERED,
    "send": ROUTER + "send_request", "submit": ROUTER + "submit",
    "guard": "<" + CONNECTION + "RouterGuard as std::ops::Drop>::drop",
    "router": CONNECTION + "Connection::router", "reader": CONNECTION + "Connection::reader",
    "poll": "<" + MODULE + POLL, "register": MODULE + STREAM + "poll_response",
    "release": MODULE + STREAM + "release", "default": "<" + MODULE + "SlotState as std::default::Default>::default",
    "slots": SLOTS + "submit", "resolve": SLOTS + "complete", "shutdown": SLOTS + "fail_all",
    **{key: SLOTS + key for key in ("closed_error", "new", "allocate", "slot", "locate")},
    "clear": SLOTS + "release",
    **{key: MODULE + key for key in ("claim_bit", "clear_bit", "won_claim", "stream_mask", "stream_id")},
}


def selected(inventory):
    profile, = [p for p in inventory["profiles"] if p["status"] == "extracted"]
    require(inventory["source_dirty"] is False and inventory["source_revision"]
            and profile["configuration"]["crate_name"] == "scylla", "expected an ordinary clean scylla build")
    units = {}
    for role, path in ROLES.items():
        units[role], = [u for u in profile["definitions"] if u["source_receipt"]["def_path"] == path]
    return units


def _text(span):
    begin, end = span["begin"], span["end"]
    require(begin["file"] == end["file"] and begin["file"] in (
        "scylla/src/network/connection.rs", "scylla/src/network/connection/stream_slots.rs",
        "scylla-cql/src/frame/mod.rs"), "wrong driver file")
    data = (ROOT / begin["file"]).read_bytes().replace(b"\r\n", b"\n")
    return data[begin["offset"]:end["offset"]].decode()


def _span(unit):
    text = _text(unit["source"])
    require(sha256(text.encode()).hexdigest() == unit["freshness"]["source_fingerprint"],
            f"source changed for {unit['qualified_name']}")
    return text


def body_source(unit):
    text = _span(unit)
    body = text.split("{", 1)[1].rsplit("}", 1)[0]
    return " ".join(" ".join(line for line in body.splitlines() if not line.lstrip().startswith("//")).split())


def _closed_errors(body):
    # Async closure bodies have no separate effects receipt. Match the whole
    # expression after removing standalone line comments and whitespace.
    require(body == " ".join("""
        let closed_error = || -> BrokenConnectionError {
            self.streams .closed_error() .unwrap_or_else(|| BrokenConnectionErrorKind::ChannelError.into())
        };
        let response = match self.submit_channel.try_reserve() {
            Ok(permit) => self.submit(permit, request)?,
            Err(mpsc::error::TrySendError::Full(())) => {
                Box::pin(async move {
                    let permit = self .submit_channel .reserve() .await .map_err(|_| closed_error())?;
                    self.submit(permit, request)
                }) .await?
            }
            Err(mpsc::error::TrySendError::Closed(())) => {
                return Err(closed_error().into());
            }
        };
        Ok(response.await?)
    """.split()), "unsupported closure propagation")


def _normal(units, role, expected):
    graph = units[role]["source_receipt"]["effects"]
    path, = trace_effects(graph)["paths"]
    require(path["returned"] and path["events"] == expected, f"unsupported {role} handoff")
    return path["blocks"]


def _handoffs(units):
    streams = ("ref", at(SELF, "*", ".streams"))
    submit = _normal(units, "submit", (
        local("StreamSlots::submit", streams, ("arg", 2), ("arg", 3)),
        core("option::Option::<T>::ok_or_else", result(0), ("closure", ROUTER + "submit::{closure#0}")),
        ("return", result(1))))
    guard = _normal(units, "guard", (
        core("ops::Deref::deref", ("ref", at(SELF, "*", ".router_handle"))),
        core("convert::Into::into", ("construct", "errors::BrokenConnectionErrorKind", "ChannelError")),
        local("StreamSlots::fail_all", ("ref", at(result(0), "*", ".streams")), ("ref", result(1))),
        ("drop", result(1)), UNIT))
    closed = _normal(units, "closed_error", (
        ("call", "std", "std::sync::OnceLock::<T>::get", ("ref", at(SELF, "*", ".closed"))),
        core("option::Option::<&T>::cloned", result(0)), ("return", result(1))))
    # The extractor does not lower the error logging closure or the nested
    # map_err closure. Restrict their bodies using the selected source spans.
    require(body_source(units["submit"]) == 'self.streams.submit(permit, request).ok_or_else(|| { '
            'error!("Could not allocate stream id"); InternalRequestError::UnableToAllocStreamId })',
            "unsupported allocation error")
    _closed_errors(body_source(units["send"]))
    return dict(submit=submit, guard=guard, closed_error=closed)


def _router(path, frame):
    """Bind the guard's streams to both reader and try_collect failure."""
    handle = ("ref", at(FRAME, 2, ".router_handle"))
    split = path.call("tokio", "tokio::io::split", at(FRAME, 1))
    streams = ("ref", at(path.core("ops::Deref::deref", handle), "*", ".streams"))
    connection = CONNECTION + "Connection::"
    config = at(FRAME, 0)
    keep = path.call("scylla", connection + "keepaliver", path.core("clone::Clone::clone", handle),
                     at(config, ".keepalive_interval"), at(config, ".keepalive_timeout"), at(FRAME, 4))
    read = path.call("tokio", "tokio::io::BufReader::<R>::with_capacity", ("usize", 8192), at(split, 0))
    reader = path.call("scylla", connection + "reader", read, streams, at(config, ".event_sender"),
                       ("ref", at(path.core("ops::Deref::deref", handle), "*", ".compression")))
    write = path.call("tokio", "tokio::io::BufWriter::<W>::with_capacity", ("usize", 8192), at(split, 1))
    writer = path.call("scylla", connection + "writer", write, ("mut", at(FRAME, 2, ".receiver")),
                       at(config, ".write_coalescing_delay"))
    orphaner = path.call("scylla", connection + "orphaner", streams, at(config, ".orphan_lifetime"))
    tasks = [path.call("futures_util", "futures::FutureExt::boxed", job) for job in (reader, writer, orphaner, keep)]
    i, event = path.next()
    array = event[3]
    require(event[:3] == ("call", "core", "std::iter::IntoIterator::into_iter")
            and array[:2] == ("array", tasks[0])
            and all(x[:2] == ("cast", "PointerCoercion(Unsize, Implicit)") and x[3] == value
                    for x, value in zip(array[2:], tasks[1:], strict=True)), "different router task set")
    tasks = path.core("iter::Iterator::collect", result(i))
    collect = path.call("futures_util", "futures::TryStreamExt::try_collect", tasks)
    suspend, = yields(frame)
    outcome = path.poll(collect, suspend)
    if outcome is None:
        return "waiting"
    case = path.branch(outcome, "Err", "Ok")
    if case == "Err":
        error = at(outcome, "Err", 0)
        path.call("scylla", SLOTS + "fail_all", streams, ("ref", error))
        converted = path.core("convert::Into::into", error)
        path.call("tokio", "tokio::sync::oneshot::Sender::<T>::send", at(FRAME, 3), converted)
    path.finish(UNIT)
    require(any(e[0] == "drop-site" and e[2] == CONNECTION + "RouterGuard" for e in path.path["events"]),
            "missing guard cleanup")
    return case


def _reader(path, frame, *, event=None, invalid=None):
    read = path.call("scylla_cql", "scylla_cql::frame::read_response_frame", ("mut", at(FRAME, 0)))
    ready = path.poll(read, yields(frame)[0])
    if ready is None:
        return "waiting"
    mapped = path.core("result::Result::<T, E>::map_err", ready,
                       ("function", "errors::BrokenConnectionErrorKind::FrameHeaderParseError"))
    triple = path.propagate(mapped)
    if triple is None:
        return "read-error"
    # rustc promotes the -1 constant. Check its span and operand so a
    # changed threshold cannot silently skip stream zero.
    compare, = [b for b in frame["blocks"] if b.get("callee") == "std::cmp::Ord::cmp"]
    require(_text(compare["source"]) == "params.stream.cmp(&-1)", "wrong stream threshold")
    stream = at(triple, 0, ".stream")
    rhs = ("ref", at(("promoted", frame["def_hash"], 4), "*"))
    cmp = path.core("cmp::Ord::cmp", ("ref", stream), rhs)
    order = path.branch(cmp, "Greater", "Less", "Equal")
    response = ("construct", CONNECTION + "TaskResponse", "TaskResponse", *(at(triple, i) for i in range(3)))
    if order != "Greater":
        return "other-frame" if event is None else event(path, frame, order, response)
    path.call("scylla", ORDERED["keyspace_received"], ("ref", at(FRAME, 1, "*", ".keyspace")), stream)
    accepted = path.call("scylla", SLOTS + "complete", ("ref", at(FRAME, 1, "*")), stream, response)
    if not path.branch(accepted, True, False):
        return "not-waiting" if invalid is None else invalid(path, stream)
    require(path.index == len(path.events) and path.path["restart"] == 0 and not path.path["changed"],
            "unexpected reader restart")
    return "matching"


def _dispatch(units):
    routes = {}
    for role, classify, expected in (
        ("router", _router, {"waiting", "Err", "Ok"}),
        ("reader", _reader, {"waiting", "matching", "other-frame", "read-error", "not-waiting"}),
    ):
        frame, = units[role]["source_receipt"]["coroutines"]
        paths = trace_poll_paths(frame)
        require(paths["status"] == "observed", f"unsupported {role} paths")
        rows = [{"route": classify(PollPath(p), frame), "blocks": p["blocks"]} for p in paths["paths"]]
        require({r["route"] for r in rows} == expected, f"missing {role} branch")
        routes[role] = rows
    return routes


def _publication(units):
    for role, body in {
        "won_claim": "previous & bit == 0", "stream_mask": "1u64 << offset",
        "stream_id": "(block * BLOCK_BITS + offset as usize) as i16",
    }.items():
        require(body_source(units[role]) == body, "changed bitmap operation " + role)
    for role, mask, update in (("claim_bit", ("u64", 1), 1), ("clear_bit", ("Not", ("u64", 1)), 0)):
        path, = trace_effects(units[role]["source_receipt"]["effects"])["paths"]
        call, returned = path["events"]
        require(path["returned"] and returned == ("return", result(0)) and call[4] == ("arg", 2),
                "unsupported bitmap RMW")
        # The checked mask and ID functions select one coordinate. The
        # remaining 63 bits commute with this projection.
        event = (*call[:4], mask, call[5])
        for bit in (0, 1):
            require(rmw(event, borrow(SELF), bit, 1) == (bit, update), "wrong bitmap transition")

    allocation = units["allocate"]["source_receipt"]
    shutdown = units["shutdown"]["source_receipt"]
    orders = publication_orders((allocation["synchronization"], SLOT, "once-read"),
                                (shutdown["synchronization"], "once-init", "call:std::iter::Iterator::filter_map"))
    require(orders and all(o["left_observes"] or o["right_observes"] and o["first_lock"] == "register"
                           for o in orders), "missed shutdown publication")
    # Only a winning RMW reaches the debug assertion. The allocation
    # invariant and selected release paths establish Free there.
    won = next(events[:17] for events, _, _ in allocate() if len(events) > 17)

    def infeasible(path):
        events = path["events"]
        return (events[:17] == won and events[17][:2] == ("branch", at(result(16), "*"))
                and events[17][2] in ("Waiting", "Ready", "Orphaned"))

    guards = guarded_paths(allocation["effects"], exclude=infeasible)
    require(sum(bool(p["guards"]) for p in guards) == 2, "missing registration lock")
    return orders


def inspect_request(inventory):
    """Check every reduction used to instantiate the live request transition rules."""
    units = selected(inventory)
    for unit in units.values():
        _span(unit)
    # The extractor treats format strings and the channel error closures as opaque.
    for name, digest in {
        "ordered_use": "de22e76c5033ab794034299c152cee90e1f8a324b87d9cadeee521c4040df41a",
        "ordered_send": "959f6aad446e998b26242b3c9207d9d27502cc61e5701dbf1136250be0bcaf1b",
    }.items():
        require(units[name]["freshness"]["source_fingerprint"] == digest, "review changed " + name)
    checks = {"keyspace": inspect_order({k: units[k]["source_receipt"] for k in ORDERED})}
    for rule in (request_paths, ownership_paths, slot_loops, completion_paths, check_layout, slot_order):
        checked = rule(inventory)
        require(checked["passed"], f"unsupported {rule.__name__}")
        checks[rule.__name__] = checked
    hashes = {ROLES[k]: u["source_receipt"]["def_hash"] for k, u in units.items()}
    for role in ("guard", "submit", "send", "reader", "router", *ORDERED):
        receipt = units[role]["source_receipt"]
        for graph in receipt["coroutines"] or [receipt["effects"]]:
            for block in graph["blocks"]:
                callee = block.get("callee")
                if callee in hashes:
                    require(block["def_hash"] == hashes[callee], "changed call target " + callee)
    outer, inner = checks["request_paths"]["paths"]
    return {
        "checks": {name: canonical_digest(check) for name, check in checks.items()},
        "routes": {r["route"]: r for r in outer["paths"]},
        "boxed": {r["route"]: r for r in inner["paths"]},
        "handoffs": _handoffs(units), "dispatch": _dispatch(units),
        "orders": _publication(units), "segments": checks["check_layout"]["segments"],
        "completion": checks["completion_paths"]["paths"],
    }


def check_header(unit):
    """Recover the exact stream header write, then quantify over every usable ID."""
    path, = trace_effects(unit["source_receipt"]["effects"])["paths"]
    index, encode, copy, returned = path["events"]
    require(path["returned"] and returned == UNIT
            and index == core("ops::IndexMut::index_mut", ("mut", at(SELF, "*", ".data")),
                              ("construct", "std::ops::Range", "Range", ("usize", 2), ("usize", 4)))
            and encode == ("call", "core", "core::num::<impl i16>::to_be_bytes", ("arg", 2))
            and copy == ("call", "core", "core::slice::<impl [T]>::copy_from_slice",
                         ("mut", at(result(0), "*")),
                         ("cast", "PointerCoercion(Unsize, Implicit)", "&[u8]", ("ref", result(1)))),
            "unsupported stream ID write")
    encoded = bytearray()
    for stream in range(32768):
        pair = stream.to_bytes(2, "big", signed=True)
        require(pair[0] * 256 + pair[1] == stream, "wire ID mismatch")
        encoded.extend(pair)
    return dict(blocks=path["blocks"], ids=len(encoded) // 2, sha256=sha256(encoded).hexdigest())


def wire_binding(inventory, cql, slots):
    """Join the external call with the workspace package's ordinary MIR.

    Cargo gives a dependency and a separately selected package different
    crate disambiguators. Check both identities and the local dependency.
    """
    import tomllib

    require(all(inventory[k] == cql[k] for k in ("source_root", "source_revision", "source_dirty"))
            and inventory["frontend"]["implementation_fingerprint"] == cql["frontend"]["implementation_fingerprint"],
            "different CQL build")
    caller, = [p for p in inventory["profiles"] if p["status"] == "extracted"]
    profile, = [p for p in cql["profiles"] if p["status"] == "extracted"]
    config = profile["configuration"]
    require(config["package"] == "scylla-cql" and config["crate_name"] == "scylla_cql"
            and config["features"] == [] and caller["configuration"]["features"] == ["default"]
            and all(caller["configuration"][k] == config[k] for k in
                    ("profile_name", "pointer_width", "target_triple", "mir_stage", "overflow_checks")),
            "unexpected CQL selection")
    manifest = tomllib.loads((ROOT / "scylla/Cargo.toml").read_text())
    package = tomllib.loads((ROOT / "scylla-cql/Cargo.toml").read_text())["package"]
    require(package["name"] == "scylla-cql" and manifest["dependencies"]["scylla-cql"] ==
            {"path": "../scylla-cql", "version": "=" + package["version"]}, "different CQL source")
    name = "scylla_cql::frame::SerializedRequest::set_stream"
    unit, = [u for u in profile["definitions"] if u["qualified_name"] == name]
    call, = [b for b in slots["source_receipt"]["effects"]["blocks"] if b.get("callee") == name]
    target = "rustc:" + canonical_digest(dict(crate_name=call["crate"], def_path=name, def_hash=call["def_hash"]))
    require(call["crate"] == "scylla_cql" and any(
        d["target_id"] == target and d["kind"] == "external" for d in slots["dependencies"]),
        "unbound set_stream call")
    require(_span(unit) == "pub fn set_stream(&mut self, stream: i16) {\n"
            "        self.data[2..4].copy_from_slice(&stream.to_be_bytes());\n    }",
            "unexpected stream header implementation")
    return unit, dict(check_header(unit), call_target=target, package_target=unit["target_id"])
