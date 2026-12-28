"""Bind the writer model to the ordinary driver and recompile the unbounded loop."""

import argparse
from hashlib import sha256
import json
from pathlib import Path
import shutil
from tempfile import TemporaryDirectory

from cpp_contracts.rust_frontend.inventory import inventory_rust
from cpp_contracts.rust_frontend.suspension import _await_paths
from cpp_contracts.shared.schema import canonical_digest
from cpp_contracts.verification import ProofTools
from cpp_contracts.verification.temporal import ModelClaim, ProgressClaim, verify_progress_model, verify_safety_model

from async_paths import require
from cancellation_refinement import EXTRA, _storage
from request_evidence import ROOT, _span, body_source, inspect_request, selected, wire_binding

SOURCE = Path("scylla/src/network/connection.rs")
CQL_FRAME = Path("scylla-cql/src/frame/mod.rs")
GETTER = """pub fn get_data(&self) -> &[u8] {
        &self.data[..]
    }"""
GET_DATA = "scylla_cql::frame::SerializedRequest::get_data"
HERE = Path(__file__).parent
CUTOFF = """if num_requests == Self::WRITE_BATCH_LIMIT {
                    break;
                }"""
# Bind operands, control flow and early returns even in portions with opaque
# lowering (notably tracing). Only standalone line comments are ignored.
BODY = " ".join("""
    while let Some(mut req) = request_receiver.recv().await {
        let mut num_requests = 0;
        let mut total_sent = 0usize;
        loop {
            let req_data: &[u8] = req.get_data();
            total_sent = total_sent.saturating_add(req_data.len());
            num_requests += 1;
            write_half .write_all(req_data) .await .map_err(BrokenConnectionErrorKind::WriteError)?;
            if num_requests == Self::WRITE_BATCH_LIMIT { break; }
            req = match request_receiver.try_recv() {
                Ok(r) => r,
                Err(_) => match write_coalescing_delay {
                    Some(WriteCoalescingDelay::SmallNondeterministic) => {
                        tokio::task::yield_now().await;
                        match request_receiver.try_recv() { Ok(r) => r, Err(_) => break, }
                    }
                    Some(WriteCoalescingDelay::Milliseconds(ms)) => {
                        tokio::time::sleep(Duration::from_millis(ms.get())).await;
                        match request_receiver.try_recv() { Ok(r) => r, Err(_) => break, }
                    }
                    None => break,
                },
            }
        }
        trace!("Sending {} requests; {} bytes", num_requests, total_sent);
        write_half .flush() .await .map_err(BrokenConnectionErrorKind::WriteError)?;
        if num_requests == Self::WRITE_BATCH_LIMIT { tokio::task::yield_now().await; }
    }
    Ok(())
""".split())

RECV = "tokio::sync::mpsc::Receiver::<T>::"
WRITE = "tokio::io::AsyncWriteExt::"
EVENT = {
    RECV + "recv": "recv", RECV + "try_recv": "try",
    WRITE + "write_all": "write", WRITE + "flush": "flush",
    GET_DATA: "frame",
    "tokio::time::sleep": "sleep", "tokio::task::yield_now": "yield",
    "std::ops::FromResidual::from_residual": "error",
    "std::result::Result::<T, E>::map_err": "map",
}


def writer_frame(inventory):
    unit, = [u for u in inventory["profiles"][0]["definitions"]
             if u["source_receipt"]["def_path"] == "network::connection::Connection::writer"]
    frame, = unit["source_receipt"]["coroutines"]
    return unit, frame


def routes(frame):
    """Follow normal promoted edges between frame boundaries.

    Collapse Pending/repoll pairs only after checking their lowered links.
    The live-path argument does not use cancellation drop elaboration.
    """
    linked = _await_paths(frame, direct_drop=False)
    require(linked["status"] == "linked" and len(linked["states"]) == 6, "unsupported suspension")
    graph = frame["blocks"]
    counters = {}
    for b in graph:
        if b["kind"] != "switch" or not b["facts"]["boolean"]:
            continue
        assignments = b["facts"]["assignments"]
        if not assignments or (assignments[-1].get("value") or {}).get("operation") != "Eq":
            continue
        copy, eq = assignments[-2:]
        require(eq["value"]["args"] == [{"move": copy["dest"]}, {"usize": 64}]
                and b["facts"]["discr"] == {"move": eq["dest"]}, "wrong batch limit")
        counters[b["block"]] = copy["value"]["copy"]

    # Both tests read the same local advanced by the checked addition.
    increment, = [a for b in graph if b["kind"] == "other" and not b["cleanup"]
                  for a in b["facts"]["assignments"] if (a.get("value") or {}).get("operation") == "AddWithOverflow"]
    counter = increment["value"]["args"][0]["copy"]
    writes = [a["value"] for b in graph if not b["cleanup"]
              for a in b.get("facts", {}).get("assignments", []) if a.get("dest") == counter]
    require(writes == [{"usize": 0}, {"move": increment["dest"] + [0]}] and
            increment["value"]["args"][1] == {"usize": 1} and
            all(c == counter for c in counters.values()), "wrong batch counter")

    def walk(index, seen, events):
        b = graph[index]
        kind = b["kind"]
        event = EVENT.get(b.get("callee"))
        if event in {"recv", "frame"} and events:
            yield events + (event,)
            return
        require(not b["cleanup"] and index not in seen, "unexpected live cycle")
        seen = seen | {index}
        if event:
            events += (event,)
        if kind == "return":
            yield events + ("return",)
        elif kind in ("suspend", "unreachable"):
            return
        elif kind in ("call", "poll", "drop", "imaginary"):
            if event == "map":
                require(b["facts"]["args"][1] == {"function": "errors::BrokenConnectionErrorKind::WriteError"},
                        "wrong failure mapping")
            yield from walk(b["normal"], seen, events)
        elif index in counters:
            case, = b["cases"]
            require(case["value"] == 0, "unknown batch branch")
            for flag, dest in (("short", case["target"]), ("full", b["otherwise"])):
                if not {"short", "full"}.intersection(events):
                    yield from walk(dest, seen, events + (flag,))
                elif flag in events:
                    yield from walk(dest, seen, events)
        elif kind in ("goto", "other", "switch"):
            for dest in b["successors"]:
                if not graph[dest]["cleanup"]:
                    yield from walk(dest, seen, events)
        else:
            raise ValueError(f"unknown writer block {kind}")

    entry, = [b["block"] for b in graph if EVENT.get(b.get("callee")) == "frame"]
    return {" ".join(r) for start in (0, entry) for r in walk(start, set(), ())}


def expected():
    prefix = "frame write map "
    paths = {"recv return", "recv frame", prefix + "error return"}
    for check in ("full", "short try", "short try sleep try", "short try yield try"):
        start = prefix + check
        if check.endswith("try"):
            paths.add(start + " frame")
        paths.add(start + " flush map error return")
        paths.add(start + " flush map " + ("yield " if check == "full" else "") + "recv")
    return paths


def getter(cql):
    profile, = [p for p in cql["profiles"] if p["status"] == "extracted"]
    unit, = [u for u in profile["definitions"] if u["qualified_name"] == GET_DATA]
    return unit


def full_buffer(unit):
    # Borrowed slice MIR has no effects receipt. Restrict the entire
    # compiler-selected expression, including the range and field name.
    return unit["freshness"]["source_fingerprint"] == sha256(GETTER.encode()).hexdigest()


def _getter_target(frame, slots):
    # The standalone CQL capture has a different crate disambiguator.
    # Compare both uses in the driver against the checked stream setter.
    setter, = [b for b in slots["source_receipt"]["effects"]["blocks"]
               if b.get("callee") == "scylla_cql::frame::SerializedRequest::set_stream"]
    lowered, = [b for b in frame["poll_blocks"] if b.get("callee") == GET_DATA]
    crate, _ = setter["def_hash"].split("-")
    return lowered["def_hash"] if lowered["def_hash"].startswith(crate + "-") else None


def correspondence(inventory, cql):
    # Follow the sender/receiver pair, the reservation and submission paths,
    # and both the router's explicit fail_all and its guard fallback.
    units = selected(inventory)
    for role in ("connection", "run", "spawn"):
        units[role], = [u for u in inventory["profiles"][0]["definitions"]
                        if u["source_receipt"]["def_path"] == EXTRA[role]]
    _storage(units)
    request = inspect_request(inventory)
    writer, frame = writer_frame(inventory)
    # wire_binding checks the local dependency, revision, features, MIR
    # profile and the stream ID write before the request is published.
    _, header = wire_binding(inventory, cql, units["slots"])
    unit = getter(cql)
    call, = [b for b in frame["blocks"] if b.get("callee") == GET_DATA]
    require(call["facts"]["crate"] == "scylla_cql" and call["def_hash"]
            and call["def_hash"] == _getter_target(frame, units["slots"])
            and unit["source"]["begin"]["file"] == str(CQL_FRAME), "unexpected get_data target")
    _span(unit)  # Recheck the selected fingerprint against the working tree.
    require(full_buffer(unit), "writer must borrow the entire published frame")
    require(body_source(writer) == BODY, "unsupported writer expression")
    actual = routes(frame)
    require(actual == expected(), "wrong writer paths")
    return dict(source_revision=inventory["source_revision"], request=request["checks"],
                header=header, getter=dict(call=call["def_hash"], package=unit["target_id"],
                                           source=unit["freshness"]["source_fingerprint"]),
                writer=writer["receipt_sha256"], paths=sorted(actual))


def controls(output, target):
    # Recompile a real driver with only the prefetch check removed. A cycle
    # through get_data, write_all and successful try_recv can now repeat
    # with a continuously replenished channel and no intervening flush.
    with TemporaryDirectory(dir=output) as d:
        root = Path(d) / "driver"
        shutil.copytree(ROOT, root, ignore=shutil.ignore_patterns(".git", "target", "build", "__pycache__"))
        file = root / SOURCE
        source = file.read_text()
        require(source.count(CUTOFF) == 1, "missing mutation site")
        file.write_text(source.replace(CUTOFF, ""))
        mutant = inventory_rust(root / "Cargo.toml", package="scylla", target_dir=target)
        writer, frame = writer_frame(mutant)
        actual = routes(frame)
        cycle = "frame write map try frame"
        require("recv frame" in actual and cycle in actual and actual != expected(), "missing unbounded cycle")
        unbounded = dict(writer=writer["receipt_sha256"], prefix="recv frame", cycle=cycle)

        file.write_text(source)
        frame_file = root / CQL_FRAME
        cql_source = frame_file.read_text()
        truncated = GETTER.replace("[..]", "[1..]")
        require(cql_source.count(GETTER) == 1, "missing getter mutation site")
        frame_file.write_text(cql_source.replace(GETTER, truncated))
        unit = getter(inventory_rust(root / "Cargo.toml", package="scylla-cql", target_dir=target))
        fingerprint = unit["freshness"]["source_fingerprint"]
        require(fingerprint == sha256(truncated.encode()).hexdigest() and not full_buffer(unit),
                "truncated getter escaped the full-buffer check")
        return dict(unbounded=unbounded, truncated=fingerprint)


CHANNEL = "Tokio mpsc transfers each capacity credit once, in FIFO publication order."
LIMIT = "A batch stops before receiving its 65th frame."
SERVICE = ("The writer is repolled, timers and wakes arrive, and each enabled receive, write_all or "
           "flush settles, or the router closes and publishes failure to unresolved requests.")
SAFETY = (
    ModelClaim("capacity", "Free, reserved and queued slots sum to 1024.",
               {"channel": CHANNEL}, {"channel": "duplicate"}),
    ModelClaim("ahead", "At publication at most 1023 older frames remain queued.",
               {"channel": CHANNEL}, {"channel": "duplicate"}),
    ModelClaim("cursor", "Accepted bytes and remaining suffix preserve the frame length.",
               {"write": "write_all consumes each successful short write exactly once."}, {"write": "replay"}),
)
PROGRESS = (
    ProgressClaim("bound", "At most 1088 successful frame writes precede the due flush or failure.",
                  {"channel": CHANNEL, "limit": LIMIT}, {"limit": "starvation"}),
    ProgressClaim("tail_bound", "At most 63 later writes can precede the next flush after the target.",
                  {"limit": LIMIT}, {"limit": "starvation"}),
    ProgressClaim("writer", "Each admitted frame reaches a successful flush or reported connection failure.",
                  {"channel": CHANNEL, "limit": LIMIT, "service": SERVICE},
                  {"limit": "starvation", "service": "stalled"}),
)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--lock", type=Path, required=True)
    args = parser.parse_args()
    out = args.output
    out.mkdir(parents=True, exist_ok=False)
    target = out / "target"
    inventory = inventory_rust(ROOT / "Cargo.toml", package="scylla", target_dir=target)
    cql = inventory_rust(ROOT / "Cargo.toml", package="scylla-cql", target_dir=target)
    checks = correspondence(inventory, cql)
    checks["controls"] = controls(out, target)
    _, frame = writer_frame(inventory)
    original = checks["getter"]["call"]
    _, method = original.split("-")
    for label, changed in (("substituted_crate", "other-" + method), ("substituted_method", original + "0")):
        altered = [dict(b, def_hash=changed) if b.get("callee") == GET_DATA else b
                   for b in frame["poll_blocks"]]
        require(_getter_target(dict(frame, poll_blocks=altered), selected(inventory)["slots"]) != original,
                "accepted " + label)
        checks["controls"][label] = changed
    evidence = out / "source.json"
    evidence.write_text(json.dumps(checks, indent=2) + "\n")
    tools = ProofTools(Path("/opt/rattle/rattle"), Path("/usr/local/bin/antt"),
                       Path("/usr/local/bin/antt-core"), Path("/usr/local/bin/bazel"))
    context = (Path(__file__), ROOT / SOURCE, ROOT / CQL_FRAME,
               HERE / "request_evidence.py", HERE / "cancellation_refinement.py", HERE / "progress_plan.py", evidence)
    safety = verify_safety_model(HERE / "WriterQueue.antt", SAFETY, args.lock, out / "safety", tools, context=context)
    progress = verify_progress_model(HERE / "Writer.antt", PROGRESS, args.lock, out / "progress", tools, context=context)
    require(safety["passed"] and progress["passed"], "writer proof failed")
    print("writer source checked", len(checks["paths"]), "paths", canonical_digest(checks),
          "safety and conditional progress checked in both kernels")


if __name__ == "__main__":
    main()
