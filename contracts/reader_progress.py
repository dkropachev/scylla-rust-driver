"""Rebuild one reader turn and both live waiter continuations from ordinary driver source."""

import argparse
from pathlib import Path

from cpp_contracts.rust_frontend.interference import analyze_interference
from cpp_contracts.rust_frontend.inventory import inventory_rust
from cpp_contracts.rust_frontend.nested import from_state, sequence
from cpp_contracts.verification import ProofTools
from cpp_contracts.verification.nested import verify_nested
from cpp_contracts.verification.temporal import ModelClaim, ProgressClaim, verify_progress_model, verify_safety_model

from async_paths import require
from reader_evidence import reader_paths
from request_evidence import ROOT, selected
from request_refinement import LOCK, RUST, Relation, derive_request, environment, library
from stream_interference import stream_protocol

HERE = Path(__file__).parent
BYTES = "Each pending read eventually supplies a positive bounded chunk, EOF or an IO error."
PREFIX = "Only finitely many unrelated frames precede the response or a terminal failure."
ID = "Decode the current request's ID from header bytes two and three. No stale generation."
SCAN = "Traverse every initialized segment and slot in order after publishing the first error."
SLOT = "The per-slot mutex serializes publication. A Ready result is never replaced."
CHUNKS = (
    ProgressClaim("fill", "Each finite byte range fills or detects terminal failure.",
                  {"bytes": BYTES}, {"bytes": "no_bytes"}),
    ProgressClaim("stream", "Serviced turns reach a live resolution after any finite prefix.",
                  {"prefix": PREFIX, "bytes": BYTES}, {"prefix": "unrelated", "bytes": "no_bytes"}),
)
DISPATCH = (
    ModelClaim("matching", "The selected waiter gets the response.", {"id": ID}, {"id": "wrong_id"}),
    ModelClaim("untouched", "Dispatch leaves every other slot unchanged.", {"id": ID}, {"id": "wrong_id"}),
    ModelClaim("fanout", "The scan fails each still waiting owner once.", {"scan": SCAN}, {"scan": "skipped"}),
    ModelClaim("preserved", "A later scan preserves the winner and wake count.", {"slot": SLOT}, {"slot": "double_wake"}),
    ModelClaim("first_wins", "A late frame preserves failure and releases only an orphan.", {"slot": SLOT}, {"slot": "double_wake"}),
)
SERVICES = {
    "turn/io": "peer", "turn/events": "event-consumer", "turn/task": "router-executor",
    "turn/other": "slot-lock",
    **{stage + "/" + key: provider for stage in ("publish", "fail")
       for key, provider in (("acquisition", "slot-lock"), ("delivery", "wake-service"),
                             ("scheduler", "request-executor"))},
}
OUTCOMES = {"turn/next": "next", "publish/response": "response", "fail/failure": "failure"}


def _turn(sources, paths):
    graph = Relation(dict(
        rust=RUST, io=environment(BYTES), other=LOCK,
        task=environment("The live router and its runnable subtasks get polls, including after wakeup. "
                         "Aborting the router eventually runs its guard."),
        events=environment("A full event queue eventually grants the pending sender capacity or closes."),
        codec=library("Big endian conversions, read_exact, read_buf and limited BufMut consume precisely the "
                      "requested bytes in order. No overread, allocation failure or length truncation. "
                      "The synchronous parser returns a response or error. Tracing returns normally."),
        channel=library("Tokio send retains the event while pending and returns success or reports closure."),
        collect=library("FuturesUnordered and try_collect surface the first subtask error."),
        peer=environment(ID),
    ))
    add = graph.add
    graph.wait("start", "task", "not-polled")
    add("start", "read-exact", "header", "reader")
    # ReadChunks.fill contracts each finite series of successful reads.
    # Delay here means no further chunk or terminal outcome.
    for state in ("header", "body"):
        graph.wait(state, "io", "no-bytes")
    add("header", "io-or-eof", "error", "frame_decode")
    add("header", "bad-header", "error", "frame_decode")
    add("header", "decode-length", "body", "frame_decode")
    add("body", "io-or-eof", "error", "body")
    add("body", "filled", "dispatch", "body")
    add("dispatch", "reserved-or-unsubscribed", "next", "reader")
    add("dispatch", "event", "parse", "reader")
    add("parse", "unexpected-or-malformed", "error", "event")
    add("parse", "send", "queue", "event")
    graph.wait("queue", "events", "backpressure")
    add("queue", "closed", "error", "event")
    add("queue", "accepted", "next", "event")
    add("dispatch", "matching-live-id", "frame", "reader")
    add("dispatch", "other-id", "lookup", "reader")
    graph.wait("lookup", "other", "lock-busy")
    add("lookup", "orphan-or-other-owner", "next", "resolve")
    add("lookup", "unsolicited-or-duplicate", "error", "reader")
    # The arbitrary observed owner is live until one operation wins its
    # slot lock. A guard abort or competing failure can preempt a frame.
    for state in ("start", "header", "body", "dispatch", "queue", "lookup", "parse"):
        add(state, "other-subtask-error", "error", "router")
        add(state, "guard-drop", "shutdown", "guard")
    add("error", "fail-all", "shutdown", "router")
    part = graph.finish("turn", ["start"], ["frame", "shutdown", "next"], ["frame", "shutdown", "next"])
    return dict(part, sources=sources, tools={"reader-paths": paths})


def _suffix(response, entry):
    suffix = from_state(response, entry)
    # These waits precede the handoff. Do not assume a decoded frame or
    # detected failure anywhere in the enclosing reader claim.
    for name in ("network", "detection"):
        for side in ("abstract", "concrete"):
            system = suffix[side]
            hits = set(system["fairness"].pop(name))
            require(all(k in hits or e["event"] is None for k, e in system["transitions"].items()),
                    "reachable upstream wait")
        del suffix["premises"][name]
    return suffix


# A turn can legitimately end in three ways. Constrain each decision by
# its source and event, independently of the destination chosen in _turn.
DECISIONS = {
    ("dispatch", "matching-live-id"): "response",
    ("dispatch", "reserved-or-unsubscribed"): "next",
    ("lookup", "orphan-or-other-owner"): "next",
    ("queue", "accepted"): "next",
    ("header", "bad-header"): "failure",
    ("header", "io-or-eof"): "failure",
    ("body", "io-or-eof"): "failure",
    ("parse", "unexpected-or-malformed"): "failure",
    ("queue", "closed"): "failure",
    ("lookup", "unsolicited-or-duplicate"): "failure",
    ("error", "fail-all"): "failure",
    ("shutdown", "continue.shutdown"): "failure",
    ("frame", "continue.frame"): "response",
    **{(state, event): "failure"
       for state in ("start", "header", "body", "dispatch", "queue", "lookup", "parse")
       for event in ("other-subtask-error", "guard-drop")},
}


def _check_handoffs(contract):
    # Eventual return alone would allow swapped continuations. Check each
    # decision against the independent set of permitted terminal labels.
    for side in ("concrete", "abstract"):
        system = contract[side]
        outcomes = {state: set() for state in system["states"]}
        for state, label in system["terminal"].items():
            outcomes[state].add(label)
        changed = True
        while changed:
            changed = False
            for edge in system["transitions"].values():
                source, target = outcomes[edge["from"]], outcomes[edge["to"]]
                if not target <= source:
                    source.update(target)
                    changed = True
        observed = set()
        for edge in system["transitions"].values():
            if edge["from"].startswith("turn/"):
                key = (edge["from"].removeprefix("turn/"), edge["event"])
                if key in DECISIONS:
                    require(outcomes[edge["to"]] == {DECISIONS[key]}, f"wrong continuation for {side} {key}")
                    observed.add(key)
        require(observed == DECISIONS.keys(), f"missing reader decision in {side}")


def compose_reader(driver, cql):
    response = derive_request(driver, "response", {}, cql=cql)
    sources, paths = reader_paths(driver, cql, selected(driver)["slots"])
    require(sources["reader"] == response["sources"]["reader"], "different reader")
    sources.update({k: response["sources"][k] for k in ("router", "guard", "resolve")})
    parts = {"turn": _turn(sources, paths), "publish": _suffix(response, "frame-arrived"),
             "fail": _suffix(response, "scan")}
    contract = sequence(parts, "turn", {("turn", "frame"): "publish", ("turn", "shutdown"): "fail"},
                        sources["reader"])
    for side in ("concrete", "abstract"):
        require(contract[side]["terminal"] == OUTCOMES and contract[side]["initial"] == "turn/start"
                and contract[side]["fairness"].keys() == SERVICES.keys(), "unexpected reader claim")
    _check_handoffs(contract)
    checks = analyze_interference(driver, stream_protocol(driver))
    providers = {key: (key.split("/")[0], provider) for key, provider in SERVICES.items()}
    dependencies = {provider: () for provider in SERVICES.values()}
    for stage in parts:
        dependencies[stage] = sorted({p for s, p in providers.values() if s == stage})
    return contract, dependencies, providers, checks


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--lock", type=Path, required=True)
    args = parser.parse_args()
    output = args.output.resolve()
    tools = ProofTools(Path("/opt/rattle/rattle"), Path("/usr/local/bin/antt"),
                       Path("/usr/local/bin/antt-core"), Path("/usr/local/bin/bazel"))
    context = [HERE / name for name in ("reader_evidence.py", "reader_progress.py", "stream_interference.py",
                                        "async_paths.py", "request_evidence.py", "request_refinement.py",
                                        "progress_plan.py")]
    for name, verify, claims in (("ReadChunks", verify_progress_model, CHUNKS),
                                 ("ReadDispatch", verify_safety_model, DISPATCH)):
        model = HERE / (name + ".antt")
        result = verify(model, claims, args.lock, output / name, tools, context=context)
        require(result["passed"], f"unproved {name}")
        print(name, len(claims), "claims checked")
        context.append(model)

    def derive():
        return compose_reader(*(inventory_rust(ROOT / "Cargo.toml", package=p, target_dir=output / "target")
                                for p in ("scylla", "scylla-cql")))

    result = verify_nested(derive, args.lock, output / "turn", tools, context=context)
    require(result["passed"], result.get("reason", result["status"]))
    omitted = result["diagnostics"]["omitted"]
    require(omitted.keys() == SERVICES.keys(), "missing service controls")
    for key, witness in omitted.items():
        require(witness["status"] == "violated" and witness["cycle"]
                and set(witness["justice"]) == SERVICES.keys() - {key}, "missing cycle for " + key)
    print("Reader", result["status"], result["source_correspondence"], len(omitted), "omission cycles")


if __name__ == "__main__":
    main()
