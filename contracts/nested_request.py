"""Compose the live Connection::send_request future from its compiler-selected router awaits."""

import argparse
from pathlib import Path

from cpp_contracts.rust_frontend.effects import at
from cpp_contracts.rust_frontend.interference import analyze_interference, async_constructor
from cpp_contracts.rust_frontend.inventory import inventory_rust
from cpp_contracts.rust_frontend.nested import AwaitContract, from_state, nested, sequence, service
from cpp_contracts.verification import ProofTools
from cpp_contracts.verification.nested import verify_nested

from async_paths import FRAME, check_paths, require, yields
from request_evidence import CONNECTION, ROOT, ROLES
from request_refinement import derive_request
from stream_interference import stream_protocol


ROUTER = AwaitContract(ROLES["send"], "capacity/frame", "capacity/start", {
    "capacity/closed": "closed", "response/rejected": "rejected",
    "response/response": "response", "response/failure": "failure",
})
JUSTICE = ({"poll3/capacity/" + k for k in ("queue", "delivery", "scheduler")} |
           {"poll3/response/" + k for k in ("acquisition", "delivery", "scheduler", "network",
                                            "detection", "finite-work")})


def _outer(path, frame):
    owner = ("ref", at(FRAME, 0, "*"))
    request = path.call("scylla", CONNECTION + "Connection::serialize_request", owner, ("ref", at(FRAME, 1, "*")),
                        at(FRAME, 2), at(FRAME, 3))
    serialized = path.propagate(request)
    if serialized is None:
        return "local-error"
    receiver = path.core("ops::Deref::deref", ("ref", at(FRAME, 0, "*", ".router_handle")))
    future = path.call("scylla", ROLES["send"], ("ref", at(receiver, "*")), serialized)
    suspend, = yields(frame)
    output = path.poll(future, suspend)
    if output is None:
        return "pending"
    response = path.propagate(output)
    if response is None:
        return "router-error"
    parsed = path.call("scylla", CONNECTION + "Connection::parse_task_response", owner, response, at(FRAME, 4))
    path.finish(("return", parsed))
    return "parsed"


def compose_request(inventory, cql):
    unit, = [u for u in inventory["profiles"][0]["definitions"]
             if u["source_receipt"]["def_path"] == CONNECTION + "Connection::send_request"]
    frame = async_constructor(unit["source_receipt"])
    paths = check_paths(frame, lambda path: _outer(path, frame),
                        {"local-error", "pending", "router-error", "parsed"})
    require(paths["passed"], paths["reason"])
    checks = analyze_interference(inventory, stream_protocol(inventory))
    capacity, response = (derive_request(inventory, goal, {}, cql=cql) for goal in ("capacity", "response"))
    require(capacity["sources"]["send"] == response["sources"]["send"], "different router invocation")
    # Both permits have the same continuation. The request adapter has
    # independently checked the owner, serialized bytes and permit origins.
    steps = response["concrete"]["transitions"].values()
    for entry in ("direct.permit", "queued.permit"):
        outgoing = [(e["event"], e["to"], response["operations"][e["operation"]]["binding"])
                    for e in steps if e["from"] == entry]
        require(outgoing == [("submit", "allocate", "submit")], "different submission branches")
    tail = from_state(response, "direct.permit")
    tail = service(tail, "finite-work", {"allocate"},
                   "The synchronous bitmap search reaches a claim or exhaustion in finite work.")
    router = sequence({"capacity": capacity, "response": tail}, "capacity",
                      {("capacity", "permit"): "response"}, capacity["sources"]["send"])
    contract = nested(inventory, unit, {3: (ROUTER, router)}, synchronous=(
        "Serialization, parsing, conversions and destructors return normally. CPU service and "
        "the request adapter's library and liveness premises apply throughout the enclosing call."))
    require(contract["concrete"]["fairness"].keys() == JUSTICE, "unexpected request service obligations")
    services = {
        "queue": "capacity", "network": "response", "detection": "response",
        "acquisition": "lock-service", "finite-work": "bitmap-work",
        "delivery": "wake-service", "scheduler": "executor",
    }
    dependencies = {"connection": ("send",), "send": sorted(set(services.values()))}
    dependencies.update({provider: () for provider in services.values()})
    providers = {name: ("send", services[name.rsplit("/", 1)[1]]) for name in contract["concrete"]["fairness"]}
    return contract, dependencies, providers, checks


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--lock", type=Path, required=True)
    args = parser.parse_args()
    target = args.output.resolve() / "target"

    def derive():
        return compose_request(*(inventory_rust(ROOT / "Cargo.toml", package=package, target_dir=target)
                                 for package in ("scylla", "scylla-cql")))

    tools = ProofTools(Path("/opt/rattle/rattle"), Path("/usr/local/bin/antt"),
                       Path("/usr/local/bin/antt-core"), Path("/usr/local/bin/bazel"))
    result = verify_nested(derive, args.lock, args.output, tools,
                           context=[ROOT / "contracts/stream_interference.py"])
    require(result["passed"], result.get("reason", result["status"]))
    witnesses = result["diagnostics"]["omitted"]
    require(witnesses.keys() == JUSTICE, "incomplete set of omitted-premise controls")
    for name, witness in witnesses.items():
        require(witness["status"] == "violated" and witness["cycle"]
                and set(witness["justice"]) == JUSTICE - {name}, "missing witness for " + name)
    print(result["status"], len(witnesses), "omitted-premise cycles", result["source_correspondence"])


if __name__ == "__main__":
    main()
