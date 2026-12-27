"""Exercise path checks against altered copies of an ordinary scylla inventory."""

import argparse
from copy import deepcopy
import json
from pathlib import Path

from decisions import decision_paths
from ownership import ownership_paths
from ports import port_paths
from slot_loops import slot_loops
from synchronization import launch_order, request_paths


def altered(inventory, method, suffix):
    definitions = inventory["profiles"][0]["definitions"]
    original, = [u for u in definitions if u["qualified_name"].endswith(method)]
    unit = deepcopy(original)
    data = {"profiles": [{"definitions": [unit if u is original else u for u in definitions]}]}
    block, = [b for b in unit["source_receipt"]["effects"]["blocks"] if b.get("callee", "").endswith(suffix)]
    return data, block


def altered_coroutine(inventory, method, suffix):
    definitions = inventory["profiles"][0]["definitions"]
    original, = [u for u in definitions if u["qualified_name"].endswith(method)]
    unit = deepcopy(original)
    data = {"profiles": [{"definitions": [unit if u is original else u for u in definitions]}]}
    frame = min(unit["source_receipt"]["coroutines"], key=lambda f: len(f["def_path"]))
    block, = [b for b in frame["blocks"] if b.get("callee", "").endswith(suffix)]
    return data, block["facts"]


def check_rejections(inventory):
    data, nth = altered(inventory, "Sharder::draw_source_port_for_shard_from_range", "Iterator::nth")
    nth["args"][1] = {"usize": 0}
    if port_paths(data)["passed"]:
        raise AssertionError("unrelated random index passed")

    data, prefix = altered(inventory, "Sharder::iter_source_ports_for_shard_from_range", "Iterator::take")
    prefix["args"][1] = {"usize": 1}
    if port_paths(data)["passed"]:
        raise AssertionError("wrong wrap index passed")

    data, submit = altered_coroutine(inventory, "RouterHandle::send_request", "RouterHandle::submit")
    submit["args"][1], submit["args"][2] = submit["args"][2], submit["args"][1]
    if request_paths(data)["passed"]:
        raise AssertionError("a different permit passed")

    from cpp_contracts.rust_frontend.progress import check_poll_progress
    from awaits import QUEUE, RESPONSE, SELECTION, retry_rank

    def coroutine(suffix):
        unit, = [u for u in inventory["profiles"][0]["definitions"] if u["qualified_name"].endswith(suffix)]
        return deepcopy(min(unit["source_receipt"]["coroutines"], key=lambda f: len(f["def_path"])))

    outer = coroutine("RouterHandle::send_request")
    first = next(b for b in outer["poll_blocks"] if b.get("saved_pin"))
    first["saved_pin"]["field"] += 1
    if check_poll_progress(outer, {3: QUEUE, 4: RESPONSE})["status"] == "conditional":
        raise AssertionError("cancellation of another field passed")

    outer = coroutine("RouterHandle::send_request")
    done, = [b for b in outer["poll_blocks"] if b.get("result_variant") == "Ready"]
    done.update(kind="goto", successors=[done["block"]])
    if check_poll_progress(outer, {3: QUEUE, 4: RESPONSE})["status"] == "conditional":
        raise AssertionError("nonterminating Ready continuation passed")

    frame = coroutine("speculative_execution::execute")
    choice = check_poll_progress(frame, {3: SELECTION}, one_step=True)
    routes = launch_order(inventory)["paths"]
    for path in routes["paths"]:
        if path["route"] == "spent":
            path["route"] = "launch"
    if retry_rank(choice, routes)["status"] != "unsupported":
        raise AssertionError("a spent timer counted as a launch passed")

    data, reserve = altered_coroutine(inventory, "speculative_execution::execute", "::reserve_retry")
    reserve["args"] = [{"copy": [1, 0]}]
    if launch_order(data)["passed"]:
        raise AssertionError("an unrelated retry counter passed")

    data, reset = altered_coroutine(inventory, "speculative_execution::execute", "Pin::<Ptr>::set")
    reset["args"].reverse()
    if launch_order(data)["passed"]:
        raise AssertionError("an unrelated timer passed")

    data, assign = altered(inventory, "StreamSlots::submit", "SerializedRequest::set_stream")
    assign["args"][1] = {"copy": [1, "*", ".different_id"]}
    if ownership_paths(data)["passed"]:
        raise AssertionError("unrelated ID used during submission passed")

    data, transfer = altered(inventory, "StreamSlots::submit_keyspace", "KeyspaceOrder::register")
    transfer["args"][1] = {"i16": 0}
    if ownership_paths(data)["passed"]:
        raise AssertionError("keyspace access attached to unrelated stream passed")

    # On exhaustion the unsent request must drop along with its permit.
    data, _ = altered(inventory, "StreamSlots::submit", "StreamSlots::allocate")
    unit, = [u for u in data["profiles"][0]["definitions"]
             if u["qualified_name"].endswith("StreamSlots::submit")]
    permit, = [b for b in unit["source_receipt"]["effects"]["blocks"]
               if not b["cleanup"] and b["kind"] == "drop" and b.get("place") == [2]]
    permit.update(kind="goto", successors=[permit["normal"]])
    if ownership_paths(data)["passed"]:
        raise AssertionError("missing permit release after exhaustion passed")

    data, winner = altered(inventory, "StreamSlots::allocate", "stream_slots::won_claim")
    winner["args"].reverse()
    if slot_loops(data)["passed"]:
        raise AssertionError("swapped winning claim inputs passed")

    # Replay the old unbounded recurrence on the same extracted graph.
    data, _ = altered(inventory, "StreamSlots::allocate", "stream_slots::won_claim")
    unit, = [u for u in data["profiles"][0]["definitions"]
             if u["qualified_name"].endswith("StreamSlots::allocate")]
    update, = [s for b in unit["source_receipt"]["effects"]["blocks"]
               for s in b.get("statements", ()) if isinstance(s.get("value"), dict)
               and s["value"].get("operation") == "BitOr"]
    update["value"] = update["value"]["args"][1]
    if slot_loops(data)["passed"]:
        raise AssertionError("forgetting earlier bitmap claims passed")

    data, wake = altered(inventory, "StreamSlots::fail_all", "Waker::wake")
    wake["callee"] = "std::mem::drop"
    if slot_loops(data)["passed"]:
        raise AssertionError("lost shutdown wake passed")

    data, read = altered(inventory, "DefaultRetrySession as policies::retry::retry_policy::RetrySession>::decide_should_retry",
                         "default::retry_read")
    read["args"][0], read["args"][1] = read["args"][1], read["args"][0]
    if decision_paths(data)["passed"]:
        raise AssertionError("interchanged received and required counts passed")

    data, update = altered(inventory, "AllocatedStream::<'_>::poll_response", "Clone::clone_from")
    update["callee"] = "std::mem::drop"
    if ownership_paths(data)["passed"]:
        raise AssertionError("lost waker update passed")

    for suffix in ("OrphanageTracker::remove", "StreamSlots::release"):
        data, retire = altered(inventory, "StreamSlots::complete", suffix)
        retire["args"][1] = {"copy": [1, "*", ".different_id"]}
        if ownership_paths(data)["passed"]:
            raise AssertionError(f"completion forwarded an unrelated ID to {suffix}")

    data, notify = altered(inventory, "StreamSlots::complete", "Waker::wake")
    notify["args"] = [{"move": [3]}]
    if ownership_paths(data)["passed"]:
        raise AssertionError("response consumed as a waker passed")

    data, insert = altered(inventory, "AllocatedStream<'_> as std::ops::Drop>::drop", "OrphanageTracker::insert")
    insert["args"][1] = {"copy": [1, "*", ".different_id"]}
    if ownership_paths(data)["passed"]:
        raise AssertionError("unrelated orphan id passed")


def check_wire_rejections(inventory):
    from wire import wire_paths

    changed, read = altered(inventory, "::read_byte", "::read_array")
    read["constants"] = ["2"]
    if wire_paths(changed)["passed"]:
        raise AssertionError("wrong header width passed")
    changed, assemble = altered(inventory, "::unsigned_vint_decode", "::from_be_bytes")
    assemble["callee"] = "core::num::<impl u64>::from_le_bytes"
    if wire_paths(changed)["passed"]:
        raise AssertionError("little-endian assembly passed")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("inventory", type=Path)
    data = json.loads(parser.parse_args().inventory.read_text())
    if not (slot_loops(data)["passed"] and ownership_paths(data)["passed"] and decision_paths(data)["passed"]):
        raise AssertionError("ordinary inventory failed")
    check_rejections(data)
