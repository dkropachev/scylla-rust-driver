"""Exercise path checks against altered copies of an ordinary scylla inventory."""

import argparse
from copy import deepcopy
import json
from pathlib import Path

from decisions import decision_paths
from ownership import ownership_paths


def check_rejections(inventory):
    def altered(method, suffix):
        original, = [u for u in inventory["profiles"][0]["definitions"]
                     if u["qualified_name"].endswith(method)]
        unit = deepcopy(original)
        data = {"profiles": [{"definitions": [unit if u is original else u
                                             for u in inventory["profiles"][0]["definitions"]]}]}
        block, = [b for b in unit["source_receipt"]["effects"]["blocks"] if b.get("callee", "").endswith(suffix)]
        return data, block

    data, read = altered("DefaultRetrySession as policies::retry::retry_policy::RetrySession>::decide_should_retry",
                         "default::retry_read")
    read["args"][0], read["args"][1] = read["args"][1], read["args"][0]
    if decision_paths(data)["passed"]:
        raise AssertionError("interchanged received and required counts passed")

    data, update = altered("AllocatedStream::<'_>::poll_response", "Clone::clone_from")
    update["callee"] = "std::mem::drop"
    if ownership_paths(data)["passed"]:
        raise AssertionError("lost waker update passed")

    data, insert = altered("AllocatedStream<'_> as std::ops::Drop>::drop", "OrphanageTracker::insert")
    insert["args"][1] = {"copy": [1, "*", ".different_id"]}
    if ownership_paths(data)["passed"]:
        raise AssertionError("unrelated orphan id passed")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("inventory", type=Path)
    data = json.loads(parser.parse_args().inventory.read_text())
    if not (ownership_paths(data)["passed"] and decision_paths(data)["passed"]):
        raise AssertionError("ordinary inventory failed")
    check_rejections(data)
