"""Checks shared by the Rust proof job and the standalone CI receipt reader."""

import hashlib
import json
import re


CASE = "send_request"
JUSTICE = ({"poll3/capacity/" + k for k in ("queue", "delivery", "scheduler")} |
           {"poll3/response/" + k for k in ("acquisition", "delivery", "scheduler", "network",
                                            "detection", "finite-work")})
RECEIPTS = {stage: f"{stage}/progress/{CASE}/report.json" for stage in ("empty", "primed")}


def check_witnesses(witnesses):
    if witnesses.keys() != JUSTICE:
        raise ValueError("incomplete set of omitted-premise controls")
    for name, witness in witnesses.items():
        if (witness["status"] != "violated" or not witness["cycle"]
                or witness["justice"] != sorted(JUSTICE - {name})):
            raise ValueError("missing witness for " + name)


def progress_digest(row):
    payload = {k: row[k] for k in ("premises", "omitted", "sources", "certificate")}
    return hashlib.sha256(json.dumps(payload, sort_keys=True, allow_nan=False).encode()).hexdigest()


def validate_request_replay(row):
    if (row["status"] != "conditional" or row["profiles"] != ["dev"]
            or row["source_correspondence"] != "adapter-replayed" or row["model_validity"] != "checked"
            or row["receipts"] != RECEIPTS or row["justice"] != len(JUSTICE)
            or type(row["sources"]) is not int or row["sources"] <= 0
            or not re.fullmatch("[0-9a-f]{64}", row["certificate"])):
        raise ValueError("incomplete dev request replay")
    check_witnesses(row["omitted"])
    premises = row["premises"]
    if (not JUSTICE <= premises.keys() or any(premises[k]["owner"] != "environment" for k in JUSTICE)
            or any(not p["statement"] for p in premises.values())
            or row["digests"] != {stage: progress_digest(row) for stage in RECEIPTS}):
        raise ValueError("changed request replay premises or proof")
