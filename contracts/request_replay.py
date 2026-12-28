"""Checks shared by the Rust proof job and the standalone CI receipt reader."""

import hashlib
import json
import re

from progress_plan import async_premises, environment, library
from selected_contracts import validate_omissions


CASE = "send_request"
JUSTICE = ({"poll3/capacity/" + k for k in ("queue", "delivery", "scheduler")} |
           {"poll3/response/" + k for k in ("acquisition", "delivery", "scheduler", "network",
                                            "detection", "finite-work")})
RECEIPTS = {stage: f"{stage}/progress/{CASE}/report.json" for stage in ("empty", "primed")}


SYNCHRONOUS = ("Serialization, parsing, conversions and destructors return normally. CPU service and "
               "the request adapter's library and liveness premises apply throughout the enclosing call.")
FINITE_WORK = "The synchronous bitmap search reaches a claim or exhaustion in finite work."


def request_premises():
    expected = async_premises()
    nested = {f"poll3/{goal}/{key}": premise for goal in ("capacity", "response")
              for key, premise in expected[goal].items()}
    nested["poll3/response/finite-work"] = environment(FINITE_WORK)
    for phase in ("entry", "3.ready"):
        nested[phase + "/synchronous"] = library(SYNCHRONOUS)
    return nested


def check_witnesses(witnesses):
    validate_omissions(CASE, witnesses, JUSTICE)


def progress_digest(row):
    payload = {k: row[k] for k in ("premises", "omitted", "sources", "certificate")}
    return hashlib.sha256(json.dumps(payload, sort_keys=True, allow_nan=False).encode()).hexdigest()


def validate_request_replay(row):
    if (row["status"] != "conditional" or row["profiles"] != ["dev"]
            or row["source_correspondence"] != "adapter-replayed" or row["model_validity"] != "checked"
            or row["receipts"] != RECEIPTS or row["justice"] != len(JUSTICE)
            or type(row["sources"]) is not int or row["sources"] != 71
            or not re.fullmatch("[0-9a-f]{64}", row["certificate"])):
        raise ValueError("incomplete dev request replay")
    check_witnesses(row["omitted"])
    if (row["premises"] != request_premises()
            or row["digests"] != {stage: progress_digest(row) for stage in RECEIPTS}):
        raise ValueError("changed request replay premises or proof")
