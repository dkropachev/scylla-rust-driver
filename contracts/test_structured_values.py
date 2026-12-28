"""Require a specific rejection after changing a production compiler transfer."""

from copy import deepcopy

from cpp_contracts.rust_frontend.structured import obligation

from async_paths import require
from structured_values import LAWS, NODE, RESPONSE, TIME
from test_handoff import rejected


def controls(profile):
    def definition(name):
        (key, row), = [(k, r) for k, r in profile["definitions"].items() if r["name"] == name]
        return key, deepcopy(row)

    def reject(case, key, row, reason):
        law = LAWS.get(row["name"], {"kind": "constructor"})
        return rejected(case, lambda: obligation(key, row, law), f"{row['name']} ({key}): {reason}")

    key, row = definition(NODE + "::Untranslatable")
    _, other = definition(NODE + "::Translatable")
    row["structured"]["body"]["aggregate"] = other["structured"]["body"]["aggregate"]
    variant = reject("wrong address variant", key, row, "wrong aggregate variant")

    key, row = definition(TIME + "::MIN")
    block, = row["structured"]["body"]["graph"]["blocks"]
    field, = block["statements"][0]["value"]["fields"]
    field["bits"] -= 1
    constant = reject("wrong timestamp field", key, row, "wrong constant bits")

    key, row = definition(RESPONSE + "::into_non_error_response")
    body = row["structured"]["body"]
    tags = {v["name"]: v["tag"] for v in body["variants"]}
    entry = body["graph"]["blocks"][0]
    error, = [i for i, c in enumerate(entry["cases"]) if c["value"] == tags["Error"]]
    ready, = [c["target"] for c in entry["cases"] if c["value"] == tags["Ready"]]
    require(entry["cases"][error]["target"] != ready, "response arms already alias")
    entry["cases"][error]["target"] = entry["successors"][error] = ready
    success = reject("error sent to success", key, row, "wrong result for Error")
    return dict(variant=variant, constant=constant, error=success)
