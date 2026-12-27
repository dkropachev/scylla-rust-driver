"""Negative controls over actual driver MIR and independent unsafe implementations."""

from copy import deepcopy

from cpp_contracts.rust_frontend.loans import check_prefix
from loan_evidence import CLONEABLE, DEREF, PEERS, SCHEMA, adapter, markers, metadata, named
from test_handoff import rejected


def controls(profile):
    names = named(profile)

    def edited(name):
        key = names[name]
        return key, deepcopy(profile["definitions"][key])

    key, row = edited(DEREF)
    w = row["loans"]
    receiver, = w["end"]["args"][0]["move"]
    w["entry"].append({"dead": receiver})
    expired = rejected("expired input", lambda: adapter(key, row), "expired loan")

    key, row = edited(SCHEMA)
    entry = row["loans"]["entry"]
    entry.append({"dest": [0], "value": {"mut": [1, "*", ".schema"]}})
    overlap = rejected("second exclusive access", lambda: check_prefix(key, row), "overlapping mutable access")

    key, row = edited(PEERS)
    fields = row["loans"]["arguments"][0]["layout"]["fields"]
    fields[0]["offset"], fields[2]["offset"] = fields[2]["offset"], fields[0]["offset"]
    offset = rejected("swapped offsets", lambda: metadata(key, row), "different metadata layout")

    missing = dict(profile, unsafe_impls=[i for i in profile["unsafe_impls"] if i["name"] != CLONEABLE])
    removed = rejected("lost marker", lambda: markers(missing, names), "missing or duplicate unsafe implementation")
    return dict(expired=expired, overlap=overlap, offset=offset, removed=removed)
