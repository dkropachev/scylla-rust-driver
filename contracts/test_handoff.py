"""Exercise omissions and substitutions in production compiler data."""

from copy import deepcopy

from cpp_contracts.rust_frontend.coverage import DependencyGraph

from async_paths import require
from handoff_sources import SELECTED, serial_law
from operation_ledger import check_graph


def rejected(label, check, reason):
    try:
        check()
    except ValueError as error:
        require(reason in str(error), f"unrelated rejection of {label}: {error}")
        return str(error)
    raise AssertionError("accepted " + label)


def controls(profile, trace, bindings, raw, agree):
    helper = trace["definitions"]["lookup"]["id"]
    graph = DependencyGraph(profile)
    reached = graph.closure(graph.roots)
    require(helper not in profile["roots"] and helper in reached, "expected a private lookup")
    broken = dict(profile["definitions"])
    del broken[helper]
    removed = {**profile, "definitions": broken}
    row = next(k for k, r in profile["definitions"].items()
               if k in reached and any(u["kind"] == "indirect-call" for u in r["uses"]))
    edited = deepcopy(profile["definitions"][row])
    edited["uses"] = [u for u in edited["uses"] if u["kind"] != "indirect-call"]
    hidden = {**profile, "definitions": {**profile["definitions"], row: edited}}
    query = deepcopy(raw["query"])
    query["bodies"][SELECTED["execute_raw_with_consistency"]] = query["bodies"][
        "network::connection::Connection::query_raw_with_consistency"]
    return {
        "private_helper": rejected("private lookup", lambda: check_graph(removed), "definition count differs"),
        "hidden_branch": rejected("hidden indirect call", lambda: check_graph(hidden), "missing open boundary"),
        "mismatched_summaries": rejected("query substitution",
            lambda: agree(trace, bindings, {**raw, "query": query}), "prepared and query bodies differ"),
    }


def serial_control(spec, binding):
    wrong = deepcopy(binding["contract"])
    wrong["ensures"][0]["right"]["right"]["right"]["value"] = 8
    return rejected("omitted LocalSerial", lambda: serial_law(spec, binding["source_receipt"], wrong),
                    "wrong discriminant")
