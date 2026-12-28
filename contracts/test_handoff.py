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


def scalar_controls(profile, specs, results, evidence, units, scope):
    """Mutate real receipts and graph edges, even when the deduplicated edge set is unchanged."""
    from operation_ledger import complete_sources
    from scalar_handoff import NAMES, check_calls, check_expansions, cursor
    from scalar_laws import check_contract, check_public

    rows, roots = profile["definitions"], specs["roots"]
    by_name = {rows[key]["name"]: key for key in evidence}
    ids = {area: by_name[name] for area, name in NAMES.items() if name in by_name}
    checked = complete_sources(rows, roots, evidence)
    require(checked.keys() == evidence.keys(), "uncomposed selected scalar")
    failed = {}
    for leaf, callers in (("source-port", ["first-port", "port-method"]),
                          ("token-bias", ["token-shift"]), ("token-scale", ["token-shift"])):
        missing = {k: v for k, v in evidence.items() if k != ids[leaf]}
        remaining = complete_sources(rows, roots, missing)
        lost = checked.keys() - remaining.keys()
        require(lost == {ids[area] for area in (leaf, *callers)}, "incorrect caller propagation " + leaf)
        failed["without_" + leaf] = sorted(lost)

    key = ids["token-shift"]
    binding = results[key]["binding"]
    incomplete = {**binding, "callee_proofs": {}}
    failed["missing_expansion"] = rejected("removed callee proof",
        lambda: check_expansions(rows[key], incomplete, units[key], results, units, scope), "missing callee proof")
    wrong = deepcopy(binding)
    wrong["source_receipt"]["expanded_calls"][0]["arguments"] = wrong["source_receipt"]["expanded_calls"][1]["arguments"]
    failed["arguments"] = rejected("substituted arguments",
        lambda: check_expansions(rows[key], wrong, units[key], results, units, scope), "different callee or arguments")
    wrong = deepcopy(binding["contract"])
    wrong["ensures"][0]["right"]["right"]["right"]["value"] = 1 << 63
    failed["scaling"] = rejected("changed shard result",
        lambda: check_contract("token-shift", binding["source_receipt"], wrong), "different scalar operation")
    failed["public"] = rejected("different public contract",
        lambda: check_public("token-shift", {**roots[key], "success": roots[ids["port-method"]]["success"]}),
        "different public law")
    page, = [k for k, row in rows.items() if row["name"] == "scylla::" + SELECTED["execute_iter"]]
    reachable = DependencyGraph(profile).closure([page])
    require(page not in checked and {key, ids["raw-bytes"]} <= reachable, "missing prepared operation paths")

    key = ids["raw-bytes"]
    source = results[key]["binding"]["source_receipt"]
    row = deepcopy(rows[key])
    removed = row["boundaries"]["calls"].pop(1)
    require(removed["target"] == row["boundaries"]["calls"][0]["target"], "expected repeated slice length")
    failed["error_only"] = rejected("removed short-read length",
        lambda: check_calls("raw-bytes", row, source), "different MIR calls")
    wrong = deepcopy(source)
    error, = [s["value"] for b in wrong["effects"]["blocks"] for s in b["statements"]
              if isinstance(s.get("value"), dict) and s["value"].get("variant") == "TooFewBytesReceived"]
    error["fields"].reverse()
    failed["payload"] = rejected("swapped expected and received",
        lambda: cursor(wrong, profile["invocations"][row["unit"]]), "different cursor outcome")
    return failed
