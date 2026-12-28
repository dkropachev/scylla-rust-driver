"""Targeted stale-evidence controls using emitted driver specializations."""

from copy import deepcopy

from cpp_contracts.rust_frontend.specialization import copy_claim, shim_claim

from async_paths import require

POLL = "scylla::<client::pager::TypedRowStream<RowT> as futures::Stream>::poll_next"


def controls(profile, plan):
    from test_handoff import rejected

    instances = profile["instances"]
    key, = [k for k, row in profile["definitions"].items() if row["name"] == POLL]
    generic = plan["generics"][key]
    require("RowT: deserialize::DeserializeOwnedRow" in generic["parameters"]["bounds"],
            "unexpected row stream bound")
    chosen = []
    for row_type in ("NodeInfoRow", "LocalNodeInfoRow"):
        arg = f"[cluster::metadata::fetching::{row_type}]"
        copy, = [k for k in generic["copies"] if instances[k]["args"] == arg]
        proof = plan["copies"][copy]
        require(proof["rule"] == "specialize" and any(c in instances for c in proof["callers"]),
                "missing typed stream copy or its caller")
        chosen.append(copy)
    first, second = chosen
    require(plan["copies"][first]["substitution"] != plan["copies"][second]["substitution"],
            "different driver rows share substitutions")

    definition = profile["definitions"][key]
    wrong = deepcopy(definition)
    wrong["parameters"]["bounds"].pop()
    changed = deepcopy(instances[first])
    changed["specialization"] = instances[second]["specialization"]
    shims = [k for k, row in plan["shims"].items()
             if row["kind"] == "once" and row.get("emitted") and row["callers"]]
    shim = shims[0]
    replacement = next(k for k in shims if plan["shims"][k]["target"] != plan["shims"][shim]["target"])
    swapped = deepcopy(instances[shim])
    swapped["specialization"]["call"]["actual"] = plan["shims"][replacement]["target"]
    return dict(
        row_types=chosen, shim=shim,
        bound=rejected("removed DeserializeOwnedRow", lambda: copy_claim(first, instances[first], wrong),
                       first + ": changed generic schema"),
        substitution=rejected("swapped row copy", lambda: copy_claim(first, changed, definition),
                              first + ": wrong specialization"),
        target=rejected("swapped FnOnce target", lambda: shim_claim(shim, swapped, instances),
                        shim + ": wrong shim target"))
