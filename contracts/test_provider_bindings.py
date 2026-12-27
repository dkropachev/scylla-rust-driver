"""Reject changed compiler observations while keeping public spellings unchanged."""

from copy import deepcopy

from cpp_contracts.rust_frontend.origins import method_claim, origin_plan, public_name

from async_paths import require
from provider_bindings import DESERIALIZE, PROVIDERS
from test_handoff import rejected


def controls(profile, aliases, laws, contracts, plan):
    def reject(case, reason, **changes):
        return rejected(case, lambda: origin_plan({**profile, **changes}, aliases, laws, contracts=contracts,
                                                  providers=PROVIDERS, expected=plan), reason)

    results = {}
    defs = profile["definitions"]
    key, row = next((k, v) for k, v in defs.items() if "NodeInfoRow as" in v["name"] and
                    v["expansion"] and v["expansion"][0]["kind"] == DESERIALIZE)
    inputs = deepcopy(profile["invocations"])
    path = "<workspace>/" + row["expansion"][0]["call"]["begin"]["file"]
    files = inputs[row["unit"]]["inputs"]
    require(path in files and files[path] != "0" * 64, "missing derive input")
    files[path] = "0" * 64
    results["input"] = reject("changed derive input", "provider plan differs from replay", invocations=inputs)
    other = plan["aliases"]["MacroNS:scylla::DeserializeValue"]["target"]
    # Substitute the same provider for every output of this invocation.
    site = row["expansion"][0]["site"]
    replaced = dict(defs)
    for owner, item in defs.items():
        if any(frame["site"] == site for frame in item["expansion"]):
            replaced[owner] = deepcopy(item)
            for frame in replaced[owner]["expansion"]:
                if frame["site"] == site:
                    frame["macro"] = other
    results["provider"] = reject("replaced derive", "wrong macro provider", definitions=replaced)
    results["omission"] = reject("omitted expansion", "omitted expansion " + key,
                                  definitions={**defs, key: dict(row, expansion=[])})

    exports = deepcopy(profile["reexports"])
    alias = "TypeNS:scylla::value::Counter"
    binding, = [e for e in exports if public_name(e) == alias]
    binding["target"] = plan["aliases"]["TypeNS:scylla::value::CqlDate"]["target"]
    results["alias"] = reject("same name new type", "wrong public target " + alias, reexports=exports)

    key, = [k for k, m in plan["methods"].items() if m["law"].get("arity") == 1]
    changed = deepcopy(defs[key])
    changed["generated"]["source"]["body"]["tail"]["right"]["literal"] = 1
    results["comparison"] = rejected("wrong row size", lambda: method_claim(changed, laws[changed["name"]]),
                                     "wrong generated comparison")
    key, = [k for k, m in plan["methods"].items() if m["law"].get("variant") == "LocalQuorum"]
    changed = deepcopy(defs[key])
    changed["generated"]["selected"] = changed["generated"]["variants"]["All"]
    results["default"] = rejected("wrong default", lambda: method_claim(changed, laws[changed["name"]]),
                                  "wrong generated variant")
    return results
