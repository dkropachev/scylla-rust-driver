"""Check the production port-range adapter around the two arithmetic contracts."""

from cpp_contracts.rust_frontend.effects import at, result, trace_effects


def range_path(inventory):
    module = "routing::sharding::"
    units = {u["source_receipt"]["def_path"]: u for u in inventory["profiles"][0]["definitions"]}
    method = units[module + "Sharder::calculate_lowest_port_for_shard_in_range"]
    graph = method["source_receipt"]["effects"]
    observed = trace_effects(graph)
    port_range = ("ref", at(("arg", 3), "*", 0))
    expected = (
        ("call", "core", "std::ops::RangeInclusive::<Idx>::start", port_range),
        ("call", "core", "std::ops::RangeInclusive::<Idx>::end", port_range),
        ("call", "core", "std::num::NonZero::<T>::get", at(("arg", 1), "*", ".nr_shards")),
        ("call", "scylla", module + "first_candidate", at(result(0), "*"), ("arg", 2), result(2)),
        ("call", "scylla", module + "within_range", result(3), at(result(1), "*")),
        ("call", "core", "core::bool::<impl bool>::then_some", result(4),
         ("cast", "u32 as u16", "u16", result(3))),
        ("return", result(5)),
    )
    matched = ([p["events"] for p in observed["paths"]] == [expected]
               and all(b["def_hash"] == units[b["callee"]]["source_receipt"]["def_hash"]
                       for b in graph["blocks"] if b.get("crate") == "scylla"))
    return {"scope": "normal MIR range adapter, symbolic calls", "requires": "shard < nr_shards",
            "target_id": method["target_id"], "fingerprint": method["unit_fingerprint"], "passed": matched}
