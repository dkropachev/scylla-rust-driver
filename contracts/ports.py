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


def port_paths(inventory):
    """Check the shard guards, empty cases and all iterator and RNG inputs."""
    from collections import Counter
    from cpp_contracts.shared.schema import canonical_digest
    from ownership import borrow, core, some

    prefix = "routing::sharding::Sharder::"
    units = {u["source_receipt"]["def_path"]: u for u in inventory["profiles"][0]["definitions"]}
    this, shard, bounds = ("arg", 1), ("arg", 2), ("arg", 3)
    inclusive = "ops::RangeInclusive::<Idx>::"
    iterator = "iter::Iterator::"
    limits = ("ref", at(bounds, "*", 0))
    count = core("num::NonZero::<T>::get", at(this, "*", ".nr_shards"))
    valid = ("Lt", shard, ("cast", "u16 as u32", "u32", result(0)))
    panic = ("call", "core", "core::panicking::panic", "string-literal")
    invalid = (count, ("branch", valid, False), panic)
    guard = (count, ("branch", valid, True))
    end = core(inclusive + "end", limits)
    lookup = ("call", "scylla", prefix + "calculate_lowest_port_for_shard_in_range",
              borrow(this), ("cast", "u32 as u16", "u16", shard), borrow(bounds))
    zero = ("usize", 0)

    def stepped(first, last, pos):
        return (core(inclusive + "new", first, at(result(last), "*")), count,
                core("convert::Into::into", result(pos + 1)),
                core(iterator + "step_by", result(pos), result(pos + 2)),
                core("iter::ExactSizeIterator::len", ("ref", result(pos + 3))))

    def random(pos, length):
        choices = ("construct", "std::ops::Range", "Range", zero, result(length))
        return (("call", "rand", "rand::rng"),
                ("call", "rand", "rand::Rng::random_range", ("mut", result(pos)), choices),
                ("drop", result(pos)))

    draw = guard + (core(inclusive + "start", limits), end, lookup, core("ops::Try::branch", result(4)))
    absent = draw + (("branch", result(5), "Break"),
                     core("ops::FromResidual::from_residual", at(result(5), "Break", 0)),
                     ("return", result(7)))
    choose = draw + (("branch", result(5), "Continue"),) + stepped(at(result(5), "Continue", 0), 3, 7)
    positive = ("Gt", result(11), zero)
    empty = choose + (("branch", positive, False), panic)
    picked = choose + (("branch", positive, True),) + random(13, 11) + (
        core(iterator + "nth", ("mut", result(10)), result(14)),
        core("option::Option::<T>::unwrap", result(16)), ("return", some(result(17))),
    )
    scan = guard + (end, lookup)
    none = scan + (("branch", result(3), "None"), core("iter::empty"),
                   ("return", ("construct", "itertools::Either", "Right", result(5))))
    ports = scan + (("branch", result(3), "Some"),) + stepped(at(result(3), "Some", 0), 2, 5)
    rotated = ports + random(10, 9) + (
        core("clone::Clone::clone", ("ref", result(8))),
        core(iterator + "skip", result(13), result(11)),
        core(iterator + "take", result(8), result(11)),
        core(iterator + "chain", result(14), result(15)),
        ("return", ("construct", "itertools::Either", "Left", result(16))),
    )
    checks = []
    for name, paths in (("draw_source_port_for_shard_from_range", [invalid, absent, empty, picked]),
                        ("iter_source_ports_for_shard_from_range", [invalid, none, rotated])):
        unit = units[prefix + name]
        graph = unit["source_receipt"]["effects"]
        observed = trace_effects(graph)
        matched = (Counter(p["events"] for p in observed["paths"]) == Counter(paths)
                   and all(b["def_hash"] == units[b["callee"]]["source_receipt"]["def_hash"]
                           for b in graph["blocks"] if b.get("crate") == "scylla"))
        checks.append({"method": name, "target_id": unit["target_id"], "fingerprint": unit["unit_fingerprint"],
                       "graph": observed["graph_fingerprint"], "path_digest": canonical_digest(observed["paths"]),
                       "paths": len(observed["paths"]), "passed": matched})
    return {"checks": checks, "passed": all(c["passed"] for c in checks)}


def verify_ports(root, lock, output, tools):
    from cpp_contracts.verification.temporal import ModelClaim, verify_safety_model

    premises = {
        "first": "The first candidate satisfies the production offset and remainder contracts.",
        "bounds": "The shard is below the nonzero shard count. The stepped case has first <= end.",
        "step": "The inclusive iterator has length (end - first) / count + 1 and step count.",
        "rand": "random_range returns an index in the requested half-open interval.",
        "iter": "Clone preserves the sequence. nth, skip, take and chain use zero-based indices.",
    }
    theorems = {
        "minimal": "No smaller eligible port exists at or above start.",
        "stepped": "Each stepped port lies in range and preserves the remainder.",
        "too_far": "The first index beyond the sequence exceeds the inclusive end.",
        "covered": "Every eligible port from first through end occurs at its quotient offset.",
        "distinct": "Distinct ordered indices give strictly increasing ports.",
        "index_valid": "A random pivot gives a port within bounds on the same shard.",
        "before_wrap": "The skipped suffix selects indices below the length.",
        "before_covers": "Every index at or after the pivot occurs in the suffix.",
        "after_wrap": "The prefix before the pivot lies within bounds.",
        "separated": "The two halves do not overlap.",
    }
    return verify_safety_model(
        root / "contracts/Ports.antt", [ModelClaim(k, v, premises, {}) for k, v in theorems.items()],
        lock, output, tools, context=[__file__, root / "scylla/src/routing/sharding.rs"],
    )
