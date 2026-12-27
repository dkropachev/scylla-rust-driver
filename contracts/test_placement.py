"""Mutate selected paths after checking compiler receipts and source freshness."""

from copy import deepcopy
from functools import partial

from placement_evidence import (
    CDC, ENCODE, FALLBACK, HASH, KEY, LOC, NEXT, NTS, ORDER, PART, PICK, POLICY, RING,
    HERE, ROOT, encoding, fallback, replicas, ring, source, syntax, vectors,
)


def controls(driver):
    sources, _, bodies, graphs = source(driver)
    check_encoding = partial(encoding, owner=sources[ENCODE]["def_hash"])
    rejected = {}

    def reject(name, check, value, reason):
        try:
            check(value)
        except ValueError as error:
            if reason not in str(error):
                raise
            rejected[name] = str(error)
            return
        raise AssertionError("accepted " + name)

    def replace(name, key, old, new):
        body = bodies[key]
        assert old in body
        reject(name, syntax, {**bodies, key: body.replace(old, new)}, "unexpected " + key)

    replace("bind-order", KEY + "new", "pk_index.sequence", "pk_index.index")
    replace("advance", KEY + "new", "values_iter_offset=pk_index.index+1", "values_iter_offset=pk_index.index")
    replace("terminator", ENCODE, "writer(&[0u8])", "writer(&[1u8])")
    replace("unframed", PART + "calculate_token_for_partition_key", "val_len_u16.to_be_bytes", "val_len_u16.to_le_bytes")
    replace("unsigned-tail", HASH + "finish", "asi8asi64", "asu8asi64")
    replace("lost-block", HASH + "write", "pk_part=rest", "pk_part=&[]")
    replace("minimum", "routing::Token::new", "i64::MAX", "0")
    replace("repeat-host", LOC + "replication_info::ReplicationInfo::simple_strategy_replicas", ".unique()", "")
    replace("extra-rack", LOC + "replication_info::ReplicationInfo::nts_replicas_in_datacenter", "saturating_sub", "saturating_add")
    replace("tablet-gap", LOC + "ReplicaLocator::replicas_for_token", "unwrap_or(&[])", "unwrap()")
    replace("force-routing", POLICY + "::routing_info", "!self.is_token_aware", "false")
    replace("foreign-leader", POLICY + "::leader_to_prefer", "==Some(preferred_dc)", "!=Some(preferred_dc)")
    replace("failover", POLICY + "::is_datacenter_failover_possible", "&&self.permit_dc_failover", "||self.permit_dc_failover")
    replace("rack", POLICY + "::make_sharded_rack_predicate", "==Some(rack)", "!=Some(rack)")
    replace("disabled-pick", PICK, "|node|node.is_enabled()", "|node|true")
    replace("restart", NEXT, "PlanState::PickedNone;None", "PlanState::Created;None")
    replace("duplicate", NEXT, "shard.is_none_or", "shard.is_some_and")

    def calls(graph, name):
        return [b for b in graph["blocks"] if b.get("callee", "").endswith("::" + name)]

    def negative_call(name, key, check, original, altered, reason, closure=None):
        graph = deepcopy(graphs[key])
        body = graph if closure is None else graph["closures"][closure]["effects"]
        call = calls(body, original)[0]
        call["callee"] = call["callee"].removesuffix(original) + altered
        reject(name, check, graph if key == FALLBACK else {**graphs, key: graph}, reason)

    for field, label in enumerate(("owner", "index", "span")):
        graph = deepcopy(graphs[ENCODE])
        (call, value), = [(b, s["value"]["promoted"]) for b in calls(graph, "call_mut")
                          for s in b["statements"] if "promoted" in (s.get("value") or {})]
        if label == "span":
            call["source"]["begin"]["offset"] += 1
        else:
            value[field] = sources[CDC]["def_hash"] if field == 0 else 1
        reject("terminator-" + label, check_encoding, {**graphs, ENCODE: graph}, "wrong key terminator")

    graph = deepcopy(graphs[ENCODE])
    calls(graph, "chain")[0]["args"].reverse()
    reject("reversed-chain", check_encoding, {**graphs, ENCODE: graph}, "wrong component order")
    negative_call("length-endian", ENCODE, check_encoding, "to_be_bytes", "to_le_bytes", "wrong key width")
    negative_call("cdc-endian", CDC, check_encoding, "from_be_bytes", "from_le_bytes", "wrong CDC word")
    negative_call("past-equal", RING, ring, "lt", "le", "lower-bound lap", 0)
    negative_call("shard-input", LOC + "with_computed_shard", ring, "shard_of", "shard_of_source_port", "wrong shard input", 0)
    negative_call("ignore-rack", NTS, replicas, "insert", "remove", "wrong rack")
    graph = deepcopy(graphs[ORDER])
    flag, = [s["value"] for s in graph["closures"][0]["effects"]["blocks"][0]["statements"]
             if s.get("dest") == [0]]
    flag["operation"] = "Ge"
    reject("zero-factor-primary", replicas, {**graphs, ORDER: graph}, "zero-factor primary")

    for i, label in enumerate(("replicas", "connected", "enabled")):
        graph = deepcopy(graphs[FALLBACK])
        check = calls(graph, "is_datacenter_failover_possible")[i]
        switch = graph["blocks"][check["normal"]]
        case, = switch["cases"]
        case["target"], switch["otherwise"] = switch["otherwise"], case["target"]
        switch["successors"].reverse()
        reject("remote-" + label, fallback, graph, "fallback order or locality")

    graph = deepcopy(graphs[FALLBACK])
    calls(graph, "chain")[-1]["args"].reverse()
    reject("enabled-before-replicas", fallback, graph, "fallback order or locality")
    negative_call("down-replica", FALLBACK, fallback, "is_alive", "is_enabled", "wrong liveness gate", 2)
    negative_call("disabled-target", FALLBACK, fallback, "is_enabled", "is_connected", "disabled fallback", 11)
    negative_call("lost-host-marker", FALLBACK, fallback, "insert", "remove", "wrong deduplication key", 15)
    test = (ROOT / "scylla/src/statement/prepared.rs").read_text()
    model = (HERE / "Placement.antt").read_text()
    reject("token-sign", lambda text: vectors(text, model),
           test.replace("-7_806_323_199_459_600_809", "7_806_323_199_459_600_809"), "wrong signed token vector")
    return rejected
