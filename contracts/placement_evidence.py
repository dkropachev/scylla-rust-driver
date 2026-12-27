"""Match normal routing paths independently of the AnTT models."""

from hashlib import sha256
from itertools import product
from pathlib import Path
import re

from cpp_contracts.rust_frontend.effects import at, result, trace_effects
from cpp_contracts.rust_frontend.refinement import rust_source

from async_paths import require

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
LOC = "routing::locator::"
RING = LOC + "token_ring::TokenRing::<ElemT>::ring_range_full"
NTS = "<" + LOC + "replication_info::NtsReplicasInDatacenterIterator<'a, I> as std::iter::Iterator>::next"
ORDER = "<" + LOC + "ReplicasOrderedNTSIterator<'a> as std::iter::Iterator>::next"
KEY = "statement::prepared::PartitionKey::<'ps>::"
ENCODE = KEY + "write_encoded_partition_key"
PART = "routing::partitioner::"
HASH = "<" + PART + "Murmur3PartitionerHasher as " + PART + "PartitionerHasher>::"
CDC = HASH.replace("Murmur3", "CDC") + "write"
LB = "policies::load_balancing::"
POLICY = LB + "default::DefaultPolicy"
PICK = f"<{POLICY} as {LB}LoadBalancingPolicy>::pick"
FALLBACK = PICK.removesuffix("pick") + "fallback"
NEXT = "<" + LB + "plan::Plan<'a> as std::iter::Iterator>::next"
ITER = "std::iter::Iterator::"
A, B, C = (("arg", i) for i in (1, 2, 3))
ZERO = ("usize", 0)
NONE = ("construct", "std::option::Option", "None")


def ref(origin, *fields):
    return ("ref", at(origin, *fields))


def paths(graph, size):
    result = trace_effects(graph, stop_at_backedge=True, budget=100000)
    rows = result["paths"]
    require(result["status"] == "observed" and len(rows) == size, "unexpected routing paths")
    for p in rows:
        require(not p.get("changed"), "loop changed a live origin")
    return rows


def events(graph, size=1):
    return [row["events"] for row in paths(graph, size)]


def closure(graph, index=0):
    return graph["closures"][index]["effects"]


def source(driver):
    require(driver["source_dirty"] is False and driver["source_revision"]
            and driver["profiles"][0]["id"] == "rust-dev", "need clean ordinary rust-dev inventory")
    units = {u["source_receipt"]["def_path"]: u for u in driver["profiles"][0]["definitions"]}
    sources, bodies, graphs, edges = {}, {}, {}, []
    for row in (HERE / "placement_sources.tsv").read_text().splitlines():
        name, digest = row.split("\t")
        unit = units[name]
        src = rust_source(driver, unit)
        lo, hi = [unit["source"][k] for k in ("begin", "end")]
        require(unit["qualified_name"] == "scylla::" + name and lo["file"] == hi["file"]
                and lo["file"].startswith("scylla/src/"), "wrong routing definition")
        body = (ROOT / lo["file"]).read_bytes().replace(b"\r\n", b"\n")[lo["offset"]:hi["offset"]]
        require(sha256(body).hexdigest() == src["source_sha256"] == digest, "review routing change in " + name)
        sources[name] = src
        bodies[name] = re.sub(r"\s+", "", re.sub(r"//[^\n]*", "", body.decode()))
        graphs[name] = unit["source_receipt"].get("effects")

    # A changed overload or aliased import can preserve the text at a call site.
    for name in sources:
        for dep in units[name]["dependencies"]:
            callee = dep["qualified_name"].removeprefix("scylla::")
            if callee in sources:
                require(dep["kind"] == "internal" and dep["target_id"] == sources[callee]["target_id"],
                        "wrong dependency identity for " + callee)
                edges.append((name, callee))
        graph = graphs[name]
        if graph:
            for c in graph["closures"]:
                for block in (c.get("effects") or {}).get("blocks", []):
                    callee = block.get("callee")
                    if block.get("crate") == "scylla" and callee in sources:
                        require(block["def_hash"] == sources[callee]["def_hash"], "wrong closure target")
                        edges.append((name, callee))
    for caller, callees in (
        (KEY + "calculate_token", (ENCODE,)), (ENCODE, (KEY + "iter",)),
        (LOC + "with_computed_shard", ("routing::sharding::Sharder::shard_of",)),
        (POLICY + "::nonfiltered_replica_set", (LOC + "ReplicaLocator::replicas_for_token",)),
        (PICK, (POLICY + "::pick_node", POLICY + "::pick_replica", POLICY + "::leader_to_prefer")),
        (FALLBACK, (POLICY + "::maybe_shuffled_replicas", POLICY + "::preferred_node_set")),
        (ORDER, (LOC + "ReplicaLocator::get_network_strategy_replicas", LOC + "with_computed_shard")),
        (NEXT, (LB + "plan::Plan::<'a>::with_random_shard_if_unknown",)),
    ):
        require(all((caller, target) in edges for target in callees), "missing routing dependency for " + caller)
    return sources, edges, bodies, graphs


def encoding(graphs, owner):
    # The promotion identifies the operand. Its value is established by
    # the call span in the reviewed body, since MIR omits the initializer.
    terminator = ("promoted", owner, 0)
    calls = [b for b in graphs[ENCODE]["blocks"] if b.get("callee") == "std::ops::FnMut::call_mut"
             and any((s.get("value") or {}).get("promoted") == [owner, 0] for s in b["statements"])]
    require(len(calls) == 1, "wrong key terminator origin")
    call, = calls
    lo, hi = call["source"]["begin"], call["source"]["end"]
    require(lo["file"] == hi["file"] == "scylla/src/statement/prepared.rs"
            and (ROOT / lo["file"]).read_bytes().replace(b"\r\n", b"\n")[lo["offset"]:hi["offset"]]
            == b"writer(&[0u8])", "wrong key terminator")
    writer = ("mut", at(B, "*"))
    value = ref(result(11), "Some", 0, "*")

    def emit(origin, unsize=False):
        buf = ("cast", "PointerCoercion(Unsize, Implicit)", "&[u8]", origin) if unsize else origin
        return ("call", "core", "std::ops::FnMut::call_mut", writer, ("tuple", buf))

    rows = paths(graphs[ENCODE], 5)
    loop, = [row for row in rows if not row["returned"]]
    e = loop["events"]
    require(loop["restart"] == 11 and e[6:12] == (
        ("call", "core", "std::iter::once", at(result(2), "Some", 0)),
        ("call", "core", "std::iter::once", at(result(4), "Some", 0)),
        ("call", "core", ITER + "chain", result(6), result(7)),
        ("call", "core", ITER + "chain", result(8), result(1)),
        ("call", "core", "std::iter::IntoIterator::into_iter", result(9)),
        ("call", "core", ITER + "next", ("mut", result(10))),
    ), "wrong component order")
    require(e[13:15] == (("call", "core", "core::slice::<impl [T]>::len", value),
                         ("call", "core", "std::convert::TryInto::try_into", result(13)))
            and e[17:] == (
                ("branch", result(16), "Continue"),
                ("call", "core", "core::num::<impl u16>::to_be_bytes", at(result(16), "Continue", 0)),
                emit(ref(result(18)), True), emit(value), emit(ref(terminator, "*"), True),
            ), "wrong key width, byte order or component")
    require(sorted(len(p["events"]) for p in rows if p["returned"]) == [5, 8, 14, 20]
            and any(p["events"][6:7] == (emit(ref(result(2), "Some", 0, "*")),) for p in rows)
            and any(p["events"][:17] == e[:17] and p["events"][17] == ("branch", result(16), "Break")
                    and p["events"][18][2] == "std::ops::FromResidual::from_residual" for p in rows),
            "single key or overlong component")
    graph = graphs[KEY + "calculate_token"]
    success, = [p for p in events(graph, 2) if p[3][-1] == "Continue"]
    require(success[0] == ("call", "scylla", PART + "Partitioner::build_hasher", ref(B, "*"))
            and success[1][2:4] == (ENCODE, ref(A, "*")) and success[1][4][1][2] == ("mut", result(0))
            and events(closure(graph))[0][0] == ("call", "scylla", PART + "PartitionerHasher::write",
                                                  ("mut", at(A, "*", 0, "*")), ref(B, "*"))
            and success[4] == ("call", "scylla", PART + "PartitionerHasher::finish", ref(result(0))),
            "hashing a different key")
    complete, = [p for p in events(graphs[CDC], 3) if len(p) == 15]
    state = at(A, "*", ".state")
    require(complete[10:13] == (
        ("branch", ("Eq", at(state, "Feeding", ".len"), ("usize", 8)), True),
        ("call", "core", "core::num::<impl i64>::from_be_bytes", at(state, "Feeding", ".buf")),
        ("call", "scylla", "routing::Token::new", result(11)),
    ), "wrong CDC word")
    return dict(component_loop=e, token=success, cdc=complete)


def ring(graphs):
    graph = graphs[RING]
    seq, = events(graph)
    require(events(closure(graph)) == [(("call", "core", "std::cmp::PartialOrd::lt",
                                         ref(B, "*", 0), ref(A, "*", 0, "*")), ("return", result(0)))]
            and seq[1] == ("call", "core", "core::slice::<impl [T]>::partition_point",
                           ref(result(0), "*"), ("closure", RING + "::{closure#0}", ref(B)))
            and seq[2][-1] == ("construct", "std::ops::RangeFrom", "RangeFrom", result(1))
            and seq[6:] == (("call", "core", ITER + "chain", result(3), result(5)),
                            ("call", "alloc", "std::vec::Vec::<T, A>::len", ref(A, "*", ".ring")),
                            ("call", "core", ITER + "take", result(6), result(7)), ("return", result(8))),
            "not a lower-bound lap")
    graph = graphs[LOC + "with_computed_shard"]
    s, = events(graph)
    require(s[2][-1][-1] == ref(B) and s[3][-2:] == (result(2), ("u32", 0))
            and s[4] == ("return", ("tuple", A, result(3)))
            and events(closure(graph)) == [(("call", "scylla", "routing::sharding::Sharder::shard_of",
                                              ref(B), at(A, 0, "*")), ("return", result(0)))],
            "wrong shard input")
    return dict(lap=seq, shard=s)


def replicas(graphs):
    left = at(A, "*", ".replicas_left_to_find")
    budget = at(A, "*", ".acceptable_repeats")
    racks = at(A, "*", ".used_racks")
    stop = ("return", NONE)
    first = ("branch", ("Eq", left, ZERO), False)
    start = (first, ("call", "core", "std::iter::IntoIterator::into_iter",
                     ("mut", at(A, "*", ".unique_dc_ring_nodes_iter"))),
             ("call", "core", ITER + "next", ("mut", result(1))))
    candidate = ref(result(2), "Some", 0, "*")
    tree = "std::collections::BTreeSet::<T, A>::"
    test = start + (("branch", result(2), "Some"), ("call", "core", "std::ops::Deref::deref", candidate),
                    ("call", "core", "std::option::Option::<T>::as_deref", ref(result(4), "*", ".rack")),
                    ("call", "alloc", tree + "contains", ref(racks), ref(result(5))))
    repeated = test + (("branch", result(6), True),)

    def spend(field):
        sub = ("SubWithOverflow", field, ("usize", 1))
        return (("assert", at(sub, 1), False), ("write", field, at(sub, 0)))

    accept = spend(left) + (("return", ("construct", "std::option::Option", "Some", candidate)),)
    gate = ("Gt", budget, ZERO)
    rows = paths(graphs[NTS], 5)
    require({(r.get("restart"), r["events"]) for r in rows} == {
        (None, (("branch", first[1], True), stop)),
        (None, start + (("branch", result(2), "None"), stop)),
        (2, repeated + (("branch", gate, False),)),
        (None, repeated + (("branch", gate, True),) + spend(budget) + accept),
        (None, test + (("branch", result(6), False), ("call", "alloc", tree + "insert",
                                                     ("mut", racks), result(5))) + accept),
    }, "wrong rack, repeat budget or replica count")
    graph = graphs[ORDER]
    e, = [p for p in events(graph, 13) if p[0][-1] == "FreshForPick" and len(p) == 16]
    require(events(closure(graph)) == [(("return", ("Gt", at(B, "*"), ZERO)),)]
            and e[9][-1] == ref(result(7), "*", ".datacenter", "Some", 0)
            and e[10][2:4] == ("std::option::Option::<T>::is_some_and", result(9))
            and e[11] == ("branch", result(10), True)
            and e[14] == ("call", "scylla", LOC + "with_computed_shard",
                          ref(result(5), "Some", 0, "*"), at(A, "*", ".token")),
            "zero-factor primary or wrong token")
    return dict(nts=rows, primary=e)


def _predicate(index, *captures):
    return ("closure", FALLBACK + "::{closure#" + str(index) + "}", *captures)


def _predicates(graph):
    # Distinguish shard-aware replicas, live nodes and the last-resort
    # enabled (possibly down) nodes. The last filter reserves both keys.
    for i in (0, 1, 2, 3, 5, 7, 9):
        shard = ("construct", "std::option::Option", "Some", C) if i < 4 else NONE
        require(events(closure(graph, i)) == [(("call", "scylla", POLICY + "::is_alive", ref(B, "*"), shard),
                                               ("return", result(0)))], "wrong liveness gate")
    for i in (11, 13):
        require(events(closure(graph, i)) == [(("call", "core", "std::ops::Deref::deref", ref(B, "*", "*")),
                                               ("call", "scylla", "cluster::node::Node::is_enabled", ref(result(0), "*")),
                                               ("return", result(1)))], "disabled fallback")
    for i in (4, 6, 8, 10, 12, 14):
        target = (at(B, 0), ("construct", "std::option::Option", "Some", at(B, 1))) if i == 4 else (B, NONE)
        require(events(closure(graph, i)) == [(("return", ("tuple", *target)),)], "wrong shard hint")
    shard = at(B, "*", 1)
    test = ("call", "core", "std::option::Option::<T>::is_some", ref(shard))

    def insert(i, key):
        return (("call", "core", "std::ops::Deref::deref", ref(B, "*", 0, "*")),
                ("call", "std", "std::collections::HashSet::<T, S, A>::insert", ("mut", at(A, "*", 0)),
                 ("tuple", at(result(i), "*", ".host_id"), key)))

    require(set(events(closure(graph, 15), 2)) == {
        (test, ("branch", result(0), True), *insert(2, NONE), *insert(4, shard), ("return", result(5))),
        (test, ("branch", result(0), False), *insert(2, shard), ("return", result(3))),
    }, "wrong deduplication key")


def _groups(e, lwt):
    """Recover the returned iterator tree, following each chain operand to its source."""
    ts = ref(result(0), ".token_with_keyspace", "Some", 0)
    table = ref(B, "*", ".table", "Some", 0, "*")
    info = ref(result(0))
    local, = [result(i) for i, c in enumerate(e) if c[:3] == ("call", "scylla", POLICY + "::preferred_node_set")]
    global_, = [result(i) for i, c in enumerate(e)
                if c[:3] == ("call", "scylla", LOC + "ReplicaLocator::unique_nodes_in_global_ring")]
    require(e[local[1]][3:] == (ref(A, "*"), ref(C, "*"), info), "wrong local snapshot")
    labels = {ref(local, "*"): "local", ref(global_, "*"): "global"}

    def collect(src):
        if src[:2] == ("construct", "itertools::Either"):
            return collect(src[3])
        require(src[0] == "result", "unresolved fallback input")
        call = e[src[1]]
        require(call[0] == "call", "unexpected plan origin")
        name, args = call[2], call[3:]
        if name == "std::iter::empty":
            return ()
        if name == ITER + "chain":
            return collect(args[0]) + collect(args[1])
        if name == "std::iter::IntoIterator::into_iter":
            return collect(args[0])
        if name == POLICY + "::leader_to_prefer":
            require(args == (ref(A, "*"), ref(B, "*"), ts, info, _predicate(0), ref(C, "*"), table),
                    "wrong leader inputs")
            return ("leader",)
        if name == POLICY + "::maybe_shuffled_replicas":
            scope = args[2][2]
            role = {"DatacenterAndRack": 1, "Datacenter": 2, "Any": 3}[scope]
            require(args[:2] == (ref(A, "*"), ts) and args[3:] == (
                _predicate(role), ref(C, "*"),
                ("construct", LB + "default::StatementType", "Lwt" if lwt else "NonLwt"), table),
                "wrong replica inputs")
            return (scope,)
        if name == POLICY + "::round_robin_nodes":
            label = labels[args[1]]
            if args[2][0] == "result":
                origin = e[args[2][1]]
                require(label == "local" and origin[2:4] == (POLICY + "::make_rack_predicate", _predicate(5))
                        and origin[4][2] == "DatacenterAndRack", "wrong rack selection")
                return ("rack",)
            require(args[2] == _predicate(7 if label == "local" else 9), "wrong node predicate")
            return (label,)
        if name == ITER + "filter":
            nodes = e[args[0][1]]
            require(nodes[2] == "core::slice::<impl [T]>::iter", "unfiltered node list")
            label = labels[nodes[3]]
            require(args[1] == _predicate(11 if label == "local" else 13), "wrong enabled filter")
            return ("enabled-" + label,)
        if name == ITER + "map":
            groups = collect(args[0])
            index = {"leader": 4, "rack": 6, "local": 8, "global": 10,
                     "enabled-local": 12, "enabled-global": 14}[groups[0]]
            require(args[1] == _predicate(index), "wrong target projection")
            return groups
        raise ValueError("unrecognized fallback input " + name)

    last = e[-1][1]
    while last[0] == "cast":
        last = last[-1]
    require(last == result(len(e) - 2) and e[-2][2] == "std::boxed::Box::<T>::new", "different plan returned")
    wrapper = e[e[-2][3][1]]
    latency = wrapper[2] == LB + "default::latency_awareness::LatencyAwareness::wrap"
    filt = e[wrapper[-1][1]] if latency else wrapper
    require(filt[2] == ITER + "filter" and filt[4][:2] == _predicate(15)
            and e[filt[4][2][1]][2] == "std::collections::HashSet::<T>::new", "plan bypassed deduplication")
    return collect(filt[3]), latency


def fallback(graph):
    _predicates(graph)
    rows = paths(graph, 1392)
    plans = {}
    for row in rows:
        e = row["events"]
        require(e[0] == ("call", "scylla", POLICY + "::routing_info", ref(A, "*"), ref(B, "*"), ref(C, "*"))
                and e[1] == ("call", "scylla", LB + "RoutingInfo::<'_>::should_route_as_lwt", ref(B, "*"))
                and e[2][:2] == ("branch", result(1)) and e[3][:2] == ("branch", at(result(0), ".token_with_keyspace")),
                "different routing inputs")
        lwt = e[2][2]
        if e[3][2] == "Some":
            require(e[4][:2] == ("branch", at(B, "*", ".table")), "wrong routing table")
            availability = "routed" if e[4][2] == "Some" else "no-table"
        else:
            availability = "no-key"
        pref = at(result(0), ".preference", "*")
        locations = {c[2] for c in e if c[:2] == ("branch", pref)}
        fail, any_dc = set(), set()
        for i, c in enumerate(e):
            if c[0] != "call":
                continue
            if c[2] == POLICY + "::is_datacenter_failover_possible":
                require(c[3:] == (ref(A, "*"), ref(result(0))) and e[i + 1][:2] == ("branch", result(i)),
                        "wrong failover input")
                fail.add(e[i + 1][2])
            if c[2] == "routing::NodeLocationPreference::datacenter":
                require(c[3] == ref(pref) and e[i + 1][2:] == ("std::option::Option::<T>::is_none", ref(result(i)))
                        and e[i + 2][:2] == ("branch", result(i + 1)), "wrong preference")
                any_dc.add(e[i + 2][2])
        # MIR treats repeated immutable reads and pure calls independently.
        # Only discard inconsistent valuations. Require the full feasible
        # product below, including no token, deferred selection and no DC.
        if len(locations) > 1 or len(fail) > 1:
            continue
        location, = locations
        remote, = fail
        if (location == "Any" and remote) or (any_dc and any_dc != {location == "Any"}):
            continue
        groups, latency = _groups(e, lwt)
        expected = []
        if availability == "routed":
            expected.append("leader")
            if location == "DatacenterAndRack":
                expected.append("DatacenterAndRack")
            if location != "Any":
                expected.append("Datacenter")
            if remote or location == "Any":
                expected.append("Any")
        if location == "DatacenterAndRack":
            expected.append("rack")
        expected.append("local")
        if remote:
            expected.append("global")
        expected.append("enabled-local")
        if remote:
            expected.append("enabled-global")
        require(groups == tuple(expected), "fallback order or locality")
        key = (availability, location, remote, lwt, latency)
        require(key not in plans, "ambiguous plan branch")
        plans[key] = groups

    required = {key for key in product(("no-key", "no-table", "routed"), ("Any", "Datacenter", "DatacenterAndRack"),
                                       (True, False), (True, False), (True, False))
                if not (key[1] == "Any" and key[2])}
    require(plans.keys() == required, "incomplete plan coverage")
    return [{"input": key, "groups": groups} for key, groups in plans.items()]


def syntax(bodies):
    """Interpret operations without complete effects, inside pinned whole bodies."""
    def ordered(name, *parts):
        rest = bodies[name]
        for part in parts:
            _, found, rest = rest.partition(part)
            require(found, "unexpected " + name + " near " + part)

    ordered(KEY + "new", "values_iter=bound_values.iter()", "values_iter_offset=0;",
            "forpk_indexinprepared_metadata.pk_indexes.iter().copied(){",
            "values_iter.nth((pk_index.index-values_iter_offset)asusize).ok_or_else(",
            "ifletRawValue::Value(v)=next_val{", "pk_values[pk_index.sequenceasusize]=Some((v,spec));",
            "values_iter_offset=pk_index.index+1;")
    ordered(ENCODE, "writer(&v_len_u16.to_be_bytes());writer(value);writer(&[0u8]);")
    ordered(PART + "calculate_token_for_partition_key", "element_count()==1", "partitioner_hasher.write(val);",
            "filter_map(|rv|rv.as_value())", "val.len().try_into()", "partitioner_hasher.write(&val_len_u16.to_be_bytes());",
            "partitioner_hasher.write(val);partitioner_hasher.write(&[0u8]);", "partitioner_hasher.finish()")
    ordered(HASH + "write", "self.total_len%Self::BUF_CAPACITY", "self.total_len+=pk_part.len();",
            "copy_from_slice(&pk_part[..to_write]);pk_part=&pk_part[to_write..];",
            "Self::fetch_16_bytes_from_buf(&self.buf);self.hash_16_bytes(k1,k2);buf_len=0;",
            "pk_part.split_first_chunk::<{Self::BUF_CAPACITY}>()", "Self::fetch_16_bytes_from_buf(block);",
            "self.hash_16_bytes(k1,k2);pk_part=rest;", "self.buf[buf_len..buf_len+to_write].copy_from_slice(&pk_part[..to_write]);")
    ordered(HASH + "finish", "k2^=Wrapping(self.buf[i]asi8asi64)<<((i-8)*8);",
            "k1^=Wrapping(self.buf[i]asi8asi64)<<(i*8);", "h1^=Wrapping(self.total_lenasi64);",
            "h2^=Wrapping(self.total_lenasi64);", "h1+=h2;h2+=h1;h1=Self::fmix(h1);h2=Self::fmix(h2);",
            "h1+=h2;h2+=h1;Token::new((((h2.0asi128)<<64)|h1.0asi128)asi64)")
    ordered("routing::Token::new", "ifvalue==i64::MIN{i64::MAX}else{value}")
    ordered(LOC + "replication_info::ReplicationInfo::simple_strategy_replicas",
            "cmp::min(replication_factor,self.unique_nodes_in_global_ring.len())",
            "self.global_ring.ring_range(token).unique().take(num_to_take)")
    ordered(LOC + "replication_info::ReplicationInfo::nts_replicas_in_datacenter",
            "self.datacenters.get(datacenter_name).unwrap_or(&EMPTY_DATACENTER_NODES)",
            "cmp::min(replication_factor,dc_lb_data.unique_nodes_in_dc_ring.len())",
            "dc_lb_data.dc_ring.ring_range(token).unique()", "acceptable_repeats:replication_factor.saturating_sub(dc_lb_data.rack_count)")
    ordered(LOC + "ReplicaLocator::replicas_for_token", "tablets_for_table(table_spec)",
            "dc_replicas_for_token(token,datacenter).unwrap_or((&[],&[]))",
            "tablets.replicas_for_token(token).unwrap_or(&[])", "matchstrategy{",
            "self.get_simple_strategy_replicas(token,*replication_factor)",
            "self.get_network_strategy_replicas(token,dc,*repfactor)",
            "ReplicaSetInner::ChainedNTS", "Strategy::SimpleStrategy{replication_factor:1,}")
    ordered(POLICY + "::routing_info", "if!self.is_token_aware{routing_info.token_with_keyspace=None;}")
    ordered(POLICY + "::preferred_node_set",
            "unique_nodes_in_datacenter_ring(preferred_datacenter).unwrap_or(&[])",
            "else{cluster.replica_locator().unique_nodes_in_global_ring()")
    ordered(POLICY + "::nonfiltered_replica_set", "letdatacenter=replica_location.datacenter();",
            "replicas_for_token(ts.token,&ts.keyspace.strategy,datacenter,table_spec,)")
    ordered(POLICY + "::is_datacenter_failover_possible",
            "{routing_info.preference.datacenter().is_some()&&self.permit_dc_failover}")
    ordered(POLICY + "::leader_to_prefer", "if!Self::should_route_to_leader(query,ts.keyspace){returnNone;}",
            "tablet_leader_for_token(table_spec,ts.token)?;", "if!predicate(host,shard){returnNone;}",
            "host.datacenter.as_deref()==Some(preferred_dc)||self.is_datacenter_failover_possible(routing_info)")
    for method, args in (("make_rack_predicate", "node"), ("make_sharded_rack_predicate", "node,shard")):
        ordered(POLICY + "::" + method, "predicate(" + args + ")&&node.rack.as_deref()==Some(rack)")
    gate = "self.is_datacenter_failover_possible(&routing_info){"
    ordered(PICK, "self.leader_to_prefer(query,ts,&routing_info,", "self.pick_replica(ts,NodeLocationCriteria::DatacenterAndRack(dc,rack),",
            "self.pick_replica(ts,NodeLocationCriteria::Datacenter(dc),", "routing_info.preference.datacenter().is_none()||" + gate,
            "self.pick_replica(ts,NodeLocationCriteria::Any,", "letlocal_nodes=self.preferred_node_set(cluster,&routing_info);",
            "self.pick_node(local_nodes,rack_predicate)", "self.pick_node(local_nodes,|node|(self.pick_predicate)(node,None))",
            gate, "self.pick_node(all_nodes,|node|(self.pick_predicate)(node,None))",
            "self.pick_node(local_nodes,|node|node.is_enabled())", gate, "self.pick_node(all_nodes,|node|node.is_enabled())")
    ordered(NEXT, "self.policy.pick(self.routing_info,self.cluster)", "self.state=PlanState::Picked(target);Some(target)",
            "letmutiter=self.policy.fallback(self.routing_info,self.cluster);letfirst_fallback_node=iter.next();",
            "self.state=PlanState::Fallback{iter,target_to_filter_out:target,};Some(target)",
            "self.state=PlanState::PickedNone;None", "PlanState::Picked(node)=>{self.state=PlanState::Fallback{",
            "iter:self.policy.fallback(self.routing_info,self.cluster),target_to_filter_out:*node,};self.next()",
            "for(node,shard)initer{ifnode==node_to_filter_out.0&&shard.is_none_or(|s|s==node_to_filter_out.1){continue;}",
            "returnSome(Self::with_random_shard_if_unknown((node,shard)));}None}PlanState::PickedNone=>None,")


def partition_constants():
    # Associated constants are outside the function spans in rustc's inventory.
    text = (ROOT / "scylla/src/routing/partitioner.rs").read_text()
    words = re.findall(r"const C([12]): Wrapping<i64> = Wrapping\((0x[0-9a-f_]+)_u64 as i64\);", text)
    require([(name, int(word, 16)) for name, word in words] == [("1", 9782798678568883157), ("2", 5545529020109919103)]
            and re.findall(r"const BUF_CAPACITY: usize = (\d+);", text) == ["16", "8"],
            "wrong partition constants")
    return words


def vectors(test, model):
    # The test uses signed i64 literals. The kernels compute the low
    # word as an unsigned natural. Check the conversion for every tail.
    body = test.split("fn nine_reversed_components_cover_every_murmur_tail_length()", 1)[1]
    values = body.split("let expected = [", 1)[1].split("];", 1)[0]
    signed = [int(n) for n in values.split(",") if n.strip()]
    claims = [(int(n), int(word)) for n, word in re.findall(r"\(vector (\d+) ≡ (\d+)\)", model)]
    require(len(signed) == 16 and all(-(1 << 63) <= w < (1 << 63) for w in signed)
            and claims == [(i, w % (1 << 64)) for i, w in enumerate(signed)], "wrong signed token vector")
    return signed


def inspect_placement(driver):
    sources, edges, bodies, graphs = source(driver)
    syntax(bodies)
    words = vectors((ROOT / "scylla/src/statement/prepared.rs").read_text(), (HERE / "Placement.antt").read_text())
    return dict(source_revision=driver["source_revision"], sources=sources, edges=edges, vectors=words,
                source_correspondence="selected MIR paths and reviewed source bodies",
                full_refinement="unproved", constants=partition_constants(),
                encoding=encoding(graphs, sources[ENCODE]["def_hash"]),
                ring=ring(graphs), replicas=replicas(graphs), plans=fallback(graphs[FALLBACK]))
