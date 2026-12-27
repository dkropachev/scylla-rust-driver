"""Bind a work bound to one invocation of each selected request poll and drop."""

from functools import lru_cache
from hashlib import sha256
from pathlib import Path

from cpp_contracts.rust_frontend.effects import at, result, trace_effects
from cpp_contracts.rust_frontend.suspension import _await_paths
from cpp_contracts.shared.schema import canonical_digest
from cpp_contracts.verification.temporal import ProgressClaim, verify_progress_model

from async_paths import require
from timeout_evidence import CONNECTION, REVIEWED, ROLES, ROOT, SESSION

COUNTER = "utils::poll_budget::PollBudget"
CHARGE = "utils::poll_budget::Charge<'_>"
BUDGETED = {"fiber", "batch", "pages", "fetch", "retry_schema_agreement"}
BODIES = {
    "outer": "client::limits::ExecutionLimits::run",
    "fetch_next": "client::pager::PagingExecutor::fetch_next_page",
    "batch_body": "client::session::Session::execute_batch",
    **{k: SESSION + k for k in ("handle_response_side_effects", "handle_set_keyspace_response", "do_use_keyspace",
                               "handle_auto_await_schema_agreement", "await_schema_agreement_with_required_node",
                               "do_refresh_metadata", "retry_schema_agreement", "check_schema_agreement_with_required_node",
                               "read_node_schema_version", "fetch_connection_schema_version")},
    "cluster_keyspace": "cluster::worker::Cluster::use_keyspace",
    "cluster_refresh": "cluster::worker::Cluster::refresh_metadata",
    "pools": "cluster::state::ClusterState::iter_working_connections_per_node",
    "internal_query": CONNECTION + "query_unpaged",
    "internal_raw": CONNECTION + "query_raw_unpaged",
    "new": COUNTER + "::new",
    "charge": COUNTER + "::charge",
    "poll": "<" + CHARGE + " as futures::Future>::poll",
    "spec": "policies::speculative_execution::execute",
    "router": "network::connection::RouterHandle::send_request",
    "single": "<client::execution::SingleConnectionTarget as client::execution::AttemptTarget>::get_connection",
    "batch": CONNECTION + "batch_with_consistency",
    "session_batch": "client::session::Session::batch",
    "prepare_batch": CONNECTION + "prepare_batch",
    "pages": "client::pager::PagingExecutor::query_remaining_pages",
    "fetch": "client::pager::SingleConnectionPagingExecutor::fetch_remaining_pages",
    "session_page": "client::pager::PagingExecutor::fetch_one_page",
    "single_page": "client::pager::SingleConnectionPagingExecutor::fetch_one_page",
    "fill": "client::pager::QueryPager::poll_fill_page",
    "next": "client::pager::QueryPager::poll_next_page",
    "response": "<network::connection::stream_slots::ResponseFuture<'_> as futures::Future>::poll",
    "cancel": "<network::connection::stream_slots::AllocatedStream<'_> as std::ops::Drop>::drop",
    "serialize": CONNECTION + "serialize_request",
    "collect": CONNECTION + "batch_statements_to_prepare",
}
CQL = {
    "make": "frame::SerializedRequest::make",
    "parameters": "frame::request::query::QueryParameters::<'_>::serialize",
    "rows": "frame::request::batch::Batch::<'_, Statement, Values>::do_serialize",
    **{op: "<frame::request::" + op + "::" + op.capitalize() + "<'_" +
       (", Statement, Values" if op == "batch" else "") +
       "> as frame::request::SerializableRequest>::serialize" for op in ("query", "execute", "prepare", "batch")},
}

# Reviewed fragments include opaque iterator and CQL bodies. See POLL_WORK.md.
REVIEW = {
    "outer": "e425a282bdbf91eab54f53aba6f8674cf51ffa9298d80625872f79c5fc128a2a",
    "fetch_next": "0ddabc232027206cac2b8fb73fe1059d1b10eedf8732647cd91c29de92d800eb",
    "batch_body": "662a3ae51d881c0f085d8f3535349db73a8d75f3cdefb629867e138779b3bbe7",
    "handle_response_side_effects": "0796cdd4b8dfb9f1fb412f94791fd0757b270867b0491f28ba75f0616ee26946",
    "handle_set_keyspace_response": "5d118e74b69be18fcb74103916f53997791aa50b17336b6a73cdd524fe79d58d",
    "do_use_keyspace": "23bd5743b5b9cc849650b92b917862cab92aaf371f0c245922a2815575dd1881",
    "handle_auto_await_schema_agreement": "b07a70e6c90b3ccee9a894e23e93ece8a420b5162caf4ca9d95a75ade319edda",
    "await_schema_agreement_with_required_node": "6d6626470f60a31cc0c8c28edd2725998f4510f5c63182e14f20f9c23b36955d",
    "do_refresh_metadata": "7ad0afcdd4faa990369a04a9a8d5d4c3b0b36a74a642b586ccf6233f68de82dd",
    "retry_schema_agreement": "9dba99d2c79d6b02876cb8d01a8e59cb93f1c118e34b600ab82b13eb7accd64d",
    "check_schema_agreement_with_required_node": "de47a0605a7ab9da40215ae75fb79fcc23182370ed5589545a26b2735d2c0e7b",
    "read_node_schema_version": "07b4abbcbaa211ff0b42101069bcf2e001d9db7246113f9fcc10984169a11b95",
    "fetch_connection_schema_version": "b7bcb09bf2f8700a78dac0eebaa3a59ecce2b730b8a08b7520ac46341e14a736",
    "cluster_keyspace": "6bb4992fec24df3b183dd29068a585886f1051d117d9ac6da55898a4c7b749d2",
    "cluster_refresh": "baf7ca1cf61bb1797d2ee0dad0adf8ec7a61336f4c1ad852421db4fe1d6b0e25",
    "pools": "ffb1f6b33a8f046585476a11d82fd63be88178bdedd82b12374d462d7428b37b",
    "internal_query": "550b0f353d0ba8c9b3f47d5277224564ad95369221e55ea30ec5eab0f5d05345",
    "internal_raw": "9377204936bf042b74fd7dec976583305fd7bd86a9d6f3b9dc6c122de72b4c7f",
    "new": "50d70c36726b28ef64fa395e8e572620f784c4b12ad449aaff3168e97a725124",
    "charge": "b72689e0019ee0c0b08126390e0a760a3652038c6ead1ee2c9e87f39bcf2ae81",
    "poll": "1666193dc5eea09573ce5d3a9d095cb441c2bfea406b52718bef896c74fee8ed",
    "spec": "01c031a77be5e026aa530c951283aa274f2d43f54c67f43b12969290b51cc98d",
    "router": "64b41fe1c7f8a9f6d0a9da265fbdd5176798ac5ef7d3e8828bc9c27eddd131e7",
    "single": "ab53fab8f67eaa0b7a745bfffa331f9ee68fc90596bc23dba62861a37da8562d",
    "batch": "cbd3770e3710114801e4dabf56cff68056afa0b4609be0b73fdf4e29a3dd16b9",
    "session_batch": "7daa7bdc5f91de86aa583b6dcaf4f3cbc9f955df0fe5bd956e8bdec004b2921c",
    "prepare_batch": "a68e3e978c4e92e7b0fc389fb7b6a1a0e9710dc3caaf5a3da9b6bd2dba310b1c",
    "pages": "597326a9f74d6a63c032ec292da26585372b5b69ff5b7974687e774cfc52ec98",
    "fetch": "a7853548097920055f0506748b537d1e9f9d5c25390ef47fb917358406e751fd",
    "session_page": "e5841d539ed5f8525166f345409d7eafc54d2afd837a85deb1ce154b66eff1f6",
    "single_page": "bbba652e7eb734762d8569ed0d9899d15eca0477af4d65f6604ccd20dc9f35e3",
    "fill": "71e29a8c217f8b699e85a2ccb86ce76e55c55aac78a284b06ab03c3252df950d",
    "next": "576364d1de2ec18b5d9b25556dc4eba2605130eb812a724ce76d3ed8658be107",
    "response": "0a6fa07c72f3896013dfa869d3da3c215a6d8f1635af359978bfbbc3b3228c6a",
    "cancel": "fc9108617353628a5ab9265e49737d8ca038bddb6e68be2d81e13ff0cc6c14ea",
    "serialize": "b8b29ccb2a0842b5c6c78a3b55fce21d01184c105a1476c6a750280de4c5460d",
    "collect": "44028b87bd6ef544fadc944a3f89da70381a96ebf69eb2ad4c00be2d11b282da",
}
SERIALIZATION = {
    "make": "b3a551fe39cb7f8596cde94d80220f9d7c5d8b6ebd20886e3f84ad6477c51ef7",
    "parameters": "d4fe5ad3d8f0f6299a4d5959686863263e8ff886aa66733a6fb6cef6fcac49f9",
    "rows": "49ee0cf4e77433666408cb71143d8f9ae75aa0583ae4f548c16f1545f9b407b4",
    "query": "472e8da4a410655991e04a215e73c7e89f5e6f5f5fe1f823dc842884481cbff1",
    "execute": "8a7e95f0ef6505880695435ad2f67ee004a5e9dd6cafa903ab9bd2079ef100ed",
    "prepare": "49cead16b75f7fb8794c1794cbd315be5cc29ed9a99c851f314684efe9e93fa7",
    "batch": "03f36c7f1d938e936c5c47f119621822f15088bc31e2833ea974fa832c97a828",
}

# A work unit can stand for an instruction or for a costed operation.
# The bound on any opaque call is supplied by its owner, for each input.
SERVICE = ("A live task gets CPU service. Normal Rust execution, valid resume states, no panic, "
           "reentrant polling or stack/resource exhaustion. Locks and atomic operations complete.")
COSTS = ("Each block costs at most B(input) including its synchronous callees, bounded child polls, "
         "callbacks, allocation, codecs, tracing and destruction. Each iterator call (including "
         "filtering, count and size hints) and serializer returns for finite values and byte buffers.")
WAKE = ("The current waker records a wake even if it races Pending, including replacement and "
        "coalescing. The executor eventually polls a runnable live task, unless cancelled.")
RANK = ("Every continuation crosses a decreasing checkpoint. Acyclic segments have finite block counts.")
CLAIMS = (
    ProgressClaim("spends", "Ready consumes one credit and preserves the enclosing state.",
                  {"counter": RANK}, {"counter": "reset_loop"}),
    ProgressClaim("yields", "Zero suspends with a wake, unchanged state and a full counter.",
                  {"checkpoint": "At zero, refill only on the wake and Pending path."},
                  {"checkpoint": "reset_loop"}),
    ProgressClaim("rescheduled", "A live task waiting at a checkpoint gets polled again.",
                  {"wake": WAKE}, {"wake": "lost_wake"}),
    ProgressClaim("poll_bound", "With rank r and segment cap c the poll uses at most (r + 1) c units.",
                  {"rank": RANK, "costs": COSTS}, {"rank": "reset_loop"}),
    ProgressClaim("poll_returns", "The invocation reaches Ready or Pending.",
                  {"rank": RANK, "costs": COSTS, "service": SERVICE},
                  {"rank": "reset_loop", "service": "stalled"}),
)


def _select(inventory, names, review):
    definitions = inventory["profiles"][0]["definitions"]
    selected = {}
    for role, path in names.items():
        unit, = [u for u in definitions if u["source_receipt"]["def_path"] == path]
        begin, end = (unit["source"][key] for key in ("begin", "end"))
        source = (ROOT / begin["file"]).read_bytes().replace(b"\r\n", b"\n")
        require(begin["file"] == end["file"] and sha256(source[begin["offset"]:end["offset"]]).hexdigest()
                == unit["freshness"]["source_fingerprint"] == review[role], "unreviewed work in " + path)
        selected[role] = unit["source_receipt"]
    return selected


def _budget(units):
    """Exact effects, including the counter borrow, destination, incoming context and both returns."""
    def events(role):
        report = trace_effects(units[role]["effects"])
        require(report["status"] == "observed", "opaque budget operation")
        return [p["events"] for p in report["paths"]]

    quantum = ("u8", 32)
    require(events("new") == [(("return", ("construct", COUNTER, "PollBudget", quantum)),)],
            "wrong initial budget")
    require(events("charge") == [(("return", ("construct", "utils::poll_budget::Charge", "Charge",
                                              ("mut", at(("arg", 1), "*")))),)], "wrong counter")
    remaining = at(result(0), "*", 0, "*", ".remaining")
    test = ("Eq", remaining, ("u8", 0))
    sub = ("SubWithOverflow", remaining, ("u8", 1))
    get = ("call", "core", "std::pin::Pin::<&'a mut T>::get_mut", ("arg", 1))
    suspend = (get, ("branch", test, True), ("write", remaining, quantum),
               ("call", "core", "std::task::Context::<'a>::waker", ("ref", at(("arg", 2), "*"))),
               ("call", "core", "std::task::Waker::wake_by_ref", ("ref", at(result(3), "*"))),
               ("return", ("construct", "std::task::Poll", "Pending")))
    spend = (get, ("branch", test, False), ("assert", at(sub, 1), False),
             ("write", remaining, at(sub, 0)), ("return", ("construct", "std::task::Poll", "Ready", ("tuple",))))
    require(events("poll") == [suspend, spend], "wrong debit, refill, wake or return")


def _graph(blocks, *, resume=False):
    # Discriminants 1 and 2 are repolls after return and unwind. Neither is
    # an entry to a live poll. Keep fresh entry and *every* suspension.
    graph = {}
    todo = [0]
    while todo:
        i = todo.pop()
        if i in graph:
            continue
        b = blocks[i]
        require(i == b["block"] and not b["cleanup"], "unexpected normal entry")
        if resume and i == 0:
            require(b["kind"] == "switch" and any(c["value"] == 0 for c in b["cases"]), "no fresh entry")
            edges = [c["target"] for c in b["cases"] if c["value"] not in (1, 2)]
        else:
            edges = [j for j in b["successors"] if not blocks[j]["cleanup"]]
        require(edges or b["kind"] in ("return", "unreachable"), "unexpected terminal")
        graph[i] = edges
        todo.extend(edges)
    return graph


def _reachable(graph, start, cuts=()):
    seen, todo = set(), [start]
    while todo:
        i = todo.pop()
        if i not in seen:
            seen.add(i)
            todo.extend(j for j in graph[i] if (i, j) not in cuts)
    return seen


def _segments(graph, cuts=()):
    """Longest path starting anywhere, after cutting only the ranked edges."""
    active = set()

    @lru_cache(None)
    def bound(i):
        require(i not in active, f"unranked poll or cleanup cycle at bb{i}")
        active.add(i)
        cost = 1 + max((bound(j) for j in graph[i] if (i, j) not in cuts), default=0)
        active.remove(i)
        return cost

    for i, j in cuts:
        require(j in graph[i], "rank cut is not in the live graph")
    return max(bound(i) for i in graph)


def _checkpoint(frame, graph, units):
    blocks = frame["poll_blocks"]
    report = _await_paths(frame, direct_drop=False)
    require(report["status"] == "linked", "unlinked checkpoint")
    state, = [s for s in report["states"] if s["future_type"] == s["lowered_type"] == CHARGE]
    pin = state["pin"]
    saved = [pin["frame"], pin["variant"], pin["field"]]
    require(not pin["needs_drop"], "checkpoint owns a destructor")

    def call(role):
        block, = [b for b in blocks if b.get("def_hash") == units[role]["def_hash"]
                  and b.get("callee") == BODIES[role]]
        require(block["block"] in graph, "unreachable budget operation")
        return block

    new, charge = call("new"), call("charge")
    counter = new["ownership"]["term"]["dest"]
    layout = frame["layout"]
    index, = [i for i, v in enumerate(layout["saved"]) if v["type"] == COUNTER]
    require(counter[0] == pin["frame"] and layout["variants"][counter[1]][counter[2]] == index
            and index in layout["variants"][pin["variant"]], "counter not saved at yield")
    require(new["block"] not in _reachable(graph, new["normal"]), "budget reset on a loop")
    own = charge["ownership"]
    borrow, = own["inputs"]
    require(borrow[0] == "move" and own["statements"][-1] == ["compute", borrow[1], [["exclusive", counter]]],
            "checkpoint does not borrow initialized counter")

    # The generated frame can address a shared field through another
    # suspension. Normalize these aliases before checking writes.
    def aliases(place):
        return (isinstance(place, list) and len(place) == 3 and place[0] == pin["frame"]
                and layout["variants"][place[1]][place[2]] == index)

    for i in graph:
        facts = blocks[i]["ownership"]
        if i != new["block"]:
            require(not aliases((facts["term"] or {}).get("dest")), "counter replaced")
        for statement in facts["statements"]:
            require(not aliases(statement[1]), "counter overwritten")
            if len(statement) == 3 and isinstance(statement[2], list):
                for operand in statement[2]:
                    if len(operand) == 2 and aliases(operand[1]):
                        require(i == charge["block"] and statement == own["statements"][-1], "counter escaped")
    into = blocks[charge["normal"]]
    store = blocks[into["normal"]]
    require(into["callee"] == "std::future::IntoFuture::into_future"
            and into["ownership"]["inputs"] == [["move", own["term"]["dest"]]]
            and store["kind"] == "goto" and store["successors"] == [pin["block"]]
            and store["ownership"]["statements"][-1] == ["assign", saved, [["move", into["ownership"]["term"]["dest"]]]],
            "wrong saved checkpoint")
    poll = blocks[state["repoll"]]
    switch = poll["normal"]
    ready = poll["poll_cases"]["ready"]["target"]
    require(poll["poll_cases"]["pending"]["target"] == state["pending_return"]
            and graph[state["pending_return"]] == [], "pending checkpoint does not leave poll")
    require(charge["block"] in _reachable(graph, ready), "disconnected checkpoint")
    entry, = [c["target"] for c in blocks[0]["cases"] if c["value"] == 0]
    require(charge["block"] not in _reachable(graph, entry, {(new["block"], new["normal"])}),
            "fresh poll bypasses initialization")
    return (switch, ready), state


def _backedges(graph):
    seen, active, edges = set(), set(), []

    def visit(i):
        if i in seen:
            return
        seen.add(i)
        active.add(i)
        for j in graph[i]:
            if j in active:
                edges.append((i, j))
            else:
                visit(j)
        active.remove(i)

    visit(0)
    return edges


def _reprepare(blocks, graph, backedges):
    # The only recurrence sets the saved flag. With the flag set there
    # must be no path from the loop head back to that assignment.
    (tail, head), = backedges
    statements = blocks[tail]["ownership"]["statements"]
    flag, = [s[1] for s in statements if s[0] == "assign" and s[2] == [["bool", True]]]
    guard, = [b for b in blocks if b["kind"] == "switch" and b["ownership"]["statements"]
              and b["ownership"]["statements"][-1][0] == "assign" and b["ownership"]["statements"][-1][2] == [["read", flag]]]
    local = guard["ownership"]["statements"][-1][1]
    require(guard["ownership"]["inputs"] == [["move", local]], "unrelated reprepare guard")
    false, = [c["target"] for c in guard["cases"] if c["value"] == 0]
    require(tail not in _reachable(graph, head, {(guard["block"], false)}), "unguarded reprepare")
    for i in _reachable(graph, head):
        for s in blocks[i]["ownership"]["statements"]:
            require(s[1] != flag or (i == tail and s == ["assign", flag, [["bool", True]]]),
                    "reprepare flag reset")


def _frame(role, frame, units, live):
    blocks = frame["poll_blocks"]
    graph = _graph(blocks, resume=True)
    backedges = _backedges(graph)
    rank, cuts, checkpoint = 0, [], None
    if role in BUDGETED:
        edge, checkpoint = _checkpoint(frame, graph, units)
        rank, cuts = 32, [edge]
    elif role == "execute_raw_with_consistency":
        _reprepare(blocks, graph, backedges)
        rank, cuts = 1, backedges
    elif role in ("prepare_batch", "read_node_schema_version"):
        count = 2 if role == "prepare_batch" else 1
        require(len(backedges) == count and all(blocks[j].get("callee") == "std::iter::Iterator::next"
                                                for _, j in backedges), "unexpected iterator recurrence")
        init = [i for i in graph if blocks[i].get("callee") == "std::iter::IntoIterator::into_iter"]
        require(len(init) == count and all(i not in _reachable(graph, blocks[i]["normal"]) for i in init),
                "reinitialized iterator")
        rank = "distinct statements to prepare + batch length" if count == 2 else "connection snapshot length"
        cuts = backedges
    elif role == "spec":
        proof = live["checks"]["retry_rank"]
        require(len(backedges) == 1 and proof["status"] == "conditional" and proof["steps"]
                and all(s["terminal"] or s["delta_upper_bound"] < 0 for s in proof["steps"]),
                "unranked speculative selection")
        rank, cuts = proof["rank"], backedges
    length = _segments(graph, cuts)
    return dict(source=frame["def_hash"], backedges=backedges, cuts=cuts, rank=rank, checkpoint=checkpoint,
                segment_blocks=length, poll_blocks=(rank + 1) * length if isinstance(rank, int) else None,
                drop_blocks=_segments(_graph(frame["drop_blocks"])))


def _side_effects(units):
    """Follow inline response handling through the timeout and its check factory."""
    links = []
    for parent, child in (
        ("run_request", "handle_response_side_effects"),
        ("handle_response_side_effects", "handle_set_keyspace_response"),
        ("handle_set_keyspace_response", "do_use_keyspace"),
        ("do_use_keyspace", "cluster_keyspace"),
        ("handle_response_side_effects", "handle_auto_await_schema_agreement"),
        ("handle_auto_await_schema_agreement", "await_schema_agreement_with_required_node"),
        ("handle_auto_await_schema_agreement", "do_refresh_metadata"),
        ("do_refresh_metadata", "cluster_refresh"),
        ("await_schema_agreement_with_required_node", "retry_schema_agreement"),
        ("check_schema_agreement_with_required_node", "read_node_schema_version"),
        ("read_node_schema_version", "fetch_connection_schema_version"),
        ("fetch_connection_schema_version", "internal_query"),
        ("internal_query", "internal_raw"),
        ("internal_raw", "query_raw_with_consistency"),
    ):
        target = units[child]
        (frame, call), = [(f, b) for f in units[parent]["coroutines"] for b in f["poll_blocks"]
                          if b.get("def_hash") == target["def_hash"] and b.get("callee") == target["def_path"]]
        blocks = frame["poll_blocks"]
        require(call["block"] in _graph(blocks, resume=True), "unreachable side effect")
        report = _await_paths(frame, direct_drop=False)
        require(report["status"] == "linked", "unlinked side effect")
        state, = [s for s in report["states"] if "async fn body of " + target["def_path"] in s["lowered_type"]]
        if child == "retry_schema_agreement":
            timer = blocks[call["normal"]]
            require(timer["callee"] == "tokio::time::timeout"
                    and timer["ownership"]["inputs"][1] == ["move", call["ownership"]["term"]["dest"]]
                    and state["lowered_type"].startswith("tokio::time::Timeout<"), "wrong schema timeout child")
            check, delay = sorted(frame["closures"], key=lambda c: c["def_path"])
            require(check["blocks"][0]["def_hash"] == units["check_schema_agreement_with_required_node"]["def_hash"]
                    and delay["blocks"][0]["callee"] == "tokio::time::sleep", "wrong schema check or interval")
        elif child == "read_node_schema_version":
            outer, = [f for f in units[parent]["coroutines"] if f != frame]
            calls = outer["poll_blocks"]
            snapshot, = [b for b in calls if b.get("def_hash") == units["pools"]["def_hash"]]
            join, = [b for b in calls if b.get("callee") == "futures::future::join_all"]
            mapped, = [b for b in calls if b.get("callee") == "std::iter::Iterator::map"
                       and b["normal"] == join["block"]]
            source = mapped["ownership"]["term"]["dest"]
            argument, = join["ownership"]["inputs"]
            joined, = _await_paths(outer, direct_drop=False)["states"]
            require(snapshot["block"] in _graph(calls, resume=True)
                    and join["ownership"]["statements"][-1] == ["assign", argument[1], [["move", source]]]
                    and joined["lowered_type"].startswith("futures::future::JoinAll<")
                    and "read_node_schema_version<std::vec::IntoIter<" in state["lowered_type"],
                    "schema checks require a finite pool snapshot")
        links.append(dict(parent=parent, child=child, frame=frame["def_hash"], call=call["block"],
                          poll=state["repoll"]))
    return links


def inspect_work(driver, cql, scan, live):
    revision = driver["source_revision"]
    require(revision and not driver["source_dirty"] and revision == cql["source_revision"] and not cql["source_dirty"]
            and scan["passed"] and scan["binding"]["source_revision"] == revision and live["passed"],
            "stale inventory, missing allocation or retry proof")
    units = {**_select(driver, ROLES, REVIEWED), **_select(driver, BODIES, REVIEW)}
    codecs = _select(cql, CQL, SERIALIZATION)
    _budget(units)
    frames = {}
    for role, unit in units.items():
        for frame in unit["coroutines"]:
            frames[frame["def_path"]] = _frame(role, frame, units, live)
    require(sum(bool(f["checkpoint"]) for f in frames.values()) == len(BUDGETED), "missing budgeted poll")
    synchronous = {}
    for role in ("fill", "next", "response", "cancel", "serialize"):
        effects = units[role]["effects"]
        synchronous[role] = _segments(_graph(effects["blocks"]))
    return dict(source_revision=revision, frames=frames, synchronous=synchronous, side_effects=_side_effects(units),
                scan=canonical_digest(scan), retry=canonical_digest(live["checks"]["retry_rank"]),
                reviewed={**REVIEWED, **REVIEW}, serialization=SERIALIZATION,
                codecs={k: v["def_hash"] for k, v in codecs.items()})


def verify_work(driver, cql, scan, live, lock, output, tools):
    here = Path(__file__).parent
    model = verify_progress_model(here / "PollWork.antt", CLAIMS, lock, output, tools,
                                  context=(Path(__file__), here / "timeout_evidence.py", here / "awaits.py",
                                           ROOT / "scylla/src/utils/poll_budget.rs"))
    binding = inspect_work(driver, cql, scan, live)
    return dict(passed=model["passed"] and bool(binding), model=canonical_digest(model), claims=model["claims"],
                binding=binding, source_correspondence="checked")
