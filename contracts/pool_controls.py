"""Controls for pool correspondence and for the service hypotheses of recovery."""

from copy import deepcopy

from cpp_contracts.verification.finite import check_invariant, check_leads_to

from async_paths import require
from pool_paths import CHECKS, CONN, DROP, NODE, POOL, TASKS, WORK, captures, constructor, worker


def mutations(receipts):
    errors = {}

    def reject(label, check, graph, message):
        try:
            check(graph)
        except ValueError as exc:
            require(message in str(exc), f"wrong rejection of {label}: {exc}")
            errors[label] = str(exc)
        else:
            raise AssertionError("accepted " + label)

    def call(graph, name):
        block, = [b for b in graph["blocks"] if b.get("callee", "").endswith("::" + name)]
        return block

    for label, method, name, depth, change in (
        ("ignore-generation", WORK + "prepare_connection", "ptr_eq", 0, "identical"),
        ("wrong-owner", WORK + "remove_member", "ptr_eq", 1, "identical"),
        ("wrong-callback", WORK + "handle_ready_connection", "wait_for_error", 0, "reverse"),
        ("wrong-shard", WORK + "handle_ready_connection", "index_mut", 0, "reverse"),
        ("closed-checkout", NODE + "choose_live", "is_none", 1, "is_some"),
        ("closed-bulk", NODE + "get_working_connections", "is_none", 2, "is_some"),
        ("wrong-stream-table", CONN + "closed_error", "closed_error", 0, "other"),
        ("lose-snapshot", WORK + "update_shared_conns", "swap", 0, "reverse"),
        ("skip-close", DROP, "store", 0, "swap"),
        ("skip-abort", TASKS + "stop_all_no_wait", "abort", 0, "forget"),
    ):
        graph = body = deepcopy(receipts[method]["effects"])
        for _ in range(depth):
            body = body["closures"][0]["effects"]
        block = call(body, name)
        if change == "identical":
            block["args"][1] = block["args"][0]
        elif change == "reverse":
            block["args"].reverse()
        else:
            block["callee"] = block["callee"].removesuffix(name) + change
        reject(label, CHECKS[method], graph, "unexpected arguments")

    name = WORK + "prepare_connection"
    graph = deepcopy(receipts[name]["effects"])
    check = graph["blocks"][call(graph, "closed_error")["normal"]]
    arm, = check["cases"]
    arm["target"], check["otherwise"] = check["otherwise"], arm["target"]
    check["successors"].reverse()
    reject("publish-failed-router", CHECKS[name], graph, "missing failure accounting")

    graph = deepcopy(receipts[name]["effects"])
    result, = [b for b in graph["blocks"] if len(b.get("cases", [])) == 2
               and any(isinstance(s.get("value"), dict) and s["value"].get("tag") == [2, ".result"]
                       for s in b.get("statements", []))]
    ok, err = result["cases"]
    ok["target"], err["target"] = err["target"], ok["target"]
    result["successors"][:2] = [ok["target"], err["target"]]
    reject("publish-before-ready", CHECKS[name], graph, "handle_setup_error")

    graph = deepcopy(receipts[name]["effects"])
    check = graph["blocks"][call(graph, "ne")["normal"]]
    arm, = check["cases"]
    arm["target"], check["otherwise"] = check["otherwise"], arm["target"]
    check["successors"].reverse()
    reject("skip-use", CHECKS[name], graph, "start_setting_keyspace")

    name = WORK + "handle_ready_connection"
    graph = deepcopy(receipts[name]["effects"])
    comparisons = [s["value"] for b in graph["blocks"] for s in b.get("statements", [])
                   if isinstance(s.get("value"), dict) and s["value"].get("operation") == "Lt"]
    require(len(comparisons) == 2, "expected both capacity comparisons")
    for comparison in comparisons:
        comparison["operation"] = "Le"
    reject("overfill", CHECKS[name], graph, "unexpected branch")

    receipt = deepcopy(receipts[WORK + "start_setting_keyspace_for_connection"])
    call(receipt["effects"], "clone")["args"] = [{"copy": [3]}]
    reject("new-generation-on-use", lambda r: captures(r, True), receipt, "foreign opening generation")

    frame = deepcopy(constructor(receipts[WORK + "run"]))
    call(frame, "on_fill_error")["callee"] = "policies::reconnect::ReconnectPolicySession::on_successful_fill"
    reject("ignore-backoff", worker, frame, "inverted backoff")
    frame = deepcopy(constructor(receipts[WORK + "run"]))
    ready = call(frame, "handle_ready_connection")
    check = frame["blocks"][ready["normal"]]
    check["normal"] = ready["block"]
    reject("starve-refill-after-completion", worker, frame, "refill loop bypassed")
    frame = deepcopy(constructor(receipts[WORK + "run"]))
    for block in frame["drop_blocks"]:
        if block.get("drop_type") == POOL + "PoolRefiller":
            block.update(kind="goto", successors=[block["normal"]])
    reject("leak-worker", worker, frame, "worker not dropped")
    return errors


def omissions():
    """Check each individual Leads premise and retain repeatable starvation traces.

    One successful batch suffices here. Recovery.antt handles any finite
    prefix of unsuccessful batches and any finite number of vacancies.
    """
    evidence = {}
    for name, delays in (
        ("fill", {"reschedule": "no-worker-poll", "wake": "timer-starved",
                  "handshake": "pending-peer", "publish": "ready-event-starved"}),
        ("distribution", {"useful": "always-wrong-shard"}),
        ("retirement", {"release": "checkout-retained", "abort": "router-not-polled",
                        "destroy": "router-handle-retained"}),
    ):
        steps = list(delays)
        last = len(steps)

        def edges(i):
            if i == last:
                return [("done", i)]
            return [(delays[steps[i]], i), (steps[i], i + 1)]

        closure = check_invariant(0, edges, lambda _: None, limit=last + 1)
        fairness = {key: (lambda s, e, t, delay=delay: e != delay) for key, delay in delays.items()}

        def check(except_key):
            return check_leads_to(closure, lambda s: s == 0, lambda s: s == last,
                                  {k: f for k, f in fairness.items() if k != except_key})

        require(check(None)["status"] == "checked", "unjustified " + name)
        for key, delay in delays.items():
            witness = check(key)
            require(witness["status"] == "violated" and {e for _, e, _ in witness["cycle"]} == {delay},
                    "missing starvation trace for " + key)
            evidence[name + "/" + key] = witness
    return evidence
