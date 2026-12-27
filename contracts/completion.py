"""Conditional progress from the public future through its last normal drop."""

import json

from cpp_contracts.rust_frontend.refinement import make_obligations, rust_source
from cpp_contracts.shared.schema import canonical_digest
from cpp_contracts.verification.transfer import verify_transfer

from async_evidence import bindings, transfer
from async_paths import require
from completion_evidence import ENTRIES, PUBLIC, inspect_completion
from reader_evidence import reader_paths
from request_evidence import selected
from request_refinement import Relation, environment, library
from timeout_refinement import omissions
from writer import correspondence, writer_frame


# A service obligation applies only to invocations of the indicated operation.
# In particular an outer expiry needs no transport or background worker service.
SERVICE = {
    "callbacks": "Synchronous work finishes normally on finite inputs, including codecs, plan steps, "
                 "conversion, history, user policies, tracing, allocation and library locks.",
    "poll": "Individual child polls return or yield under the segment and checkpoint costs in POLL_WORK.md.",
    "cleanup": "Local drops and final callbacks complete, including acquiring slot and tracker locks.",
    "schedule": "The live task receives CPU service on every runnable segment.",
    "wake": "Wake delivery survives Pending and registration races, including cooperative checkpoints.",
    "clock": "Each required deadline or sleep is representable and eventually reached.",
    "timer": "Tokio services elapsed timers and allows observation despite cooperative budget limits.",
    "cache": "The publication mutex and shard locks receive service. Hashing and finite map operations finish normally.",
    "workers": "For an unguarded USE or refresh, the worker accepts the message and answers or closes. "
               "This includes progress of any required fanout, control queries and pool activity.",
    "ordering": "Earlier PREPARE and USE waiters get polled or dropped. Granted requests submit or release. "
                "Earlier conflicting streams receive a reply or the connection closes.",
    "reserve": "Older permit owners publish or release. The FIFO receiver gets service or closes.",
    "write": "Pending writes, coalescing and flushes get service or the transport fails.",
    "reply": "While live, reads supply positive chunks and the matching response follows a finite prefix "
             "of other frames, or the connection breaks.",
    "detect": "A broken transport is detected or its router guard is dropped.",
    "dispatch": "The router is polled, event sends settle and frame handling and the failure scan get lock service.",
    "plan": "Plan advances and same-target grants are finite across fibers, or a finite attempt limit applies.",
    "resend": "Each BATCH eventually stops receiving recoverable UNPREPARED, or debits run out.",
    "auxiliary": "Connection selection and tablet update sends resolve or fail.",
    "selection": "Scheduled speculative children, the finite collection and productive timers get fair service.",
}
RUNTIME = library(
    "Normal Rust and valid coroutine states. No panic, abort or reentrant poll. The reviewed contracts for "
    "Result propagation, TaskTracker, Arc, structural drop, finite iterators, joins, tracing and polling hold. "
    "Timeout polls its child first and retains one Sleep. Tokio channels and stream slots preserve identity, "
    "FIFO permits and notifications. Fair semaphore wait cancellation and release preserve capacity. "
    "No unsolicited or stale generation is mistaken for this one.")
MODES = ("outer", "inner", "cold", "direct", "agreement", "cancel")


def partition(routes, mode):
    """Distinguish PREPARE before a runner from PREPARE inside one attempt."""
    require(mode in MODES and routes.keys() == set(PUBLIC), "unknown scope or missing entry")
    groups = {}
    for name, paths in routes.items():
        keep = []
        for path in paths:
            if mode == "outer":
                include = name in ENTRIES or name.startswith("cache_")
            elif mode in ("inner", "cold"):
                include = "wrapper" in path and ("prepare_raw" in path) == (mode == "cold")
            elif mode == "agreement":
                include = name == "await_schema_agreement"
            elif mode == "direct":
                include = name != "await_schema_agreement"
            else:
                include = True
            if include:
                keep.append(path)
        if keep:
            groups[name] = keep
    require(groups, "empty completion claim")
    return groups


def _sequence(name, path, mode):
    """Project a checked path to its blocking stages, preserving their order."""
    steps = []
    if name.startswith("cache_"):
        steps.append("cache")
    if name == "get_tracing_info":
        # Both try_join siblings use the same query contract. Choose the
        # last unresolved sibling in a finite number of tracing iterations.
        first = path.index("wrapper")
        path = path[:path.index("wrapper", first + 1)]
    for op in path:
        if op == "enter_request":
            stage = "admit" if "admit" not in steps else "readmit"
        elif op == "prepare_raw":
            stage = "prepare"
        elif op == "cache_publish":
            stage = "publish"
        elif op == "wrapper":
            stage = "runner"
        elif op == "internal_query":
            stage = "version"
        elif op == "cluster_keyspace":
            stage = "keyspace"
        elif op == "cluster_refresh":
            stage = "metadata"
        elif op == "retry_schema_agreement":
            stage = "agreement"
        elif op == "process":
            stage = "first-page"
        elif op == "convert":
            stage = "conversion"
        elif op in ("bind", "batch_result", "finished", "unpaged_prepared_result"):
            stage = op
        elif op in ("mock", "outer", "timeout"):
            # Mock creation is synchronous.
            # A timeout is a wrapper around the preceding child.
            continue
        else:
            raise ValueError("unknown progress boundary " + op)
        if not steps or steps[-1] != stage:
            steps.append(stage)
    if name == "get_tracing_info":
        steps.append("trace-delay")
    # Guard the full operation or just that specific awaited child.
    if mode == "direct" and "runner" in steps:
        steps[steps.index("runner")] = "attempts"
    return tuple(steps)


OWNER = {
    "cache": "cache_add_prepared_statement_owned", "publish": "cache_publish",
    "admit": "admit", "readmit": "admit", "prepare": "prepare_raw", "version": "internal_query",
    "runner": "wrapper", "attempts": "fiber", "keyspace": "cluster_keyspace", "metadata": "cluster_refresh",
    "first-page": "process", "agreement": "await_schema_agreement_with_required_node",
    "conversion": "convert", "trace-delay": "get_tracing_info", "bind": "bind",
    "finished": "do_query_unpaged", "unpaged_prepared_result": "unpaged_prepared_result",
    "batch_result": "batch_result",
}


def _wait(graph, state, key, event):
    graph.premises[key] = environment(SERVICE[key])
    graph.wait(state, key, event)


def _wire(graph, start, runner):
    """Contract finite attempts to an arbitrary possibly unresolved operation."""
    def scoped(state):
        return state if state in (start, start + ".done", "failed") else start + "." + state

    def add(source, event, target, owner):
        graph.add(scoped(source), event, scoped(target), owner)

    def block(state, key, event):
        _wait(graph, scoped(state), key, event)

    if runner or start == "prepare":
        add(start, "prepare-access", "ordering", "send_keyspace_request")
        block("ordering", "ordering", "earlier-access-stalled")
        add("ordering", "released", "queue", "keyspace_acquire")
        add("ordering", "closed", "failed", "keyspace_acquire")
    if start != "prepare":
        add(start, "serialize-and-reserve", "queue", "router")
    block("queue", "reserve", "full-writer")
    add("queue", "closed-or-rejected", "failed", "router")
    add("queue", "allocated-and-published", "writing", "router")
    block("writing", "write", "backpressure")
    add("writing", "flushed", "waiting", "writer")
    add("writing", "write-failure", "broken", "writer")
    block("waiting", "reply", "silent-peer")
    add("waiting", "read-or-decode-failed", "broken", "reader")
    add("waiting", "frame", "resolved", "reader")
    block("broken", "detect", "failure-undetected")
    add("broken", "scan", "resolved", "shutdown")
    block("resolved", "dispatch", "reader-starved")
    add("resolved", "notify", "notified", "resolve")
    block("notified", "wake", "lost-response-wake")
    add("notified", "repoll", "settled", "router")
    add("settled", "error", "failed", "router")
    add("settled", "continue", start + ".done", "router")
    if runner:
        for state, key, event, owner in (
            ("retries", "plan", "infinite-ready-retries", "fiber"),
            ("reprepare", "resend", "repeated-unprepared", "wire_batch"),
            ("update", "auxiliary", "tablet-channel-full", "execute_raw_with_consistency"),
            ("speculate", "selection", "unpolled-fiber", "spec"),
            ("interval", "clock", "speculation-clock-frozen", "spec"),
            ("firing", "timer", "speculation-timer-unserviced", "spec"),
        ):
            add(start, "await-" + state, state, owner)
            block(state, key, event)
            add(state, "finite-prefix", start + ".done", owner)


def _timer(graph, guarded, mode):
    """A stage can complete on any poll, including the expiry poll. Otherwise
    focus on the persistent Pending suffix of this particular timer.
    """
    add = graph.add
    for stage in sorted(guarded):
        add(stage, "child-ready-first", stage + ".done", OWNER[stage])
        add(stage, "pending", "sleep", "outer" if mode == "outer" else OWNER[stage])
    _wait(graph, "sleep", "clock", "still-before-expiry")
    add("sleep", "elapsed", "due", "clock")
    _wait(graph, "due", "timer", "timer-starved")
    add("due", "signal", "registered", "timer")
    _wait(graph, "registered", "wake", "lost-deadline-wake")
    add("registered", "repoll", "decide", "wake")
    _wait(graph, "decide", "poll", "child-does-not-yield")
    add("decide", "still-pending", "expired", "rust")


def _cancel(graph, entries):
    # Dropping one public future does not wait for every worker, retained
    # connection or unresolved generation to disappear.
    for name in sorted(entries):
        graph.add("start", name, "dropping", name)
    _wait(graph, "dropping", "cleanup", "drop-blocked")
    graph.add("dropping", "unpolled", "no-stream", "admit")
    graph.add("dropping", "cancel-keyspace-access", "no-stream", "send_keyspace_request")
    graph.add("dropping", "cancel-reserve", "no-stream", "router")
    graph.add("dropping", "worker-has-message", "worker-outstanding", "cluster_keyspace")
    graph.add("dropping", "submitted", "slot", "router")
    graph.add("slot", "lock-insert", "orphan", "cancel")
    graph.add("slot", "lock-free", "already-ready", "cancel")
    outcomes = ["no-stream", "worker-outstanding", "orphan", "already-ready"]
    return graph.finish("cancel", ["start"], outcomes, outcomes)


def compose(evidence, mode):
    entries = partition(evidence["routes"], mode)
    graph = Relation(dict(rust=RUNTIME))
    if mode == "cancel":
        return _cancel(graph, entries)
    add = graph.add
    _wait(graph, "start", "schedule", "task-starved")
    for name in sorted(entries):
        add("start", name, "local", name)
    _wait(graph, "local", "callbacks", "blocked-admission-or-callback")
    add("local", "poll", "cooperate", "rust")
    _wait(graph, "cooperate", "poll", "non-returning-poll")
    add("cooperate", "local-failure", "failed", "enter_request")

    # Each edge below comes from consecutive events of a checked sequence.
    # Joining common stages overapproximates finite choices. The temporal
    # proof must also rule out any new infinite path introduced by the join.
    edges, stages = set(), set()
    for name, paths in entries.items():
        for path in paths:
            steps = _sequence(name, path, mode)
            stages.update(steps)
            for previous, following in zip(("cooperate", *steps), (*steps, "success")):
                edges.add((previous, following))
    for previous, following in sorted(edges):
        start = previous if previous == "cooperate" else previous + ".done"
        add(start, "next-" + following, following, OWNER.get(following, OWNER.get(previous, "enter_request")))

    guarded = set()
    for stage in sorted(stages):
        owner = OWNER[stage]
        if stage in ("admit", "readmit"):
            add(stage, "closed-before-token", "failed", "admit")
            add(stage, "closed-after-token", "failed", "admit")
        elif stage in ("cache", "publish"):
            _wait(graph, stage, "cache", "cache-starved")
        elif stage in ("bind", "batch_result", "first-page", "conversion", "finished", "unpaged_prepared_result"):
            _wait(graph, stage, "callbacks", "blocked-" + stage)
        elif stage == "trace-delay":
            _wait(graph, stage, "clock", "frozen-tracing-clock")
            add(stage, "interval", "trace-timer", owner)
            _wait(graph, "trace-timer", "timer", "tracing-timer-stalled")
            add("trace-timer", "fired", stage + ".done", owner)
            continue
        elif mode == "outer" or stage in ("runner", "agreement"):
            guarded.add(stage)
        elif stage in ("keyspace", "metadata"):
            _wait(graph, stage, "workers", "postprocessing-stalled")
        elif stage in ("prepare", "version", "attempts"):
            _wire(graph, stage, stage == "attempts")
        else:
            raise ValueError("unsupported stage " + stage)
        if stage not in ("admit", "readmit"):
            add(stage, "error", "failed", owner)
        if stage not in guarded:
            add(stage, "ready", stage + ".done", owner)
    if guarded:
        _timer(graph, guarded, mode)

    # Follow the public result across mandatory local destruction. Distinguish
    # pending orphan handoff from consumption of an already published result.
    ends = {"success": "Ok", "failed": "Err"}
    if guarded:
        ends["expired"] = "Err.deadline"
    for state, outcome in ends.items():
        for kind, owner in (("no-id", "router"), ("orphan", "cancel"), ("released", "resolve")):
            add(state, kind, "drop." + state, owner)
        _wait(graph, "drop." + state, "cleanup", "blocked-local-drop")
        add("drop." + state, "return-" + outcome, outcome, "rust")
    goals = sorted(ends.values())
    return graph.finish(mode, ["start"], goals, goals)


def _support(bundle, driver, cql, inputs, progress, limits, work, retry, retirement):
    """Require the same ordinary selection for each lower-level contract."""
    require(progress["passed"] and progress["inputs"] == inputs, "stale async evidence")
    dependencies = {}
    for name, receipt in (("work", work), ("retry", retry), ("retirement", retirement), ("limits", limits)):
        require(receipt["passed"] is True and receipt.get("binding", receipt)["source_revision"]
                == bundle["source_revision"], "missing " + name + " receipt")
        dependencies[name] = canonical_digest(receipt)
    require(limits["dependencies"] == {k: dependencies[k] for k in ("work", "retry", "retirement")},
            "different session dependencies")
    claims = progress["claims"]
    for name in ("capacity", "response", "repoll", "cancellation", "speculation", "timeout"):
        report = claims[name]
        require(report["source_correspondence"] == "checked" and report["outcome"] == "conditional"
                and not report["open_obligations"], "incomplete " + name + " transfer")
        dependencies[name] = report["fingerprint"]
    dependencies["untimed"] = claims["timeout"]["lemmas"]["untimed"]["proof"]
    slots = selected(driver)
    sources, reader = reader_paths(driver, cql, slots["slots"])
    sources.update({k: rust_source(driver, slots[k]) for k in ("resolve", "shutdown")})
    sources["writer"] = rust_source(driver, writer_frame(driver)[0])
    writer = correspondence(driver, cql)
    dependencies.update(reader=reader, writer=canonical_digest(writer))
    cancel = claims["cancellation"]["sources"]["drop"]
    unit, = [u for u in driver["profiles"][0]["definitions"] if u["target_id"] == cancel["target_id"]]
    sources["cancel"] = rust_source(driver, unit)
    submission = rust_source(driver, slots["send"])
    for name in ("capacity", "response", "repoll", "cancellation"):
        require(claims[name]["sources"]["send"]["body_sha256"] == submission["body_sha256"],
                "different submission in " + name)
    for role in ("reader", "resolve", "shutdown", "cancel"):
        prior = cancel if role == "cancel" else claims["response"]["sources"][role]
        require(prior["body_sha256"] == sources[role]["body_sha256"], "different transport " + role)
    return dependencies, sources


def verify_completion(bundle, driver, cql, lock, output, tools, progress, limits, work, retry, retirement):
    from test_completion import check_completion_rejections

    inputs = bindings(bundle, cql, lock, tools)
    deps, transport = _support(bundle, driver, cql, inputs, progress, limits, work, retry, retirement)
    sources, evidence = inspect_completion(bundle, driver)
    require(sources["wrapper"]["body_sha256"] == progress["claims"]["timeout"]["sources"]["wrapper"]["body_sha256"],
            "different timeout wrapper")
    output.mkdir(parents=True, exist_ok=False)
    (output / "paths.json").write_text(json.dumps(evidence, indent=2) + "\n")
    rejections = check_completion_rejections(driver, evidence)
    cases = {}
    for mode in MODES:
        def derive():
            selected_sources, selected_evidence = inspect_completion(bundle, driver)
            return dict(compose(selected_evidence, mode), sources={**selected_sources, **transport},
                        tools={**inputs, "dependencies": canonical_digest(deps),
                               "public-paths": canonical_digest(selected_evidence)})

        expected = derive()
        spec = make_obligations(**expected)
        omitted = omissions(spec, mode)
        folder = output / mode
        report = verify_transfer(spec, lock, folder, tools, derive=derive)
        require(report["passed"], f"{mode} transfer failed: {report.get('reason')}")
        transfer(folder, report, inputs, expected)
        cases[mode] = dict(entries=sorted(partition(evidence["routes"], mode)),
                           premises=spec["premises"], omitted=omitted, project="completion/" + mode,
                           fingerprint=report["fingerprint"], theorem=report["claims"][mode]["theorem"])
        print("public completion", mode, len(cases[mode]["entries"]), "entries", len(omitted), "cycles", flush=True)
    require(bindings(bundle, cql, lock, tools) == inputs, "completion inputs changed during replay")
    return dict(source_revision=driver["source_revision"], source_correspondence="checked",
                paths=canonical_digest(evidence), dependencies=deps, claims=cases, rejections=rejections,
                passed=True, outcome="conditional")
