"""Project request history, tracing and metric updates from ordinary MIR."""

from collections import Counter
from hashlib import sha256

from cpp_contracts.rust_frontend.effects import at, result
from cpp_contracts.rust_frontend.frame import check_frame

from async_paths import FRAME, Path as PollPath, require
from attempt_consistency import OPTION, _Inputs, _dest, _dispatch, _fiber
from profile_snapshot import ARG, CORE, RECEIVER
from speculation_refinement import _events
from timeout_evidence import CONNECTION, ROOT, TRACE_MACRO, _elapsed, _paths, _wrapper

PARAMS = "client::execution::RequestExecutionParams::<'_>::"
CONTEXT = "client::execution::ExecuteRequestContext::<'_>::"
HISTORY = "observability::history::HistoryListener::"
METRICS = "observability::metrics::Metrics::"
TARGET = "client::execution::AttemptTarget::"
SPAN = "observability::driver_tracing::RequestSpan::"
CHOICE = "policies::retry::retry_policy::RetrySession::decide_should_retry"
CALLS = {
    "utils::poll_budget::PollBudget::charge": "charge", "client::limits::AttemptBudget::admit": "admit",
    TARGET + "get_connection": "connect", SPAN + "record_shard_id": "shard",
    PARAMS + "inc_total_queries": "total", "std::time::Instant::now": "clock",
    CONNECTION + "get_connect_address": "address", CONTEXT + "log_attempt_start": "start",
    "tracing::Span::is_disabled": "span", "std::time::Instant::elapsed": "elapsed",
    PARAMS + "log_query_latency": "latency", CONTEXT + "log_attempt_success": "success",
    TARGET + "on_attempt_success": "feedbackOk", PARAMS + "inc_failed_queries": "failure",
    TARGET + "on_attempt_failure": "feedbackErr", CHOICE: "decide", CONTEXT + "log_attempt_error": "error",
    PARAMS + "inc_retries_num": "increment",
}


def _metrics(defs, enabled):
    kinds = (("Unpaged", "nonpaged", "unpaged"), ("Manual", "manually_paged", "single_page"),
             ("Automatic", "automatically_paged", "iter"))
    counters = {"inc_request_timeouts": "request_timeouts", "inc_retries_num": "retries_num"}
    for name, op in (("inc_request_timeouts", "metrics.inc_request_timeouts();"),
                     ("inc_retries_num", "metrics.inc_retries_num();"),
                     ("log_query_latency", "let _ = metrics.log_query_latency(latency_ms);")):
        defs.body(PARAMS + name, "if let Some((metrics, _)) = self.metrics_and_speculative_policy {" + op + "}")
    for action, counter in (("total", "requests"), ("failed", "errors")):
        cases = ""
        for kind, suffix, field in kinds:
            method = f"inc_{action}_{suffix}_queries"
            cases += f"RequestPaging::{kind} => metrics.{method}(),"
            counters[method] = counter + "_" + field
        defs.body(PARAMS + "inc_" + action + "_queries",
                  "let Some((metrics, _)) = self.metrics_and_speculative_policy else { return; };"
                  "match self.request_kind {" + cases + "}")
    for method, field in counters.items():
        effect = "self.inner." + field + ".fetch_add(1, ORDER_TYPE);"
        if field.startswith("requests_"):
            effect += "self.inner.meter.mark();"
        defs.body(METRICS + method, effect if enabled else "")
    defs.body(METRICS + "log_query_latency", """
        if let Err(err) = self.inner.histogram.increment(latency) {
            Err(MetricsError::HistogramError(Arc::new(err)))
        } else { Ok(()) }
    """ if enabled else "Ok(())")
    return counters if enabled else {}


def _history(defs):
    path = CONTEXT + "log_attempt_start"
    closure, = defs.units[path]["source_receipt"]["effects"]["closures"]
    defs.effects(path,
                 (*CORE, OPTION + "as_ref", ("ref", at(RECEIVER, ".history_data"))),
                 (*CORE, OPTION + "map", result(0), ("closure", closure["def_path"], ("ref", ARG))),
                 ("return", result(1)))
    data = at(ARG, "*")
    require(_events(closure["effects"]) == {(
        ("call", "scylla", HISTORY + "log_attempt_start", ("ref", at(data, ".listener", "*")),
         at(data, ".request_id"), at(data, ".speculative_id"), at(FRAME, 0, "*")),
        ("return", result(0)),
    )}, "wrong attempt parent")
    for name, args in (("log_attempt_success", ""), ("log_attempt_error", ", error, retry_decision")):
        defs.body(CONTEXT + name,
                  "let (Some(history_data), Some(attempt_id)) = (&self.history_data, attempt_id_opt) "
                  "else { return; }; history_data.listener." + name + "(*attempt_id" + args + ");")
        require([dep["qualified_name"] for dep in defs.units[CONTEXT + name]["dependencies"]]
                == ["scylla::" + HISTORY + name], "wrong attempt completion")


def _closures(wrapper, runner, generator):
    start, elapsed, *_ = wrapper["closures"]
    require(_events(start["effects"]) == {(
        ("call", "scylla", HISTORY + "log_request_start", ("ref", at(ARG, "*"))),
        ("return", ("tuple", ARG, result(0))),
    )}, "wrong listener or request id")
    paths = _elapsed(wrapper)["paths"]
    counter = _Inputs(elapsed).call(PARAMS + "inc_request_timeouts")
    require(all(path.count(counter["block"]) == 1 for path in paths), "timeout not counted once")
    listener = ("ref", at(ARG, 0, "*"))
    request = at(ARG, 1)
    history = ("construct", "client::execution::HistoryData", "HistoryData",
               ("cast", "PointerCoercion(Unsize, Implicit)", "&dyn observability::history::HistoryListener", listener),
               request)
    _, plain = runner["closures"]
    branch, speculative = generator["closures"]
    require(_events(plain["effects"]) == {(
        ("return", (*history, ("construct", "std::option::Option", "None"))),
    )} and _events(branch["effects"]) == {(
        (*CORE, "core::bool::<impl bool>::then", at(FRAME, 0, "*"),
         ("closure", speculative["def_path"], listener, ("ref", request))),
        ("return", (*history, result(0))),
    )} and _events(speculative["effects"]) == {(
        ("call", "scylla", HISTORY + "log_new_speculative_fiber", ("ref", at(FRAME, 0, "*")), at(FRAME, 1, "*")),
        ("return", result(0)),
    )}, "wrong original or speculative request identity")
    for frame, closure, capture in ((runner, plain, 2), (generator, branch, 1)):
        flow = _Inputs(frame)
        lookup = flow.call(OPTION + "map")
        source, mapper = flow.inputs(lookup["facts"]["args"])
        _, fields = flow.record("client::execution::ExecuteRequestContext")
        require(source == (1, capture) and flow.definition(mapper[0])["closure"] == closure["def_path"]
                and flow.origin(fields[1]) == _dest(lookup), "wrong fiber history context")


def _request(unit):
    wrapper, runner, generator = unit["coroutines"]
    _closures(wrapper, runner, generator)
    _dispatch(runner)
    edges = set()
    cases = Counter()
    for row in _paths(wrapper):
        mode, outcome = _wrapper(PollPath(row), wrapper, runner)
        cases[mode, outcome] += 1
        if outcome not in ("Ok", "Err"):
            continue
        finish = "requestSuccess" if outcome == "Ok" else "requestError"
        results = ["result" + outcome]
        if mode == "Some" and outcome == "Err":
            results.append("timeout")
        for value in results:
            edges.update([("requestStart", value), (value, finish), (finish, "returned")])
    require(cases == Counter((mode, result) for mode in ("Some", "None")
                             for result in ("pending", "no-history", "Ok", "Err")), "missing request route")
    for frame in unit["coroutines"]:
        require(check_frame(frame)["status"] == "checked", "unsupported history repoll")
    return edges


def _payload(frame, flow):
    """Tie each completion to this context, start ID, outcome and policy decision."""
    def inputs(name):
        return flow.inputs(flow.call(name)["facts"]["args"])

    def output(name):
        return _dest(flow.call(name))

    attempt = output(CONTEXT + "log_attempt_start")
    elapsed = output("std::time::Instant::elapsed")
    error = inputs(TARGET + "on_attempt_failure")[-1]
    require(inputs(CONTEXT + "log_attempt_start") == [(1, 2), output(CONNECTION + "get_connect_address")]
            and inputs(CONTEXT + "log_attempt_success") == [(1, 2), attempt]
            and error[1:] == ("Err", 0)
            and inputs(CONTEXT + "log_attempt_error") == [(1, 2), attempt, error, output(CHOICE)],
            "wrong attempt identity, error or decision")
    require(inputs("std::time::Instant::elapsed") == [output("std::time::Instant::now")]
            and inputs("std::time::Duration::as_millis") == [elapsed], "wrong latency interval")
    sample = flow.call(PARAMS + "log_query_latency")["facts"]["args"][1]
    cast = flow.definition(sample["move"][0])
    require(cast["cast"] == "u128 as u64"
            and flow.origin(cast["operand"]) == output("std::time::Duration::as_millis"), "wrong sample")
    for method in ("on_attempt_success", "on_attempt_failure"):
        require(inputs(TARGET + method)[1:4] == [
            (1, 0, ".params", ".load_balancing_policy"), (1, 0, ".routing_info"), elapsed
        ], "wrong load balancing feedback")
    for block in flow.blocks:
        if block.get("callee", "").startswith(PARAMS):
            require(flow.origin(block["facts"]["args"][0]) == (1, 0, ".params"), "wrong metrics receiver")
    trace, = [c for c in frame["closures"] if any(b.get("callee") == "tracing::Span::enter" for b in c["blocks"])]
    require(_events(trace["effects"]) == {(
        ("call", "tracing", "tracing::Span::enter", ("ref", at(RECEIVER, 0, "*"))),
        (*CORE, "std::pin::Pin::<Ptr>::as_mut", ("mut", at(RECEIVER, 1))),
        (*CORE, "futures::Future::poll", result(1), ("mut", at(ARG, "*"))),
        ("drop", result(0)), ("return", result(2)),
    )}, "tracing failed to forward the same poll result")


def _labels(flow):
    labels = {}
    switches = []
    for block in flow.blocks:
        callee = block.get("callee", "")
        point = CALLS.get(callee)
        if callee == "std::ops::Fn::call":
            args = block["facts"]["assignments"][-1]["value"]["tuple"]
            if len(args) == 3:
                require(flow.origin(block["facts"]["args"][0]) == (1, 0, ".run_once"), "wrong tracing child")
                point = "send"
        elif block["kind"] == "return":
            point = "finish"
        elif block["kind"] == "switch":
            writes = block["facts"]["assignments"]
            if writes and isinstance(writes[-1].get("value"), dict):
                variants = writes[-1]["value"].get("variants", ())
                if variants and variants[0]["name"] in ("Ok", "RetrySameTarget"):
                    switches.append((block, writes[-1]))
        if point:
            labels[block["block"]] = point
        elif callee.startswith((PARAMS, CONTEXT, HISTORY, METRICS, SPAN)):
            require(callee == CONTEXT + "retry_session", "unexpected observer " + callee)
    require(Counter(labels.values()) == Counter([*CALLS.values(), "send", "send", "increment", "finish"]),
            "missing or repeated observer")
    splits = (
        (("Ok", "Err"), ("connected", "skippedTarget")),
        (("Ok", "Err"), ("succeeded", "failed")),
        (("RetrySameTarget", "RetryNextTarget", "DontRetry", "IgnoreWriteError"),
         ("retrying", "retrying", "stop", "stop")),
    )
    for (block, write), (variants, points) in zip(switches, splits, strict=True):
        require(write["value"]["variants"] == [dict(name=name, tag=i) for i, name in enumerate(variants)]
                and block["facts"]["discr"] == {"move": write["dest"]}
                and block["cases"] == [dict(value=i, target=j) for i, j in enumerate(block["successors"][:-1])]
                and len(block["cases"]) == len(points), "wrong attempt result switch")
        for arm, point in zip(block["cases"], points, strict=True):
            require(arm["target"] not in labels, "merged observer control point")
            labels[arm["target"]] = point
    return labels


def _project(frame):
    """Next marked edges, retaining both arms of tracing, all loops and all resumes."""
    flow = _Inputs(frame)
    _payload(frame, flow)
    labels = _labels(flow)
    graph = {}
    for block in flow.blocks:
        i = block["block"]
        if block["kind"] == "suspend":
            graph[i] = [block["resume"]]
        elif "normal" in block:
            # Exclude imaginary borrow-checker edges and cleanup/unwind.
            graph[i] = [block["normal"]]
        else:
            graph[i] = [j for j in block["successors"] if not frame["blocks"][j]["cleanup"]]
    todo = [("enter", 0)]
    visited = set()
    edges = set()
    while todo:
        previous, i = todo.pop()
        if (previous, i) in visited:
            continue
        visited.add((previous, i))
        require(graph[i] or frame["blocks"][i]["kind"] in ("return", "unreachable"), "unknown terminal")
        if i in labels:
            edges.add((previous, labels[i]))
            previous = labels[i]
        todo.extend((previous, j) for j in graph[i])
    require(set(labels) <= {i for _, i in visited}, "unreachable observer")
    return edges


def inspect_events(defs, units, metrics):
    text = (ROOT / "scylla/src/observability/driver_tracing.rs").read_text()
    _, body = text.split("macro_rules! await_in_span {")
    macro, _ = body.split("pub(crate) use await_in_span;")
    require(sha256(macro.encode()).hexdigest() == TRACE_MACRO, "unexpected span expansion")
    _history(defs)
    counters = _metrics(defs, metrics)
    fiber, = units["fiber"]["coroutines"]
    decisions = _fiber(fiber)
    edges = _project(fiber) | _request(units["wrapper"])
    return dict(counters=counters, edges=sorted(edges), decisions=decisions, macro=TRACE_MACRO)
