"""Check every normal MIR path of the downgrading policy, including its state writes."""

from collections import Counter
from hashlib import sha256

from cpp_contracts.rust_frontend.effects import at, result, trace_effects
from cpp_contracts.rust_frontend.refinement import rust_source

from async_paths import require
from decisions import DATABASE, DB_NO_RETRY, DECISION, ERROR, IDEMPOTENT, NO_RETRY, REQUEST, SERIAL, WRITES
from timeout_evidence import ROOT

MODULE = "policies::retry::downgrading_consistency::"
SESSION = MODULE + "DowngradingConsistencyRetrySession"
TRAIT = "policies::retry::retry_policy::"
POLICY = MODULE + "DowngradingConsistencyRetryPolicy"
FACTORY = f"<{POLICY} as {TRAIT}RetryPolicy>::new_session"
CALLBACK = f"<{SESSION} as {TRAIT}RetrySession>::"
OPTION = "std::option::Option"
CONSISTENCY = "scylla_cql::frame::types::Consistency"
LEVELS = "Any One Two Three Quorum All LocalQuorum EachQuorum Serial LocalSerial LocalOne"
CURRENT = at(REQUEST, ".consistency")
USED = at(("arg", 1), "*", ".was_retry")
SPEND = ("write", USED, True)


def _decision(name, *args):
    return ("return", ("construct", DECISION, name, *args))


STOP = _decision("DontRetry")
IGNORE = _decision("IgnoreWriteError")
SAME = _decision("RetrySameTarget", ("construct", OPTION, "None"))
NEXT = _decision("RetryNextTarget", ("construct", OPTION, "None"))


def reductions():
    for previous in LEVELS.split():
        incoming = (("branch", ("arg", 2), previous),
                    ("call", "scylla", MODULE + "reduction", ("arg", 1), previous == "EachQuorum"))
        yield (*incoming, ("branch", result(1), "Stop"), STOP)
        for level in ("One", "Two", "Three"):
            selected = ("construct", CONSISTENCY, level)
            yield (*incoming, ("branch", result(1), level),
                   ("call", "scylla", MODULE + "log_reduction", ("arg", 2), selected),
                   _decision("RetrySameTarget", ("construct", OPTION, "Some", selected)))


def decisions():
    serial = ("call", "scylla_cql_core", SERIAL, ("ref", CURRENT))
    regular = (serial, ("branch", result(0), False))
    lwt = (serial, ("branch", result(0), True))
    database = ("branch", ERROR, "DbError")
    for tag in NO_RETRY.split() + ["BrokenConnectionError", "UnableToAllocStreamId"]:
        failed = ("branch", ERROR, tag)
        yield (*lwt, failed, STOP)
        if tag == "BrokenConnectionError":
            for idem in (True, False):
                yield (*regular, failed, ("branch", IDEMPOTENT, idem), NEXT if idem else STOP)
        else:
            yield (*regular, failed, NEXT if tag == "UnableToAllocStreamId" else STOP)

    for tag in DB_NO_RETRY.split() + ["IsBootstrapping", "Unavailable", "ReadTimeout", "WriteTimeout",
                                      "Overloaded", "ServerError", "TruncateError"]:
        failure = ("branch", DATABASE, tag)
        yield (*lwt, database, failure, NEXT if tag == "Unavailable" else STOP)
        path = (*regular, database, failure)
        if tag in DB_NO_RETRY.split():
            yield (*path, STOP)
        elif tag == "IsBootstrapping":
            yield (*path, NEXT)
        elif tag in ("Overloaded", "ServerError", "TruncateError"):
            for idem in (True, False):
                yield (*path, ("branch", IDEMPOTENT, idem), NEXT if idem else STOP)
        else:
            yield (*path, ("branch", USED, True), STOP)
            fresh = (*path, ("branch", USED, False))
            count = at(DATABASE, tag, ".alive" if tag == "Unavailable" else ".received")
            reduce = ("call", "scylla", MODULE + "max_likely_to_work_cl", count, CURRENT)
            if tag == "Unavailable":
                yield (*fresh, SPEND, reduce, ("return", result(6)))
            elif tag == "ReadTimeout":
                test = ("call", "scylla", MODULE + "insufficient", count, at(DATABASE, tag, ".required"))
                yield (*fresh, test, ("branch", result(5), True), SPEND, reduce, ("return", result(8)))
                enough = (*fresh, test, ("branch", result(5), False))
                data = at(DATABASE, tag, ".data_present")
                yield (*enough, ("branch", data, False), SPEND, SAME)
                yield (*enough, ("branch", data, True), STOP)
            else:
                yield (*fresh, ("branch", IDEMPOTENT, False), STOP)
                for kind in WRITES.split():
                    write = (*fresh, ("branch", IDEMPOTENT, True), SPEND,
                             ("branch", at(DATABASE, tag, ".write_type"), kind))
                    if kind in ("Simple", "Batch"):
                        test = ("call", "scylla", MODULE + "acknowledged", count)
                        for ack in (True, False):
                            yield (*write, test, ("branch", result(8), ack), IGNORE if ack else STOP)
                    elif kind == "UnloggedBatch":
                        yield (*write, reduce, ("return", result(8)))
                    else:
                        yield (*write, SAME if kind == "BatchLog" else STOP)


def _factory(text, deps, constructor):
    expected = "fn new_session(&self) -> Box<dyn RetrySession> { Box::new(DowngradingConsistencyRetrySession::new()) }"
    require(text.split() == expected.split(), "wrong downgrade factory")
    require([(d["kind"], d["qualified_name"]) for d in deps] == [
        ("internal", "scylla::" + SESSION + "::new"), ("external", "alloc::std::boxed::Box::<T>::new"),
    ] and deps[0]["target_id"] == constructor["target_id"], "wrong downgrade constructor")


def _check(graph, expected, definitions):
    paths = trace_effects(graph)
    require(paths["status"] == "observed" and Counter(p["events"] for p in paths["paths"]) == Counter(expected),
            "wrong policy path, decision or state write")
    for block in graph["blocks"]:
        if block.get("crate") == "scylla":
            callee = definitions[block["callee"]]["source_receipt"]
            require(block["def_hash"] == callee["def_hash"], "wrong downgrade call target")
    return len(paths["paths"])


def inspect_downgrade(driver):
    definitions = {u["source_receipt"]["def_path"]: u for u in driver["profiles"][0]["definitions"]}
    constructor = SESSION + "::new"
    factory = definitions[FACTORY]
    begin, end = (factory["source"][key] for key in ("begin", "end"))
    body = (ROOT / begin["file"]).read_bytes().replace(b"\r\n", b"\n")[begin["offset"]:end["offset"]]
    require(begin["file"] == end["file"] == "scylla/src/policies/retry/downgrading_consistency.rs"
            and sha256(body).hexdigest() == rust_source(driver, factory)["source_sha256"], "stale downgrade factory")
    _factory(body.decode(), factory["dependencies"], definitions[constructor])
    expected = {
        constructor: [(("return", ("construct", SESSION, "DowngradingConsistencyRetrySession", False)),)],
        CALLBACK + "reset": [(("call", "scylla", constructor), ("write", at(("arg", 1), "*"), result(0)),
                              ("return", "unit"))],
        CALLBACK + "decide_should_retry": decisions(),
        MODULE + "max_likely_to_work_cl": reductions(),
    }
    result_tags = definitions[MODULE + "reduction"]["source_receipt"]["result_variants"]
    require([(v["tag"], v["name"]) for v in result_tags] == list(enumerate(("Stop", "One", "Two", "Three"))),
            "reduction tags differ from the scalar contract")
    paths = {k: _check(definitions[k]["source_receipt"]["effects"], v, definitions) for k, v in expected.items()}
    sources = [*expected, FACTORY, *(MODULE + k for k in ("acknowledged", "insufficient", "reduction"))]
    return dict(same_target=1, paths=paths, bindings={k: rust_source(driver, definitions[k]) for k in sources})


def observed_rows(driver):
    """Project the actual callback paths into AnTT guard checks.

    Include both possible results of the count helper by conservatively
    charging every invocation as a same-target retry. The independent
    reduction adapter checks that its only alternative is DontRetry.
    """
    caller, = [u for u in driver["profiles"][0]["definitions"]
               if u["source_receipt"]["def_path"] == CALLBACK + "decide_should_retry"]
    paths = trace_effects(caller["source_receipt"]["effects"])["paths"]
    require(paths, "missing downgrade paths")
    rows = []
    for path in paths:
        events = path["events"]
        uncertain = (("branch", ERROR, "BrokenConnectionError") in events or
                     any(("branch", DATABASE, tag) in events
                         for tag in ("Overloaded", "ServerError", "TruncateError", "WriteTimeout")))
        flag = ("branch", IDEMPOTENT, True) in events
        fresh = ("branch", USED, False) in events
        spent = SPEND in events
        if events[-1][1][0] == "result":
            require(events[-2][:3] == ("call", "scylla", MODULE + "max_likely_to_work_cl"), "opaque action")
            action = "same"
        else:
            action = {STOP: "stop", NEXT: "next", IGNORE: "ignore", SAME: "same"}[events[-1]]
        rows.append("row " + " ".join(str(v).lower() for v in (uncertain, flag, fresh, spent, action)))
    return "abbrev observed : Rows\nobserved =\n  " + " (\n  ".join([*rows, "end"]) + ")" * len(rows)
