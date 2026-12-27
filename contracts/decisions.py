"""Check retry policy dispatch, inputs and decision translation against MIR."""

from collections import Counter

from cpp_contracts.rust_frontend.effects import at, result, trace_effects

MODULE = "policies::retry::default::"
SESSION = MODULE + "DefaultRetrySession"
DECISION = "policies::retry::retry_policy::RetryDecision"
REQUEST = ("arg", 2)
ERROR = at(REQUEST, ".error", "*")
DATABASE = at(ERROR, "DbError", 0)
IDEMPOTENT = at(REQUEST, ".is_idempotent")
SERIAL = "scylla_cql::frame::types::Consistency::is_serial"
NO_RETRY = (
    "BodyExtensionsParseError CqlErrorParseError CqlRequestSerialization CqlResultParseError "
    "NonfinishedPagingState RepreparedMetadataChanged RepreparedIdChanged RepreparedIdMissingInBatch SerializationError UnexpectedResponse"
)
DB_NO_RETRY = (
    "SyntaxError Invalid AlreadyExists FunctionFailure AuthenticationError Unauthorized ConfigError "
    "ReadFailure WriteFailure Unprepared ProtocolError RateLimitReached Other"
)
WRITES = "Simple Batch UnloggedBatch Counter BatchLog Cas View Cdc Other"


def candidates():
    for tag in NO_RETRY.split():
        yield (("branch", ERROR, tag),), "Never"
    yield (("branch", ERROR, "UnableToAllocStreamId"),), "Next"

    def database(tag):
        return (("branch", ERROR, "DbError"), ("branch", DATABASE, tag))

    for tag in DB_NO_RETRY.split():
        yield database(tag), "Never"
    yield database("Unavailable"), "Unavailable"
    yield database("IsBootstrapping"), "Next"

    broken = (("branch", ERROR, "BrokenConnectionError"),)
    for allow in (False, True):
        for prefix in (broken, database("Overloaded"), database("ServerError"), database("TruncateError")):
            yield prefix + (("branch", IDEMPOTENT, allow),), "Next" if allow else "Never"
        fields = [at(DATABASE, "ReadTimeout", field) for field in (".received", ".required", ".data_present")]
        read = ("call", "scylla", MODULE + "retry_read", *fields)
        yield database("ReadTimeout") + (read, ("branch", result(2), allow)), "ReadTimeout" if allow else "Never"
        for kind in WRITES.split():
            tested = ("branch", at(DATABASE, "WriteTimeout", ".write_type"), kind)
            write = ("call", "scylla", MODULE + "retry_write", IDEMPOTENT, kind == "BatchLog")
            yield (database("WriteTimeout") + (tested, write, ("branch", result(3), allow)),
                   "WriteTimeout" if allow else "Never")


def expected():
    serial = ("call", "scylla_cql_core", SERIAL, ("ref", at(REQUEST, ".consistency")))
    none = ("construct", "std::option::Option", "None")
    decisions = {
        "None": ("DontRetry",),
        "Next": ("RetryNextTarget", none),
        "Same": ("RetrySameTarget", none),
    }
    for prefix, candidate in candidates():
        consume = ("call", "scylla", SESSION + "::take_retry", ("mut", at(("arg", 1), "*")),
                   result(len(prefix)), ("construct", MODULE + "RetryCandidate", candidate))
        for tag, decision in decisions.items():
            yield prefix + (serial, consume, ("branch", result(len(prefix) + 1), tag),
                            ("return", ("construct", DECISION, *decision)))


def decision_paths(inventory):
    units = inventory["profiles"][0]["definitions"]
    caller, = [u for u in units if SESSION + " as " in u["qualified_name"]
               and u["qualified_name"].endswith(">::decide_should_retry")]
    local = {u["source_receipt"]["def_path"]: u for u in units}
    graph = caller["source_receipt"]["effects"]
    trace = trace_effects(graph)
    receipt = local[SESSION + "::take_retry"]["source_receipt"]
    inputs, = [p for p in receipt["parameter_projections"] if p["argument"] == 2]
    checks = {
        "input_tags": [(v["tag"], v["name"]) for v in inputs["variants"]]
                      == list(enumerate(("Never", "Next", "Unavailable", "ReadTimeout", "WriteTimeout"))),
        "output_tags": [(v["tag"], v["name"]) for v in receipt["result_variants"]]
                       == list(enumerate(("None", "Same", "Next"))),
        "paths": Counter(p["events"] for p in trace["paths"]) == Counter(expected()),
        "local_calls": bool(graph) and all(
            b["def_hash"] == local[b["callee"]]["source_receipt"]["def_hash"]
            for b in graph["blocks"] if b.get("crate") == "scylla"),
    }
    return {"scope": "normal MIR paths with symbolic callees, external serial method by crate and path",
            "caller": caller["target_id"], "unit_fingerprint": caller["unit_fingerprint"],
            "graph": trace["graph_fingerprint"], "paths": len(trace["paths"]),
            "checks": checks, "passed": all(checks.values())}
