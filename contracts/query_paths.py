"""Follow admitted public inputs to Connection and the winning result to the caller."""

from collections import Counter

from cpp_contracts.rust_frontend.effects import at, result

from async_paths import FRAME, RESULT, Path, require, yields
from completion_evidence import METHODS, RESPONSE
from prepared_evidence import (
    A, ARGS, B, BATCH, C, CLONE, CONNECTION, DEREF, EXEC, PREP, SELF, SESSION, STMT,
    call_indexes, effects, execute_inputs, ok, one, paths, ref,
)
from query_wire import THIS, borrowed

QUERY = CONNECTION + "query_raw_with_consistency"
SEND = "network::connection::RouterHandle::send_request"
BIND = PREP + "serialize_values"
REQUEST = "scylla_cql::frame::request::"
BATCH_TYPE = "statement::batch::Batch::"
RAW = ("<serialize::raw_batch::RawBatchValuesIteratorAdapter<BVI, CTX> as "
       "serialize::raw_batch::RawBatchValuesIterator<'bvi>>::serialize_next")
FIRST = ("<statement::batch::batch_values::BatchValuesFirstSerializedIterator<'f, BVI> as "
         "scylla_cql::serialize::batch::BatchValuesIterator<'f>>::serialize_next")
ITER = "scylla_cql::serialize::batch::BatchValuesIterator::"
CONVERT = "response::request_response::QueryResponse::into_non_error_query_response"
RESULTS = "response::query_result::"
OUTPUT = RESULTS + "QueryResult::"
DATA = RESULTS + "QueryRowsResult::"
FILTER = "frame::response::Response::into_non_error_response"
MAP = RESPONSE + "into_query_result_and_paging_state_with_maybe_unknown_coordinator"
ERROR = "errors::RequestAttemptError"
DATABASE = "<errors::RequestAttemptError as std::convert::From<scylla_cql::frame::response::Error>>::from"
WIDEN = "errors::RequestError::into_execution_error"
OPTION = ("construct", "std::option::Option")
NONE = (*OPTION, "None")
TRY = "std::ops::Try::branch"
INTO = ("function", "std::convert::Into::into")
TABLETS = at(SELF, ".features", ".protocol_features", ".tablets_v2_supported")


def entered(units):
    """The completion suite checks admission and all early exits."""
    routes = {}
    for name, count in (("query_unpaged", 3), ("query_single_page", 3), ("execute_single_page", 4),
                        ("execute_unpaged", 5), ("execute_bound_unpaged", 4), ("execute_bound_single_page", 3)):
        manual = name.endswith("single_page")
        query = name.startswith("query")
        target = SESSION + ("do_" + name if query else "execute")
        found = 0
        for row in paths(units, SESSION + name, count, 1):
            e = row["events"]
            if not call_indexes(e, target):
                continue
            found += 1
            args = e[one(e, target)][5:]
            if query:
                require(e[5][2:] == ("std::convert::Into::into", at(FRAME, 1))
                        and args == (ref(result(5)), at(FRAME, 2), *((at(FRAME, 3),) if manual else ())),
                        "substituted public query input")
                continue
            if "bound" in name:
                pair = (ref(ARGS, ".prepared"), ref(ARGS, ".values"))
                token = 2
            else:
                i = one(e, BIND)
                require(e[i][3:] == (ref(FRAME, 2, "*"), ref(FRAME, 1)) and e[i+1][2:] == (TRY, result(i))
                        and e[i+2] == ("branch", result(i+1), "Continue"), "execute without successful binding")
                pair = (ref(FRAME, 2, "*"), ref(result(i+1), "Continue", 0))
                token = 3
            require(args[:2] == pair and args[-1][2] == ("Manual" if manual else "Unpaged")
                    and (args[-2] == ref(FRAME, token) if manual else args[-3] == NONE), "wrong execute inputs")
        require(found >= 2, "missing public dispatch " + name)
        routes[name] = found
    for row in paths(units, SESSION + "batch", 2):
        require(row["events"][0][2:] == (SESSION + "execute_batch", ref(SELF), ref(ARGS), at(FRAME, 2)),
                "wrong batch inputs")
    return dict(routes, batch=2)


def attempt(units):
    seen = Counter()
    for name, count in (("query", 7), ("execute", 2), ("execute_batch", 2)):
        for row in paths(units, SESSION + name, count, 1):
            e = row["events"]
            if name == "query":
                require(e[0][2:] == ("scylla_cql::serialize::row::SerializeRow::is_empty", ref(FRAME, 3, "*"))
                        and e[1][:2] == ("branch", result(0)), "wrong values guard")
                if e[1][2]:
                    require(e[one(e, QUERY)][4:] == (ref(FRAME, 5, "*"), at(FRAME, 1), at(FRAME, 6, "*"),
                            at(FRAME, 7, "*"), result(4)) and e[4][2:] == (CLONE, ref(FRAME, 8, "*")),
                            "wrong QUERY arguments")
                else:
                    require(e[one(e, CONNECTION + "prepare")][4:] == (ref(FRAME, 5, "*"),),
                            "prepared a different query")
                    if not call_indexes(e, EXEC):
                        require(not call_indexes(e, QUERY), "fell back to unbound query")
                        continue
                    stmt = ref(result(12), "Continue", 0)
                    require(e[one(e, BIND)][3:] == (stmt, ref(FRAME, 3, "*")) and
                            e[one(e, EXEC)][4][1][4:10] == (stmt, ref(result(18), "Continue", 0), at(FRAME, 1),
                            at(FRAME, 6, "*"), at(FRAME, 7, "*"), ref(FRAME, 8, "*")), "lost implicit binding")
            elif name == "execute":
                require(e[one(e, EXEC)][4:] == (ref(FRAME, 1),), "wrong execute args")
            else:
                require(e[one(e, BATCH)][4:] == (ref(ARGS), *(at(FRAME, i) for i in range(2, 7))),
                        "wrong batch callback")
            if e[-1][0] == "return":
                j = one(e, "std::result::Result::<T, E>::and_then")
                polls = call_indexes(e, "futures::Future::poll")
                require(e[j][3:] == (at(result(polls[-1]), "Ready", 0), ("function", CONVERT))
                        and e[-1] == ("return", result(j)), "response bypassed conversion")
                seen[name] += 1
    require(seen == {"query": 2, "execute": 1, "execute_batch": 1}, "lost attempt route")
    return dict(seen)


def batch_inputs(units):
    """The preserialized routing row replaces, and consumes, exactly row zero."""
    cached, regular = effects(units[FIRST]["effects"], 2)
    take = ("call", "core", "std::option::Option::<T>::take", ("mut", at(THIS, ".first")))
    rest = ("mut", at(THIS, ".rest"))
    require(cached == (take, ("branch", result(0), "Some"),
            ("call", "scylla_cql_core", "scylla_cql::serialize::RowWriter::<'buf>::append_serialize_row",
             ("mut", at(C, "*")), ref(result(0), "Some", 0, "*")),
            ("call", "scylla_cql_core", ITER + "skip_next", rest), ("return", (*OPTION, "Some", ok(("tuple",))[1])))
            and regular == (take, ("branch", result(0), "None"),
            ("call", "scylla_cql_core", ITER + "serialize_next", rest, ref(B, "*"), ("mut", at(C, "*"))),
            ("return", result(2))), "repeated or skipped the first row")
    raw, = effects(units[RAW]["effects"], 1)
    require(raw[0][2:] == ("std::iter::Iterator::next", ("mut", at(THIS, ".contexts")))
            and raw[2][2:] == ("std::option::Option::<T>::unwrap_or", result(0), result(1))
            and raw[3][2:] == ("scylla_cql_core::serialize::batch::BatchValuesIterator::serialize_next", ("mut", at(THIS, ".batch_values_iterator")),
                               ref(result(2)), ("mut", at(B, "*"))) and raw[-1] == ("return", result(3)),
            "misaligned context and row")
    append, = effects(units[BATCH_TYPE + "append_statement"]["effects"], 1)
    require(append[0][2:] == ("std::convert::Into::into", B) and append[1][2:] ==
            ("std::vec::Vec::<T, A>::push", ("mut", at(THIS, ".statements")), result(0)), "wrong append")
    seen = set()
    for row in paths(units, CONNECTION + "prepare_batch", 7):
        e = row["events"]
        if not call_indexes(e, BATCH_TYPE + "append_statement"):
            continue
        require(e[4][2:] == (BATCH_TYPE + "new_from", ref(ARGS)) and e[5][2:] ==
                ("std::iter::IntoIterator::into_iter", ref(ARGS, ".statements"))
                and e[6][2:] == ("std::iter::Iterator::next", ("mut", result(5)))
                and e[7] == ("branch", result(6), "Some"), "changed preparation order")
        item = at(result(6), "Some", 0, "*")
        require(e[8][:2] == ("branch", item), "wrong batch item")
        kind = e[8][2]
        source = ref(item, kind, 0)
        if kind == "Query":
            require(e[9][2:] == ("std::string::String::as_str", ref(item, kind, 0, ".contents"))
                    and e[10][2:] == ("std::collections::HashMap::<K, V, S, A>::get", ref(result(0)), ref(result(9), "*"))
                    and e[11][:2] == ("branch", result(10)), "wrong preparation lookup")
            if e[11][2] == "Some":
                source = ref(result(10), "Some", 0, "*")
                kind = "Implicit"
        i = one(e, CLONE)
        require(e[i][3:] == (source,) and e[i+1][2:] == (BATCH_TYPE + "append_statement",
                ("mut", result(4)), result(i)) and "restart" in row, "wrong preparation replacement")
        seen.add(kind)
    require(seen == {"PreparedStatement", "Query", "Implicit"}, "missing batch entry path")
    return sorted(seen)


def submit(units):
    name = CONNECTION + "send_request"
    wait, = yields(units[name]["coroutines"][0])
    routes = []
    for row in paths(units, name, 4):
        p = Path(row)
        request = p.propagate(p.call("scylla", CONNECTION + "serialize_request", ref(SELF),
                                    ref(ARGS), at(FRAME, 2), at(FRAME, 3)))
        if request is None:
            routes.append("encode failure")
            continue
        handle = p.call("core", DEREF, ref(SELF, ".router_handle"))
        future = p.call("scylla", SEND, ref(handle, "*"), request)
        polled = p.poll(future, wait)
        if polled is None:
            routes.append("pending")
            continue
        reply = p.propagate(polled)
        if reply is None:
            routes.append("transport failure")
            continue
        value = p.call("scylla", CONNECTION + "parse_task_response", ref(SELF), reply, at(FRAME, 4))
        p.finish(("return", value))
        routes.append("parser")
    require(len(set(routes)) == 4, "missing submission route")
    return routes


def execute_submission(row, encoded, wait):
    """Follow each EXECUTE through serialization, submission and its own response."""
    e = row["events"]
    sends = call_indexes(e, SEND)
    parser = CONNECTION + "parse_task_response"
    parses = call_indexes(e, parser)
    p = Path(row)
    # The frame builder and prepared snapshot checker own the prefix.
    p.index = next(k for k, (i, _) in enumerate(p.events) if i == encoded) + 1
    request = p.propagate(result(encoded))
    if request is None:
        require(not sends and not parses, "submitted after serialization failure")
        return "encode failure"
    require(len(sends) == 1, "expected exactly one EXECUTE submission")
    handle = p.call("core", DEREF, ref(SELF, ".router_handle"))
    require(e[sends[0]][4:] == (request,), "sent a different EXECUTE buffer")
    future = p.call("scylla", SEND, ref(handle, "*"), request)
    polled = p.poll(future, wait)
    if polled is None:
        require(not parses, "parsed pending EXECUTE")
        return "pending"
    reply = p.propagate(polled)
    if reply is None:
        require(not parses, "parsed transport failure")
        return "transport failure"
    require(len(parses) == 1, "missing EXECUTE response parser")
    p.call("scylla", parser, ref(SELF), reply, at(result(4), ".cached_metadata"))
    return "parser"


def builders(units):
    seen = Counter()
    submitted = Counter()
    frame, = units[EXEC]["coroutines"]
    wait = yields(frame)[0]
    for name, count in ((QUERY, 3), (EXEC, 125), (BATCH, 100)):
        for row in paths(units, name, count):
            e = row["events"]
            method = CONNECTION + ("serialize_request" if name == EXEC else "send_request")
            if name == BATCH and not call_indexes(e, method):
                continue
            i = one(e, method)
            prepared = name == BATCH and bool(call_indexes(e, CONNECTION + "prepare_batch"))
            stmt = STMT if name == EXEC else at(result(16), "*") if prepared else ARGS
            t = 0 if name != BATCH else 26 if prepared else 8
            require(e[t][2].endswith("::get_timestamp") and e[t][3:] == (ref(stmt),)
                    and e[t+1][2:4] == ("std::option::Option::<T>::or_else", result(t))
                    and e[i][3] == ref(SELF) and e[i][5:] == (True, at(stmt, ".config", ".tracing"),
                    *((NONE,) if name != EXEC else ())), "wrong timestamp, compression, tracing or cache")
            if name == BATCH:
                k = t - 4
                require(e[k][2:] == (DEREF, ref(stmt, ".statements"))
                        and e[k+1][2:] == ("core::slice::<impl [T]>::iter", ref(result(k), "*"))
                        and e[k+2][2:4] == ("std::iter::Iterator::map", result(k+1))
                        and e[k+3][3:] == (at(FRAME, 2), result(k+2))
                        and e[t+2][3:] == (TABLETS, at(FRAME, 5))
                        and e[t+3][2:] == (DEREF, ref(stmt, ".statements"))
                        and e[t+4][2:] == (BATCH_TYPE + "get_type", ref(stmt)), "wrong batch context")
                body = ("construct", REQUEST + "Batch", "Batch", borrowed(ref(result(t+3), "*")), result(t+4),
                        at(FRAME, 3), at(FRAME, 4), result(t+1), result(t-1), result(t+2))
            elif name == EXEC:
                execute_inputs(e)
                submitted[execute_submission(row, i, wait)] += 1
                require(e[2][3:] == (TABLETS, at(ARGS, ".tablet_block_hint"))
                        and e[9][3:] == (at(ARGS, ".page_size"), INTO)
                        and e[10][2:] == (CLONE, ref(ARGS, ".paging_state", "*")), "wrong execute options")
                params = ("construct", REQUEST + "query::QueryParameters", "QueryParameters",
                          at(ARGS, ".consistency"), at(ARGS, ".serial_consistency"), result(1), result(9),
                          result(10), at(result(4), ".skip_metadata"), borrowed(ref(ARGS, ".values", "*")))
                body = ("construct", REQUEST + "execute::Execute", "Execute", result(7), result(8), params, result(2))
            else:
                require(e[2][2:] == (DEREF, ref(ARGS, ".contents")) and e[3][3:] == (at(FRAME, 4), INTO),
                        "wrong query text or size")
                params = ("construct", REQUEST + "query::QueryParameters", "QueryParameters",
                          at(FRAME, 2), at(FRAME, 3), result(1), result(3), at(FRAME, 5), False,
                          borrowed(ref(("opaque", 3, "assignment", 12), "*")))
                body = ("construct", REQUEST + "Query", "Query", borrowed(ref(result(2), "*")), params)
            require(e[i][4] == ref(body), "wrong frame operands " + name)
            seen[name + ("-prepared" if prepared else "")] += 1
    require(seen == {QUERY: 3, EXEC: 125, BATCH: 48, BATCH + "-prepared": 48}, "missing frame path")
    require(submitted == {"encode failure": 1, "pending": 1, "transport failure": 1, "parser": 122},
            "changed EXECUTE submission coverage")
    return {"builders": dict(seen), "execute_submission": dict(submitted)}


def err(value):
    return ("return", ("construct", RESULT, "Err", value))


def classify(graph):
    seen = set()
    for row in effects(graph, 8):
        p = Path({"events": row})
        tag = p.branch(A, "Error", "Ready", "Result", "Authenticate", "AuthSuccess", "AuthChallenge", "Supported", "Event")
        seen.add(tag)
        if tag == "Error":
            p.finish(err(at(A, tag, 0)))
        else:
            args = () if tag == "Ready" else (at(A, tag, 0),)
            p.finish(ok(("construct", "frame::response::NonErrorResponse", tag, *args)))
    require(len(seen) == 8, "missing response tag")
    return sorted(seen)


def unexpected(p, value):
    tag = p.call("scylla_cql", "scylla_cql::frame::response::NonErrorResponse::to_response_kind", ref(value))
    return err(("construct", ERROR, "UnexpectedResponse", tag))


def convert(graph):
    seen = set()
    for row in effects(graph, 12):
        p = Path({"events": row})
        p.events = [(i, e) for i, e in p.events if e[0] != "drop"]
        response = p.propagate(p.call("scylla_cql", "scylla_cql::" + FILTER, at(A, ".response")))
        if response is None:
            seen.add("Error")
            continue
        tag = p.branch(response, "Ready", "Result", "Authenticate", "AuthSuccess", "AuthChallenge", "Supported", "Event")
        if tag == "Result":
            tag = p.branch(at(response, tag, 0), "Rows", "Void", "Prepared", "SetKeyspace", "SchemaChange")
        seen.add(tag)
        if tag == "Prepared":
            p.finish(unexpected(p, response))
        else:
            p.finish(ok(("construct", RESPONSE[:-2], "NonErrorQueryResponse", response,
                         at(A, ".tracing_id"), at(A, ".warnings"))))
    require(len(seen) == 12, "incomplete conversion")
    return sorted(seen)


def map_rows(graph):
    seen = Counter()
    for row in effects(graph, 152):
        p = Path({"events": row})
        response = at(A, ".response")
        tag = p.branch(response, "Ready", "Result", "Authenticate", "AuthSuccess", "AuthChallenge", "Supported", "Event")
        if tag != "Result":
            expected = unexpected(p, response)
        else:
            payload = at(response, tag, 0)
            tag = p.branch(payload, "Rows", "Void", "Prepared", "SetKeyspace", "SchemaChange")
            data = (*OPTION, "Some", at(payload, "Rows", 0, 0)) if tag == "Rows" else NONE
            page = at(payload, "Rows", 0, 1) if tag == "Rows" else (
                "construct", REQUEST + "query::PagingStateResponse", "NoMorePages")
            args = (data, at(A, ".tracing_id"), at(A, ".warnings"))
            if p.branch(B, "Some", "None") == "Some":
                value = p.call("scylla", OUTPUT + "new", at(B, "Some", 0), *args)
            else:
                value = p.call("scylla", OUTPUT + "new_with_unknown_coordinator", *args)
            expected = ok(("tuple", value, page))
        # MIR also switches on the old discriminant for destructor selection.
        require(all(e[0] in ("branch", "drop") for _, e in p.events[p.index:-1]) and row[-1] == expected,
                "result, coordinator or state changed")
        seen[tag] += 1
    require(len(seen) == 11, "missing result tag")
    return dict(seen)


def accessors(units):
    def single(name, *events):
        require(effects(units[name]["effects"], 1) == [events], "wrong result fields " + name)

    base = ("construct", OUTPUT[:-2], "QueryResult", (*OPTION, "Some", A))
    single(OUTPUT + "new", ("return", (*base, B, C, ("arg", 4))))
    single(OUTPUT + "mock_empty", ("call", "core", "std::default::Default::default"),
           ("return", (*base, NONE, NONE, result(0))))
    rows = at(A, ".deserialized_metadata_and_rows")
    require(effects(units[OUTPUT + "into_rows_result"]["effects"], 2) == [
        (("branch", rows, "Some"), ok(("construct", DATA[:-2], "QueryRowsResult", at(A, ".request_coordinator"),
          at(rows, "Some", 0), at(A, ".tracing_id"), at(A, ".warnings")))),
        (("branch", rows, "None"), err(("construct", RESULTS + "IntoRowsResultError", "ResultNotRows", A)))],
        "rows or metadata replaced")
    kind = at(THIS, ".deserialized_metadata_and_rows")
    require(effects(units[OUTPUT + "result_not_rows"]["effects"], 2) == [
        (("branch", kind, "Some"), err(("construct", RESULTS + "ResultNotRowsError", "ResultNotRowsError"))),
        (("branch", kind, "None"), ok(("tuple",)))], "accepted rows as void")
    for prefix in (OUTPUT, DATA):
        single(prefix + "tracing_id", ("return", at(THIS, ".tracing_id")))
        view = ("cast", "BoxDerefTransmute", "*const [std::string::String]", at(THIS, ".warnings", 0))
        single(prefix + "warnings", ("call", "core", "core::slice::<impl [T]>::iter", ref(view, "*")),
               ("call", "core", "std::iter::Iterator::map", result(0), ("function", "std::string::String::as_str")),
               ("return", result(1)))
    for method, getter in (("rows", "rows_iter"), ("column_specs", "metadata")):
        events, = effects(units[DATA + method]["effects"], 1)
        require(events[0][2:] == ("scylla_cql::frame::response::result::DeserializedMetadataAndRawRows::" + getter,
                ref(THIS, ".raw_rows_with_metadata")) and events[1][3] ==
                (result(0) if method == "rows" else ref(result(0), "*")), "detached row metadata")
    return True


def errors(units):
    execution = "errors::ExecutionError"
    wrapper = f"<{execution} as std::convert::From<{ERROR}>>::from"
    require(effects(units[wrapper]["effects"], 1) == [(("return", ("construct", execution, "LastAttemptError", A)),)],
            "wrong attempt error wrapper")
    frame = "scylla_cql::frame::frame_errors::"
    for source, variant in (("errors::BrokenConnectionError", "BrokenConnectionError"),
                            ("scylla_cql::serialize::SerializationError", "SerializationError"),
                            (frame + "CqlErrorParseError", "CqlErrorParseError"),
                            (frame + "CqlResultParseError", "CqlResultParseError"),
                            (frame + "CqlRequestSerializationError", "CqlRequestSerialization"),
                            (frame + "FrameBodyExtensionsParseError", "BodyExtensionsParseError")):
        wrapper = f"<{ERROR} as std::convert::From<{source}>>::from"
        require(effects(units[wrapper]["effects"], 1) == [(("return", ("construct", ERROR, variant, A)),)],
                "wrong error conversion for " + source)
    require(effects(units[DATABASE]["effects"], 1) == [
        (("return", ("construct", ERROR, "DbError", at(A, ".error"), at(A, ".reason"))),)],
        "server error or reason replaced")
    for e in effects(units[WIDEN]["effects"], 4):
        tag = e[0][2]
        value = at(A, tag, 0)
        if tag == "ConnectionPoolError":
            require(e[1:] == (("call", "core", "std::convert::Into::into", value), ("return", result(1))),
                    "pool error lost")
        else:
            args = () if tag == "EmptyPlan" else (value,)
            require(e[-1] == ("return", ("construct", "errors::ExecutionError", tag, *args)), "lost request error")
    seen = set()
    internal = "<errors::RequestAttemptError as std::convert::From<errors::InternalRequestError>>::from"
    for e in effects(units[internal]["effects"], 53):
        tag = e[0][2]
        if tag == "UnableToAllocStreamId":
            require(e[-1] == ("return", ("construct", ERROR, tag)), "wrong allocation failure")
            continue
        value = at(A, tag, 0)
        pos = 1
        if tag == "CqlResponseParseError":
            tag = e[1][2]
            if tag not in ("CqlResultParseError", "CqlErrorParseError"):
                require(e[-1][1][:3] == ("construct", ERROR, "UnexpectedResponse"), "accepted malformed reply")
                continue
            pos, value = 2, at(value, tag, 0)
        require(e[pos][2:] == ("std::convert::Into::into", value) and e[-1] == ("return", result(pos)),
                "lost transport or parser error")
        seen.add(tag)
    require(len(seen) == 5, "missing internal error branch")
    for row in paths(units, BATCH, 100):
        e = row["events"]
        for j, event in enumerate(e):
            if event[0] == "branch" and event[2] == "Error" and e[j+1][2] != "Unprepared":
                require(e[j+2][2:] == ("std::convert::Into::into", at(event[1], "Error", 0))
                        and e[-1] == err(result(j+2)), "suppressed batch error")
    return sorted(seen)


def results(units):
    seen = Counter()
    for row in paths(units, SESSION + "run_request", 10):
        e = row["events"]
        if call_indexes(e, "std::result::Result::<T, E>::map_err"):
            require(e[11][3:] == (at(result(6), "Ready", 0), ("function", WIDEN)), "wrong selected error")
        if e[-1][:1] == ("return",) and e[-1][1][0] == "construct":
            answer = at(result(12), "Continue", 0)
            require(e[-1] == ok(("tuple", at(answer, ".result"), at(answer, ".coordinator"))),
                    "substituted winner")
    for name, count in (("query", 12), ("execute", 61), ("execute_batch", 65)):
        batch = name == "execute_batch"
        for row in paths(units, SESSION + name, count):
            e = row["events"]
            if batch and len(e) > 6 and e[5][0] == "call" and e[5][2].endswith("::len"):
                require(e[5][3:] == (ref(ARGS, ".statements"),) and e[6][:2] ==
                        ("branch", ("Gt", result(5), ("cast", "u16 as usize", "usize", ("u16", 65535)))),
                        "wrong batch limit")
                if e[6][2]:
                    require(e[-1] == err(("construct", "errors::ExecutionError", "BadQuery",
                            ("construct", "errors::BadQuery", "TooManyQueriesInBatchStatement", result(5)))),
                            "overlarge batch escaped")
            for event in e:
                if event[0] != "branch" or event[2] not in ("Completed", "IgnoredWriteError"):
                    continue
                _, subject, tag = event
                seen[name, tag] += 1
                coord = at(subject[1], 1)
                if batch and tag == "IgnoredWriteError":
                    i = one(e, OUTPUT + "mock_empty")
                    require(e[i][3:] == (coord,) and e[-1] == ok(result(i)), "invalid mock")
                    continue
                i = one(e, METHODS["batch_result" if batch else "convert"])
                value = at(subject, "Completed", 0) if tag == "Completed" else (
                    "construct", RESPONSE[:-2], "NonErrorQueryResponse",
                    ("construct", "scylla_cql::frame::response::NonErrorResponse", "Result",
                     ("construct", "scylla_cql::frame::response::result::Result", "Void")), NONE,
                    result(one(e, "std::default::Default::default")))
                require(e[i][3:] == (value, coord) and e[i+1][2:] == (TRY, result(i)), "wrong winning result")
                if e[i+2] == ("branch", result(i+1), "Continue"):
                    pair = at(result(i+1), "Continue", 0)
                    require(e[-1] == ok(pair if batch else ("tuple", at(pair, 0), at(pair, 1))), "lost converted result")
                else:
                    require(e[i+3][2:] == ("std::ops::FromResidual::from_residual", at(result(i+1), "Break", 0))
                            and e[-1] == ("return", result(i+3)), "lost conversion failure")
    require(len(seen) == 6, "missing return path")
    return {name + "/" + tag: n for (name, tag), n in seen.items()}
