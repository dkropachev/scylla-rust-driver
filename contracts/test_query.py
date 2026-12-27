"""Negative controls for source correspondence and the separate kernel claims."""

from copy import deepcopy
import re

from cpp_contracts.verification.check import invoke

from async_paths import require
from query_paths import CONVERT, DATABASE, EXEC, FILTER, MAP, OUTPUT, QUERY, SEND, builders, classify, convert, errors, map_rows
from query_wire import BATCH_WRITE, batch


def controls(units):
    rejected = {}

    def reject(name, key, check, mutate, reason):
        body = deepcopy(units[key])
        mutate(body)
        try:
            check({**units, key: body})
        except ValueError as error:
            require(reason in str(error), "unrelated source failure for " + name + ": " + str(error))
            rejected[name] = str(error)
            return
        raise ValueError("accepted " + name)

    def calls(unit):
        return (unit.get("coroutines") or [unit["effects"]])[0]["blocks"]

    def substitute(method, new):
        def alter(unit):
            call, = [b for b in calls(unit) if b.get("callee") == method]
            call["callee"] = new
        return alter

    def wrong_buffer(unit):
        send, = [b for b in calls(unit) if b.get("callee") == SEND]
        send["facts"]["args"][1] = {"move": [1, 1, "*", ".other_request"]}

    def suppress(unit):
        value, = [s["value"] for b in calls(unit) for s in b.get("statements", ())
                  if isinstance(s.get("value"), dict) and s["value"].get("variant") == "Err"]
        value["variant"] = "Ok"

    def wrong_result(unit):
        call, = [b for b in calls(unit) if b.get("callee") == OUTPUT + "new"]
        call["args"][-1], call["args"][-2] = call["args"][-2], call["args"][-1]

    def switch_fields(unit):
        value, = [s["value"] for b in calls(unit) for s in b.get("statements", ())
                  if isinstance(s.get("value"), dict) and s["value"].get("variant") == "DbError"]
        value["fields"].reverse()

    def check(name, function):
        return lambda u: function(u[name]["effects"])

    reject("missing execute submission", EXEC, builders, substitute(SEND, "network::connection::omit"),
           "expected exactly one EXECUTE submission")
    reject("wrong execute buffer", EXEC, builders, wrong_buffer, "sent a different EXECUTE buffer")
    reject("reverse batch", BATCH_WRITE, check(BATCH_WRITE, batch),
           substitute("std::iter::Iterator::next", "std::iter::DoubleEndedIterator::next_back"),
           "unexpected arguments or call")
    reject("skip a row", BATCH_WRITE, check(BATCH_WRITE, batch),
           substitute("serialize::raw_batch::RawBatchValuesIterator::serialize_next",
                      "serialize::raw_batch::RawBatchValuesIterator::skip_next"), "unexpected arguments or call")
    reject("suppress server error", FILTER, check(FILTER, classify), suppress, "unexpected path suffix")
    reject("replace error reason", DATABASE, errors, switch_fields, "server error or reason")
    reject("swap warnings and tracing", MAP, check(MAP, map_rows), wrong_result, "unexpected arguments or call")
    reject("accept PREPARED", CONVERT, check(CONVERT, convert), suppress, "unexpected path suffix")
    reject("discard timestamp", QUERY, builders, substitute("std::option::Option::<T>::or_else",
           "std::option::Option::<T>::and_then"), "wrong timestamp")
    return rejected


def alter_claims(code, claims, output, tools):
    # A broken statement must fail at the named theorem. A generic tool
    # failure, a parse error or a timeout does not count.
    project = (output / "model/antt-project.json").read_bytes()
    cache = output / "negative/cache"
    cache.mkdir(parents=True)
    results = {}
    for name, (_, before, after) in claims.items():
        start = code.index(f"pub {name} :")
        end = code.index(f"\n{name} ", start)
        statement = code[start:end]
        require(statement.count(before) == 1, "ambiguous control for " + name)
        root = output / "negative" / name
        (root / "src").mkdir(parents=True)
        (root / "src/Lib.antt").write_text(code[:start] + statement.replace(before, after) + code[end:])
        (root / "antt-project.json").write_bytes(project)
        log = root / "antt.log"
        result = invoke([tools.antt, "check", "src"], root, log, timeout=tools.timeout,
                        environment={"ANTT_CACHE_DIR": str(cache)})
        diag = rf"(TypeMismatch|BoundaryMismatch|NoProofFound|TacticRefused): (?:in `{name}`:|[^\n]*\(in `{name}`\))"
        require(result["status"] == "unproved" and result["exit_code"] and re.search(diag, log.read_text()),
                f"expected rejection of {name}, see {log}")
        results[name] = result
    return results
