"""Check ordinary rust-dev paths independently from the prepared statement models."""

from collections import Counter
from hashlib import sha256
from itertools import product
from pathlib import Path

from cpp_contracts.rust_frontend.effects import at, result, trace_effects
from cpp_contracts.rust_frontend.suspension import trace_poll_paths
from cpp_contracts.shared.schema import canonical_digest

from async_paths import FRAME, RESULT, Path as PollPath, require, yields
from timeout_evidence import CONNECTION, SESSION, ROOT

HERE = Path(__file__).resolve().parent
CACHE = "client::caching_session::CachingSession::<S>::"
PREP = "statement::prepared::PreparedStatement::"
RAW = "statement::prepared::RawPreparedStatement::<'statement>::"
UNCONFIG = "statement::prepared::UnconfiguredPreparedStatement::"
LOOKUP = CACHE + "add_prepared_statement_owned"
PUBLISH = CACHE + "publish"
ROTATE = "cluster::worker::ClusterWorker::handle_use_keyspace_request"
MATCH = RAW + "matches_bindings"
RECOVER = CONNECTION + "reprepare"
EXEC = CONNECTION + "execute_raw_with_consistency"
BATCH = CONNECTION + "batch_with_consistency"
PARAMS = CONNECTION + "calculate_cached_metadata_params"
ADMIT = "client::limits::AttemptBudget::admit"
COLUMNS = "serialize::row::RowSerializationContext::<'a>::"
COLUMN = "serialize::row::serialize_column"
VALUES = "serialize::row::SerializedValues::from_serializable"
ROW = " as serialize::row::SerializeRow>::serialize"
MAP = "dashmap::DashMap::<K, V, S>::"
DEREF = "std::ops::Deref::deref"
CLONE = "std::clone::Clone::clone"
A, B, C = (("arg", i) for i in (1, 2, 3))
SELF = at(FRAME, 0, "*")
ARGS = at(FRAME, 1, "*")
STMT = at(ARGS, ".prepared_statement", "*")


def ref(value, *path):
    return ("ref", at(value, *path) if path else value)


def ok(value):
    return ("return", ("construct", RESULT, "Ok", value))


def select(inventories):
    revision, = {inv["source_revision"] for inv in inventories}
    require(revision and all(inv["source_dirty"] is False and inv["profiles"][0]["id"] == "rust-dev"
                             for inv in inventories), "require a single clean ordinary build")
    all_units = {}
    for inv in inventories:
        profile = inv["profiles"][0]
        package = profile["configuration"]["package"]
        for unit in profile["definitions"]:
            key = package, unit["source_receipt"]["def_path"]
            all_units.setdefault(key, []).append(unit)
    units = {}
    for line in (HERE / "prepared_sources.tsv").read_text().splitlines():
        package, name, digest = line.split("\t")
        u, = all_units[package, name]
        start, end = (u["source"][k] for k in ("begin", "end"))
        require(name not in units and start["file"] == end["file"]
                and start["file"].startswith(package + "/src/"), "ambiguous preparation source")
        body = (ROOT / start["file"]).read_bytes().replace(b"\r\n", b"\n")[start["offset"]:end["offset"]]
        require(sha256(body).hexdigest() == u["freshness"]["source_fingerprint"] == digest,
                "review changed preparation body " + name)
        units[name] = u["source_receipt"]
    require({name for (pkg, name) in all_units if name.endswith(ROW)} ==
            {name for name in units if name.endswith(ROW)}, "review new SerializeRow implementation")
    for unit in units.values():
        for graph in [unit.get("effects"), *unit.get("coroutines", [])]:
            for block in (graph or {}).get("blocks", []):
                name = block.get("callee")
                if block.get("crate") == "scylla" and name in units:
                    require(block["def_hash"] == units[name]["def_hash"], "substituted callee " + name)
    return units


def effects(graph, count):
    report = trace_effects(graph, stop_at_backedge=True)
    require(report["status"] == "observed" and len(report["paths"]) == count, "unrecognized effect paths")
    return [p["events"] for p in report["paths"]]


def paths(units, name, count, index=0):
    frame = units[name]["coroutines"][index]
    report = trace_poll_paths(frame)
    require(report["status"] == "observed" and len(report["paths"]) == count, "unrecognized paths for " + name)
    return report["paths"]


def lookup(row, wait):
    path = PollPath(row)
    query = path.core("convert::Into::into", at(FRAME, 1))
    session = path.call("core", DEREF, ref(SELF, ".session"))
    epoch = path.call("scylla", SESSION + "keyspace_epoch", ref(session, "*"))
    key = ref(query, ".contents")
    entry = path.call("dashmap", MAP + "get", ref(SELF, ".cache"), key)
    hit = path.branch(entry, "None", "Some") == "Some"
    route = "absent"
    if hit:
        value = ref(entry, "Some", 0)
        raw = path.call("core", DEREF, value)
        equal = path.call("alloc", "std::sync::Arc::<T, A>::ptr_eq", ref(raw, "*", ".epoch"), ref(epoch))
        hit = path.branch(equal, True, False)
        route = "same" if hit else "stale"
    if hit:
        size = path.call("scylla", "statement::unprepared::Statement::get_validated_page_size", ref(query))
        raw = path.call("core", DEREF, value)
        handle = path.call("scylla", UNCONFIG + "make_configured_handle", ref(raw, "*", ".raw"),
                           at(query, ".config"), size)
    else:
        text = path.call("core", CLONE, key)
        owner = path.call("core", DEREF, ref(SELF, ".session"))
        prepare = path.call("scylla", SESSION + "prepare", ref(owner, "*"), query)
        drops = [e[2] for e in row["events"][:prepare[1]] if e[0] == "drop-site"]
        require(any("dashmap::" in d for d in drops) and
                (route == "absent" or any(d.startswith("dashmap::") for d in drops)), "live shard guard")
        response = path.poll(prepare, wait)
        if response is None:
            return route + "-pending"
        handle = path.propagate(response)
        if handle is None:
            return route + "-error"
    path.call("scylla", PREP + "set_use_cached_result_metadata", ("mut", handle), at(SELF, ".use_cached_metadata"))
    if not hit:
        raw = path.call("scylla", PREP + "make_unconfigured_handle", ref(handle))
        path.call("scylla", PUBLISH, ref(SELF), text,
                  ("construct", "client::caching_session::CacheEntry", "CacheEntry", epoch, raw))
    path.finish(ok(handle))
    return route + "-ok"


def cache(units):
    wait, = yields(units[LOOKUP]["coroutines"][0])
    cases = sorted(lookup(row, wait) for row in paths(units, LOOKUP, 7))
    require(set(cases) == {"same-ok"} | {k + "-" + v for k in ("absent", "stale")
                                           for v in ("pending", "error", "ok")}, "missing cache branch")
    read, = effects(units[SESSION + "keyspace_epoch"]["effects"], 1)
    require(read[0][3:] == (ref(A, "*", ".cluster", ".keyspace_epoch"),)
            and read[1][2:] == ("arc_swap::ArcSwapAny::<T, S>::load_full", ref(result(0), "*"))
            and read[2] == ("return", result(1)), "unrelated generation")
    rotated, = [p["events"] for p in paths(units, ROTATE, 2) if p["events"][-1][0] == "return"]
    require(rotated[5] == ("branch", result(4), "Ready") and rotated[10:13] == (
        ("call", "core", DEREF, ref(FRAME, 1, ".epoch")), ("call", "alloc", "std::sync::Arc::<T>::new", ("tuple",)),
        ("call", "arc_swap", "arc_swap::ArcSwapAny::<T, S>::store", ref(result(10), "*"), result(11)))
        and rotated[13][2:] == ("tokio::sync::oneshot::Sender::<T>::send", at(FRAME, 1, ".response_chan"),
                                at(result(4), "Ready", 0)), "switch must rotate before acknowledgement")
    for name in (PREP + "make_unconfigured_handle", UNCONFIG + "make_configured_handle"):
        e, = effects(units[name]["effects"], 1)
        require(e[0] == ("call", "core", CLONE, ref(A, "*", ".shared")), "handle lost shared data")
        fields = e[-1][1][3:]
        require(fields == ((result(0), result(2)) if name.startswith(PREP)
                           else (B, result(1), result(0), C, result(2))), "handle lost query options")
    return cases


def publication(graph):
    table = ref(A, "*", ".cache")
    observed = set()
    for e in effects(graph, 3):
        require(e[:3] == (("call", "std", "std::sync::Mutex::<T>::lock", ref(A, "*", ".publication")),
                          ("call", "core", "std::result::Result::<T, E>::unwrap", result(0)),
                          ("call", "dashmap", MAP + "len", table)), "unlocked publication")
        require(e[3][:2] == ("branch", ("Eq", result(2), at(A, "*", ".max_capacity"))), "wrong capacity")
        full = e[3][2]
        n = 4
        if full:
            require(e[4] == ("call", "dashmap", MAP + "contains_key", table, ref(B))
                    and e[5][:2] == ("branch", result(4)), "wrong replacement key")
            n = 6
            if not e[5][2]:
                require(e[6:16] == (
                    ("call", "dashmap", MAP + "iter", table),
                    ("call", "core", "std::iter::Iterator::next", ("mut", result(6))),
                    ("call", "core", "std::option::Option::<T>::unwrap", result(7)),
                    ("call", "dashmap", "dashmap::mapref::multiple::RefMulti::<'a, K, V>::key", ref(result(8))),
                    ("call", "core", CLONE, ref(result(9), "*")), ("drop", result(8)), ("drop", result(6)),
                    ("call", "dashmap", MAP + "remove", table, ref(result(10))),
                    ("drop", result(13)), ("drop", result(10))), "wrong victim or guard lifetime")
                n = 16
        require(e[n:] == (("call", "dashmap", MAP + "insert", table, B, C),
                          ("drop", result(n)), ("drop", result(1)), ("return", "unit")), "insert outside lock")
        observed.add(n)
    require(observed == {4, 6, 16}, "missing publication route")
    return sorted(observed)


def call_indexes(events, name):
    return [i for i, e in enumerate(events) if e[0] == "call" and e[2] == name]


def one(events, name):
    calls = call_indexes(events, name)
    require(len(calls) == 1, "missing or duplicate " + name)
    return calls[0]


def binding(units):
    serialize = PREP + "serialize_values"
    bound = "statement::bound::BoundStatement"
    values = ref(B, "*")
    require(effects(units[PREP + "bind"]["effects"], 1) == [
        (("call", "scylla", bound + "::new", A, values), ("return", result(0)))], "wrong bind receiver")
    error, success = effects(units[bound + "::new"]["effects"], 2)
    require(error[:2] == success[:2] == (("call", "scylla", serialize, ref(A), values),
            ("call", "core", "std::ops::Try::branch", result(0))) and error[2:] == (
        ("branch", result(1), "Break"), ("call", "core", "std::ops::FromResidual::from_residual",
                                         at(result(1), "Break", 0)), ("drop", A), ("return", result(3)))
        and success[2:] == (("branch", result(1), "Continue"),
                            ok(("construct", bound, "BoundStatement", A, at(result(1), "Continue", 0)))),
        "bind mixed the statement and row or erased a failure")
    require(effects(units[serialize]["effects"], 1) == [(
        ("call", "scylla", PREP + "get_prepared_metadata", ref(A, "*")),
        ("call", "scylla_cql_core", "scylla_cql::" + COLUMNS + "from_prepared", ref(result(0), "*")),
        ("call", "scylla_cql_core", "scylla_cql::" + VALUES, ref(result(1)), values),
        ("return", result(2)))], "unrelated row context")
    ctx, = effects(units[COLUMNS + "from_prepared"]["effects"], 1)
    require(ctx[0][3:] == (ref(A, "*", ".col_specs"),) and ctx[1][1][3:] == (ref(result(0), "*"),),
            "wrong marker layout")
    constructor = units[VALUES]["effects"]
    build, = effects(constructor, 1)
    require(build[4][4][2:] == (values, ref(A, "*")) and
            effects(constructor["closures"][1]["effects"], 1) == [(
                ("call", "scylla_cql_core", "serialize::row::SerializeRow::serialize", ref(A, 0, "*"),
                 ref(A, 1, "*"), ("mut", at(B, "*"))), ("return", result(0)))],
            "wrong serializer arguments")
    write, = effects(units[COLUMN]["effects"], 1)
    require(write[:3] == (
        ("call", "scylla_cql_core", "serialize::writers::RowWriter::<'buf>::make_cell_writer", ("mut", at(C, "*"))),
        ("call", "scylla_cql_core", "frame::response::result::ColumnSpec::<'frame>::typ", ref(B, "*")),
        ("call", "scylla_cql_core", "serialize::value::SerializeValue::serialize", ref(A, "*"),
         ref(result(1), "*"), result(0))), "cell did not receive its declared type")
    return {name: row_paths(name, u["effects"]) for name, u in units.items() if name.endswith(ROW)}


def row_paths(name, graph):
    writer = ("mut", at(C, "*"))
    if name.startswith("<(T"):
        n = name.split(" as ")[0].count("T")
        branches = effects(graph, n + 2)
        for j, e in enumerate(branches):
            require(e[0][2:] == (COLUMNS + "columns", ref(B, "*"))
                    and e[1] == ("branch", ("Eq", ("PtrMetadata", result(0)), ("usize", n)), j <= n),
                    "wrong tuple arity")
            if j > n:
                require("WrongColumnCount" in str(e) and e[-1][1][2] == "Err", "ignored wrong arity")
                continue
            for i in range(min(j + 1, n)):
                k = 2 + 3 * i
                require(e[k:k+3] == (
                    ("call", "scylla_cql_core", COLUMN, ref(A, "*", i),
                     ref(("offset", at(result(0), "*"), i, n)), writer),
                    ("call", "core", "std::ops::Try::branch", result(k)),
                    ("branch", result(k+1), "Continue" if i < j else "Break")), "tuple marker or failure order")
            require(e[-1] == (ok(("tuple",)) if j == n else ("return", result(5 + 3*j))),
                    "wrong tuple return")
    elif name.startswith(("<()", "<[u8;")):
        branches = effects(graph, 2)
        for i, e in enumerate(branches):
            require(e[0][2:] == (COLUMNS + "columns", ref(B, "*")) and e[1][2].endswith("::is_empty")
                    and e[2] == ("branch", result(1), i == 0) and
                    (e[-1] == ok(("tuple",)) if i == 0 else "WrongColumnCount" in str(e)), "empty binding")
    elif name.startswith(("<std::vec", "<&'a")):
        branches = effects(graph, 4)
        require("WrongColumnCount" in str(branches[0]) and branches[0][3] ==
                ("branch", ("Ne", result(1), result(2)), True), "wrong slice arity")
        for e in branches[1:]:
            k = one(e, "std::iter::Iterator::zip")
            require(e[3] == ("branch", ("Ne", result(1), result(2)), False)
                    and e[4][2:] == (COLUMNS + "columns", ref(B, "*"))
                    and e[k][3:] == (result(5), result(k-1)), "wrong slice zip")
            for i in call_indexes(e, COLUMN):
                require(e[i][3:] == (ref(result(k+2), "Some", 0, 1, "*"),
                        ref(result(k+2), "Some", 0, 0, "*"), writer), "wrong cell pair")
    elif "Map<" in name:
        branches = effects(graph, 5)
        require(any("ValueMissingForColumn" in str(e) for e in branches)
                and any("NoColumnWithName" in str(e) for e in branches), "missing map rejection")
        for e in branches:
            require(e[3][3:] == (ref(B, "*", ".columns", "*"),), "map iteration order")
            for i in call_indexes(e, COLUMN):
                marker = ref(result(5), "Some", 0, "*")
                require(e[7][2].endswith("::name") and e[7][3] == marker
                        and e[8][2].endswith("::get") and e[8][3:] == (ref(A, "*"), ref(result(7), "*"))
                        and e[i][3:] == (ref(result(8), "Some", 0, "*"), marker, writer),
                        "wrong name or map value")
    else:
        branches = effects(graph, 1)
        require(name.startswith(("<&T ", "<std::boxed::Box<T>")) and
                branches[0][-2][2] == "serialize::row::SerializeRow::serialize", "unknown row implementation")
    return len(branches)


def comparison(graph):
    success, *errors = effects(graph, 4)
    new, old = at(A, "*", ".prepared_response", ".prepared_metadata"), at(result(0), "*")
    require(success[0][2:] == (PREP + "get_prepared_metadata", ref(B, "*"))
            and success[1] == ("branch", ("Eq", at(new, ".col_count"), at(old, ".col_count")), True)
            and success[2][2:] == ("std::cmp::PartialEq::eq", ref(new, ".col_specs"), ref(old, ".col_specs"))
            and success[3] == ("branch", result(2), True) and
            [e[3] for e in success[4:6]] == [ref(new, ".pk_indexes"), ref(old, ".pk_indexes")]
            and success[6] == ("branch", ("Eq", result(4), result(5)), True)
            and success[7][3] == ref(new, ".pk_indexes")
            and success[9][2:] == ("std::iter::Iterator::zip", result(8), ref(old, ".pk_indexes"))
            and success[10][2:] == ("std::iter::Iterator::all", ("mut", result(9)),
                                     ("closure", MATCH + "::{closure#0}"))
            and success[11] == ("return", result(10)), "wrong bind layout comparison")
    for n, e in zip((6, 3, 1), errors, strict=True):
        require(e == (*success[:n], ("branch", success[n][1], False), ("return", False)),
                "accepted changed bind layout")
    def test(field):
        return ("Eq", at(B, 0, "*", field), at(B, 1, "*", field))
    require(effects(graph["closures"][0]["effects"], 2) == [
        (("branch", test(".index"), True), ("return", test(".sequence"))),
        (("branch", test(".index"), False), ("return", False))], "wrong partition positions")
    return ["count", "specs", "index", "sequence"]


def prepare(units):
    successes = []
    for row in paths(units, CONNECTION + "prepare_raw", 14):
        e = row["events"]
        require(e[0][2:] == (DEREF, ref(ARGS, ".contents"))
                and e[1][2:] == (CONNECTION + "send_keyspace_request", ref(SELF),
                    ref(("construct", "scylla_cql::frame::request::Prepare", "Prepare", ref(result(0), "*"))),
                    ("construct", "network::connection::stream_slots::KeyspaceRequest", "Prepare"),
                    at(ARGS, ".config", ".tracing")),
                "wrong PREPARE target or query")
        if e[-1] == ok(result(18)):
            response = at(result(10), "Continue", 0)
            require(e[18][2:5] == (RAW + "new", ref(ARGS), at(response, ".response", "Result", 0, "Prepared", 0)),
                    "wrong preparation identity")
            successes.append(row["blocks"])
        else:
            require(not call_indexes(e, RAW + "new"), "constructor on failed preparation")
    require(len(successes) == 1, "missing PREPARED")
    for row in paths(units, SESSION + "prepare_nongeneric", 11):
        e = row["events"]
        fallback = any(a[0] == "call" and a[2].endswith("::iter_working_connections_to_shards") for a in e)
        require(fallback == (("branch", at(result(12), "Ready", 0, "Err", 0), "AllAttemptsFailed") in e),
                "fallback masked a disagreement")
    for row in paths(units, SESSION + "prepare_on_all", 9):
        e = row["events"]
        require(e[1][2:] == ("futures::future::join_all", result(0)), "did not join all responses")
        if not call_indexes(e, "std::iter::Iterator::next"):
            continue
        if e[24][2] == "None":
            require(e[-1] == ok(result(19)), "did not retain first success")
            continue
        new, previous = ref(result(23), "Some", 0), ref(result(19))
        require(e[25][2:] == (PREP + "get_id", previous) and e[26][2:] == (RAW + "get_id", new)
                and e[27][2:] == ("std::cmp::PartialEq::ne", ref(result(25)), ref(result(26)))
                and e[28][:2] == ("branch", result(27)), "different prepared IDs")
        if e[28][2]:
            require(e[-1][1][3][2] == "PreparedStatementIdsMismatch", "ID conflict hidden")
        else:
            require(e[29][2:] == (MATCH, new, previous) and e[30][:2] == ("branch", result(29)),
                    "changed markers on another target")
            require(("restart" in row) if e[30][2] else e[-1][1][3][2] == "PreparedMetadataMismatch",
                    "wrong metadata disagreement branch")
    return successes


def recovery(units):
    outcomes = Counter()
    for row in paths(units, RECOVER, 10):
        e = row["events"]
        require(e[0][2:] == ("std::convert::Into::into", at(FRAME, 1))
                and e[1][2:] == (CONNECTION + "prepare_raw", ref(SELF), ref(result(0))),
                "changed reprepare target or text")
        if e[-1][0] == "suspend" or e[11][2] == "Break":
            require(not call_indexes(e, RAW + "into_response"), "failed preparation reused")
            continue
        new, old = ref(result(10), "Continue", 0), ref(FRAME, 2, "*")
        require(e[15][2:] == (RAW + "get_id", new) and e[16][2:] == (PREP + "get_id", old)
                and e[17][2:] == ("std::cmp::PartialEq::ne", ref(result(15)), ref(result(16)))
                and e[18][:2] == ("branch", result(17)), "wrong ID gate")
        if e[18][2]:
            require(e[-1][1][3][2] == "RepreparedIdChanged", "lost ID error")
            outcomes["changed-id"] += 1
            continue
        require(e[19][2:] == (MATCH, new, old) and e[20][:2] == ("branch", result(19)), "wrong marker gate")
        if not e[20][2]:
            require(e[-1][1][3][2] == "RepreparedMetadataChanged", "lost marker error")
            outcomes["changed-markers"] += 1
            continue
        require(e[21][2:] == (RAW + "into_response", new[1]) and e[-1] == ok(("tuple",)), "bad reprepare result")
        writes = call_indexes(e, PREP + "update_current_result_metadata")
        require(e[24][:2] == ("branch", result(23)) and e[23][2].endswith("::is_none"), "wrong version test")
        if e[24][2]:
            require(writes == [26], "retained stale v4 columns")
        for i in writes:
            require(e[i-1][2:] == ("std::sync::Arc::<T>::new", at(result(21), ".result_metadata"))
                    and e[i][3:] == (old, result(i-1)), "unrelated column update")
        outcomes["refresh" if writes else "preserve"] += 1
    require(outcomes == {"changed-id": 1, "changed-markers": 1, "refresh": 3, "preserve": 3},
            "missing recovery case")
    return dict(outcomes)


def execute_inputs(e):
    require(e[3:9] == (
        ("call", "scylla", PREP + "get_current_result_metadata", ref(STMT)),
        ("call", "scylla", PARAMS, ref(SELF), ref(STMT), ref(result(3))),
        ("call", "scylla", PREP + "get_id", ref(STMT)),
        ("call", "core", "std::convert::AsRef::as_ref", ref(result(5), "*")),
        ("call", "core", "std::convert::Into::into", ref(result(6), "*")),
        ("call", "core", "std::option::Option::<T>::map", at(result(4), ".result_metadata_id"),
         ("function", "std::convert::Into::into"))), "wrong snapshot or EXECUTE ID")
    request = e[one(e, CONNECTION + "serialize_request")][4][1]
    require(request[1:5] == ("scylla_cql::frame::request::execute::Execute", "Execute", result(7), result(8))
            and request[5][-2:] == (at(result(4), ".skip_metadata"),
                    ("construct", "std::borrow::Cow", "Borrowed", ref(ARGS, ".values", "*"))),
            "altered execute ID, skip flag or values")
    for i in call_indexes(e, CONNECTION + "parse_task_response"):
        require(e[i][3:] == (ref(SELF), at(result(32), "Continue", 0), at(result(4), ".cached_metadata")),
                "decoded against a different metadata snapshot")


def dispatch(units, name):
    batch = name == BATCH
    results = Counter()
    for row in paths(units, name, 100 if batch else 125):
        e = row["events"]
        if not batch:
            execute_inputs(e)
        auth = call_indexes(e, ADMIT)
        calls = call_indexes(e, RECOVER)
        invalid = [i for i, a in enumerate(e) if a[0] == "branch" and a[2] == "Unprepared"]
        if not invalid:
            require(not auth and not calls and "restart" not in row, "replay without UNPREPARED")
            continue
        k, = invalid
        missing = ref(e[k][1], "Unprepared", ".statement_id")
        if not batch:
            require(e[k+1][2:] == (PREP + "get_id", ref(STMT))
                    and e[k+2][2:] == ("std::cmp::PartialEq::ne", ref(missing), ref(result(k+1)))
                    and e[k+3][:2] == ("branch", result(k+2)), "ignored error ID")
            if e[k+3][2]:
                require(not auth and not calls and e[-1] == ok(e[k][1][1][1][1][1]), "replayed unrelated error")
                results["unrelated"] += 1
                continue
        require(len(auth) == 1, "missing or repeated debit")
        i, = auth
        require(e[i][3:] == ((ref(FRAME, 6) if batch else ref(ARGS, ".attempts")),)
                and e[i+1][:2] == ("branch", result(i)), "unshared reprepare budget")
        if not e[i+1][2]:
            require(not calls and e[-1][0] == "return" and
                    (e[-1][1][2] == "Err" if batch else e[-1] == ok(e[k][1][1][1][1][1])), "lost denied error")
            results["denied"] += 1
            continue
        handle = ref(STMT)
        if batch:
            j = one(e, "std::iter::Iterator::find_map")
            require(e[j][4][2:] == (missing,) and e[j+1][:2] == ("branch", result(j)), "wrong batch ID")
            if e[j+1][2] == "None":
                require(not calls and e[-1][1][3][2] == "RepreparedIdMissingInBatch", "unknown batch ID")
                results["absent"] += 1
                continue
            handle = ref(result(j), "Some", 0, "*")
        j, = calls
        require(j > i and e[j-1][2:] == (PREP + "get_statement", handle)
                and e[j][3:] == (ref(SELF), result(j-1), handle), "substituted recovery receiver or query")
        if "restart" in row:
            require(e[j+10][2:] == ("std::ops::Try::branch", at(result(j+5), "Ready", 0))
                    and e[j+11] == ("branch", result(j+10), "Continue"), "restart without reprepare success")
            results["resend"] += 1
        else:
            results[e[-1][0]] += 1
    expected = ({"denied": 2, "absent": 8, "suspend": 8, "resend": 8, "return": 8} if batch else
                {"denied": 3, "unrelated": 3, "suspend": 12, "resend": 12, "return": 12})
    require(results == expected, "unexpected recovery routes")
    return dict(results)


def members(frame):
    # Match the iterator's closure, including unprepared text and a mismatched ID.
    closure, = [c for c in frame["closures"] if c["def_path"].endswith("::{closure#5}")]
    hit, miss, text = effects(closure["effects"], 3)
    item = at(B, "*")
    stmt = ref(item, "PreparedStatement", 0)
    none = ("return", ("construct", "std::option::Option", "None"))
    require(hit[:3] == miss[:3] == (("branch", item, "PreparedStatement"),
            ("call", "scylla", PREP + "get_id", stmt),
            ("call", "core", "std::cmp::PartialEq::eq", ref(result(1), "*"), ref(A, "*", 0, "*")))
            and hit[3:] == (("branch", result(2), True),
                            ("return", ("construct", "std::option::Option", "Some", stmt)))
            and miss[3:] == (("branch", result(2), False), none)
            and text == (("branch", item, "Query"), none), "reprepared unrelated batch member")
    return closure["def_path"]


def metadata(unit):
    """Interpret the decision's finite domain, including the nested tuple discriminants.

    References are immutable in this graph. Track the snapshot by identity.
    The two reviewed promoted empty slices supply the empty ID.
    """
    graph = unit["effects"]["blocks"]
    covered = set()
    for columns, extension, opted, version in product((0, 7), (False, True), (False, True), (None, b"version")):
        env = {1: {".features": {".protocol_features": {".scylla_metadata_id_supported": extension}}},
               2: "statement", 3: "snapshot"}

        def operand(x):
            if isinstance(x, bool):
                return x
            if "operation" in x:
                require(x["operation"] == "Eq", "unexpected metadata comparison")
                a, b = map(operand, x["args"])
                return a == b
            if "tuple" in x:
                return tuple(map(operand, x["tuple"]))
            if "promoted" in x:
                require(x["promoted"] in ([unit["def_hash"], 0], [unit["def_hash"], 1]), "wrong empty ID")
                return b""
            if "cast" in x:
                require(x["cast"].startswith("PointerCoercion(Unsize") and x["type"] == "&[u8]", "wrong ID cast")
                return operand(x["operand"])
            if "usize" in x:
                return x["usize"]
            if "variant" in x:
                fields = tuple(map(operand, x["fields"]))
                if x["variant"] == "CachedMetadataParameters":
                    return fields
                require(x["variant"] in ("Some", "None"), "unexpected metadata option")
                return fields[0] if x["variant"] == "Some" else None
            kind = next(k for k in ("tag", "ref", "copy", "move") if k in x)
            root, *fields = x[kind]
            value = env[root]
            while fields:
                field = fields.pop(0)
                if field == "Some":
                    require(value is not None and fields.pop(0) == 0, "unavailable metadata")
                elif field != "*":
                    value = value[field]
            return int(value is not None) if kind == "tag" else value

        index = 0
        for _ in graph:
            block = graph[index]
            covered.add(index)
            for s in block["statements"]:
                if "clear" in s:
                    env.pop(s["clear"], None)
                else:
                    dest, = s["dest"]
                    env[dest] = operand(s["value"])
            if block["kind"] == "return":
                break
            if block["kind"] == "switch":
                case, = block["cases"]
                index = case["target"] if operand(block["discr"]) == case["value"] else block["otherwise"]
                continue
            if block["kind"] == "call":
                name, args = block["callee"], list(map(operand, block["args"]))
                if name == DEREF or name == "std::option::Option::<T>::as_ref":
                    answer, = args
                elif name.endswith("::col_count") or name.endswith("::id"):
                    require(args == ["snapshot"], "wrong snapshot")
                    answer = columns if name.endswith("::col_count") else version
                elif name == PREP + "get_use_cached_result_metadata":
                    require(args == ["statement"], "wrong metadata override")
                    answer = opted
                elif name == "core::bool::<impl bool>::then_some":
                    answer = args[1] if args[0] else None
                elif name == "std::option::Option::<T>::unwrap_or":
                    answer = args[1] if args[0] is None else args[0]
                else:
                    raise ValueError("unreviewed metadata call " + name)
                env[block["dest"]] = answer
            else:
                require(block["kind"] == "goto", "unrecognized metadata path")
            index, = block["successors"]
        else:
            raise ValueError("cyclic metadata selection")
        skip = columns != 0 and (opted or extension)
        expected = (version or b"") if extension and skip else b"" if extension else None
        require(env[0] == ("snapshot" if skip else None, skip, expected), "wrong skip flag, ID or snapshot")
    require(covered == {b["block"] for b in graph if b["kind"] != "unreachable"}, "unchecked metadata block")
    return sorted(covered)


def decoding(units):
    name = "frame::response::result::DeserializedMetadataAndRawRows::deserialize"
    successful = Counter()
    for e in effects(units[name]["effects"], 41):
        if e[-1][1][:3] != ("construct", RESULT, "Ok"):
            continue
        kind = e[3][2]
        holder = e[-1][1][3][1][3]
        require(e[3][:2] == ("branch", at(result(1), "Continue", 0, ".metadata_presence"))
                and e[5][:2] == ("branch", B), "wrong metadata discriminant")
        if kind == "NoMetadata":
            if e[5][2] == "Some":
                require(e[6][2:] == (CLONE, ref(B, "Some", 0, "*"))
                        and holder[2:] == ("SharedCached", result(6)), "wrong cached columns")
            else:
                require(e[6][2].endswith("::mock_empty") and holder == result(6), "unavailable columns reused")
        else:
            require(e[7][2].endswith("::make_deserialized_metadata") and e[7][3] == A
                    and e[10][3] == at(result(8), "Continue", 0, 0)
                    and holder[2:] == ("SelfBorrowed", result(10)), "ignored fresh metadata")
        successful[kind] += 1
    require(set(successful) == {"MetadataWithNewId", "NoMetadata", "JustMetadata"}, "missing column mode")
    return dict(successful)
