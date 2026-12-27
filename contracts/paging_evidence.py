"""Project page transfers from the ordinary dev compiler inventory."""

from pathlib import Path

from cpp_contracts.rust_frontend.effects import at, result, trace_effects
from cpp_contracts.rust_frontend.suspension import _await_paths
from cpp_contracts.shared.schema import canonical_digest

from async_paths import FRAME, RESULT, Path as PollPath, require, yields
from page_consistency import _units
from poll_work import BODIES, REVIEW, _select
from timeout_evidence import _paths

HERE = Path(__file__).parent
EXTRA = HERE / "paging_sources.tsv"
PAGER = "client::pager::"
CHANNEL = PAGER + "slot_channel::"
RAW = "deserialize::result::RawRowLendingIterator"
OPTION = "std::option::Option"
POLL = "std::task::Poll"
CONTEXT = ("arg", 2)
STATE = at(FRAME, "*", ".paging_state")


def _sources(driver, cql):
    units = _units(driver)
    units.update(_select(driver, {k: BODIES[k] for k in ("next", "fill")}, REVIEW))
    for line in EXTRA.read_text().splitlines():
        key, digest, path = line.split("\t")
        inventory = cql if key in ("new", "step", "remaining", "unpack") else driver
        units.update(_select(inventory, {key: path}, {key: digest}))
    selected = {u["def_path"]: u["def_hash"] for u in units.values()}
    for unit in units.values():
        for graph in (unit["effects"], *unit["coroutines"]):
            for block in (graph or {}).get("blocks", ()):
                name = block.get("callee")
                if name in selected:
                    require(block["def_hash"] == selected[name], "different paging callee " + name)
    return units


def _effects(unit):
    report = trace_effects(unit["effects"], stop_at_backedge=True)
    require(report["status"] == "observed" and report["paths"], "opaque " + unit["def_path"])
    return report["paths"]


def _events(unit):
    return [p["events"] for p in _effects(unit)]


def _calls(events, name):
    return [(i, e) for i, e in enumerate(events) if e[0] == "call" and e[2] == name]


def _call(events, unit):
    call, = _calls(events, unit["def_path"])
    return call


def _some(value):
    return "construct", OPTION, "Some", value


def _ok(value):
    return "construct", RESULT, "Ok", value


def _ready(value):
    return "return", ("construct", POLL, "Ready", value)


NONE = ("construct", OPTION, "None")
PENDING = ("return", ("construct", POLL, "Pending"))


def _store(unit, first):
    # Branches introduced by drop elaboration can repeat a discriminant.
    # Inspect every structural path starting in RESULT ROWS.
    response = at(("arg", 4), ".response")
    payload = at(response, "Result", 0, "Rows", 0)
    rows, continuation = at(payload, 0), at(payload, 1)
    cases = set()
    stores = set()
    for e in _events(unit):
        writes = [v for v in e if v[:2] == ("write", STATE)]
        if e[:2] != (("branch", response, "Result"), ("branch", at(response, "Result", 0), "Rows")):
            require(not writes and (first or e[-1][1][2] == "Err"), "non-row continuation")
            continue
        branch, = [v[2] for v in e if v[:2] == ("branch", continuation)]
        cases.add(branch)
        returned = e[-1][1]
        page, decision = returned[3][1:]
        data = ("construct", PAGER + "FirstPageContent", "Rows", rows) if first else rows
        require(returned[:3] == ("construct", RESULT, "Ok") and page[3] == data, "replaced page data")
        more = branch == "HasMorePages"
        require(decision == ("construct", PAGER + "ShouldFetchMorePages", "MorePages" if more else "NoMorePages"),
                "wrong stopping condition")
        if more:
            incoming = at(continuation, "HasMorePages", ".state")
            require(len(writes) <= 1 and (not writes or writes[0][2] in (incoming, STATE)),
                    "unknown continuation source")
            stores.add("replace" if writes and writes[0][2] == incoming else "keep")
        else:
            require(not writes, "stored state at exhaustion")
    require(cases == {"HasMorePages", "NoMorePages"} and len(stores) == 1, "missing continuation branch")
    return dict(branches=sorted(cases), store=stores.pop())


def _request(units):
    init, = _events(units["pager"])
    require(init[26] == ("call", "scylla_cql_core", "scylla_cql::frame::request::query::PagingState::start")
            and init[-1][1][-2] == result(26), "pager did not start at the beginning")
    page, attempt = units["session_page"]["coroutines"]
    callback = page["closures"][0]
    for path in _paths(page):
        _, call = _call(path["events"], units["wrapper"])
        require(call[3][1][5] == ("closure", callback["def_path"], at(FRAME, 4), at(FRAME, 0)),
                "different operation or executor")
    closure, = _events(callback)
    require(closure[-1][1] == ("coroutine", attempt["def_hash"], at(FRAME, "*", 0), ("arg", 2),
                               ("arg", 3), at(FRAME, "*", 1), ("arg", 4)), "changed attempt captures")
    for path in _paths(attempt):
        require(path["events"][:2] == (
            ("call", "core", "std::clone::Clone::clone", ("ref", at(FRAME, 3, "*", ".paging_state"))),
            ("call", "core", "std::ops::Fn::call", ("ref", at(FRAME, 0, "*")),
             ("tuple", at(FRAME, 1), at(FRAME, 2), result(0), at(FRAME, 4)))),
            "attempt replaced the continuation")
    for key, update, index in (("query_first_page", "process_first_page", 4), ("fetch_next", "process_next_page", 2)):
        frame, = units[key]["coroutines"]
        completed = 0
        for path in _paths(frame):
            e = path["events"]
            for _, call in _calls(e, units["session_page"]["def_path"]):
                require(call[3] == ("ref", at(FRAME, 0, "*")) and call[-1] == ("ref", at(FRAME, index, "*")),
                        "request changed pager or callback")
            for i, call in _calls(e, units[update]["def_path"]):
                branch, origin, case = e[i-1]
                require(branch == "branch" and case == "Completed" and call[3] == ("mut", at(FRAME, 0, "*"))
                        and call[-1] == at(origin, "Completed", 0), "different winning page")
                if index == 4:
                    require(e[i+1][2:4] == ("std::result::Result::<T, E>::map_err", result(i))
                            and e[-1] == ("return", result(i+1)), "first page lost")
                else:
                    require(e[i+1] == ("call", "core", "std::ops::Try::branch", result(i)), "next page lost")
                    if e[i+2][2] == "Continue":
                        require(e[-1] == ("return", _ok(_some(at(result(i+1), "Continue", 0)))), "next page lost")
                    else:
                        require(e[i+3][-1] == at(result(i+1), "Break", 0)
                                and e[-1] == ("return", result(i+3)), "lost page error")
                completed += 1
        require(completed == (2 if index == 4 else 4), "incomplete winner paths")


def _entry(units, prepared):
    first, direct, worker, later = units["prepared_pages" if prepared else "query_pages"]["coroutines"]
    fields = (2, 3) if prepared else (2,)
    captured = (0, 1) if prepared else (3,)
    executor, sender, size = (11, 2, 7) if prepared else (5, 6, 4)
    statement = [at(FRAME, i) for i in fields]
    cases = set()
    for path in _paths(first):
        e = path["events"]
        spawns = _calls(e, "tokio::spawn")
        starts = _calls(e, units["initial"]["def_path"])
        if not starts:
            require(not spawns, "spawned before first result")
            continue
        _, query = _call(e, units["query_first_page"])
        args = query[-1][1][2:]
        captures = tuple(("ref", v) for v in statement)
        actual = args[:2] if prepared else (args[0][1],)
        (i, page_size), = [(j, call) for j, call in enumerate(e)
                           if call[0] == "call" and call[2].endswith("::get_validated_page_size")]
        require(actual == captures and query[3] == ("mut", result(0)) and page_size[3] == captures[0]
                and query[-1][1][1] == first["closures"][0]["def_path"]
                and (args[3] if prepared else args[2][1]) == result(i), "wrong first inputs")
        (_, build), = starts
        check, = [v for v in e if v[0] == "branch" and v[2] in ("MorePages", "NoMorePages")]
        cases.add(check[2])
        require(check[1] == at(build[4][1], 1) and build[4][-1] == 0, "first result split")
        if check[2] == "NoMorePages":
            require(not spawns and build[5] == NONE, "worker despite exhaustion")
            continue
        slot, _ = _call(e, units["slot"])
        (spawn, (_, _, _, task)), = spawns
        held = task[2:]
        require(task[:2] == ("coroutine", worker["def_hash"]) and held[executor] == result(0)
                and held[sender] == at(result(slot), 0) and [held[j] for j in captured] == statement
                and held[size] == result(i),
                "worker replaced operation")
        handle, wrapped = _call(e, units["abort"])
        owner, pair = _call(e, units["own"])
        require(wrapped[3:] == (result(spawn),) and pair[3:] == (at(result(slot), 1), result(handle))
                and build[5] == _some(result(owner)), "worker detached from receiver")
    require(cases == {"MorePages", "NoMorePages"}, "unobserved first-page branch")
    for path in _paths(worker):
        e = path["events"]
        if not _calls(e, units["pages"]["def_path"]):
            require(prepared and len(_calls(e, units["send"]["def_path"])) == 1, "worker lost request")
            continue
        _, call = _call(e, units["pages"])
        args = call[5][2:]
        expected = [("ref", at(FRAME, i)) for i in captured]
        require(call[3:5] == (at(FRAME, executor), at(FRAME, sender))
                and call[5][1] == worker["closures"][0]["def_path"]
                and (args[3] if prepared else args[2][1]) == at(FRAME, size)
                and (list(args[:2]) == expected if prepared else args[0] == ("ref", expected[0])),
                "worker changed statement or bound bytes")

    for frame, child in ((first, direct), (worker, later)):
        closure, = _events(frame["closures"][0])
        task = closure[-1][1]
        if prepared:
            inputs = (at(FRAME, "*", 0), at(FRAME, "*", 1), at(FRAME, "*", 3), ("arg", 4))
            observed = (task[4], task[5], task[8], task[9])
        else:
            inputs = (at(FRAME, "*", 0, "*"), at(FRAME, "*", 2, "*"), ("arg", 4))
            observed = (task[3], task[6], task[7])
        require(task[:2] == ("coroutine", child["def_hash"]) and observed == inputs,
                "callback changed statement, values, size or token")
        for path in _paths(child):
            e = path["events"]
            if prepared:
                record = e[2][-1][1]
                require(e[2][2].endswith("::execute_raw_with_consistency") and record[4:6] ==
                        (("ref", at(FRAME, 2, "*")), ("ref", at(FRAME, 3, "*")))
                        and record[-3:-1] == (_some(at(FRAME, 6)), ("ref", at(FRAME, 7))), "different EXECUTE inputs")
            else:
                require(e[1][2].endswith("::query_raw_with_consistency") and e[1][4] == ("ref", at(FRAME, 1, "*"))
                        and e[1][-2:] == (_some(at(FRAME, 4)), at(FRAME, 5)), "different QUERY inputs")


def _worker(units):
    frame, = units["pages"]["coroutines"]
    charge, fetch, send_ok, send_err = yields(frame)
    routes = set()
    for row in _paths(frame):
        path = PollPath(row)
        budget = path.call("scylla", "utils::poll_budget::PollBudget::new")
        tick = path.call("scylla", "utils::poll_budget::PollBudget::charge", ("mut", budget))
        if path.poll(tick, charge) is None:
            routes.add("yield")
            continue
        future = path.call("scylla", units["fetch_next"]["def_path"], ("mut", at(FRAME, 0)),
                           ("ref", at(FRAME, 3)), ("ref", at(FRAME, 2)), ("mut", at(FRAME, 4)))
        timer = path.call("scylla", BODIES["outer"], at(FRAME, 0, ".execution_limits"), future,
                          row["events"][8][-1])
        page = path.poll(timer, fetch)
        if page is None:
            routes.add("fetch")
            continue
        if path.branch(page, "Ok", "Err") == "Err":
            send = path.call("scylla", units["send"]["def_path"], ("ref", at(FRAME, 1)),
                             ("construct", RESULT, "Err", at(page, "Err", 0)))
            if path.poll(send, send_err) is None:
                routes.add("blocked-error")
                continue
            routes.add("error")
        elif path.branch(at(page, "Ok", 0), "None", "Some") == "None":
            routes.add("ignored")
        else:
            pair = at(page, "Ok", 0, "Some", 0)
            send = path.call("scylla", units["send"]["def_path"], ("ref", at(FRAME, 1)), _ok(at(pair, 0)))
            sent = path.poll(send, send_ok)
            if sent is None:
                routes.add("blocked-page")
                continue
            failed = path.core("result::Result::<T, E>::is_err", ("ref", sent))
            if path.branch(failed, True, False):
                routes.add("dropped")
            elif path.branch(at(pair, 1), "MorePages", "NoMorePages") == "MorePages":
                require(row["restart"] == 1 and not row["changed"] and path.index == len(path.events),
                        "changed worker state on reentry")
                routes.add("again")
                continue
            else:
                routes.add("last")
        path.finish(("return", "unit"))
    require(len(routes) == 9, "missing worker outcome")
    return sorted(routes)


def _channel(units):
    slot, = _events(units["slot"])
    require(slot == (
        ("call", "std", "std::sync::Mutex::<T>::new",
         ("construct", CHANNEL + "SlotState", "SlotState", NONE, NONE, NONE, False, False)),
        ("call", "alloc", "std::sync::Arc::<T>::new", result(0)),
        ("call", "core", "std::clone::Clone::clone", ("ref", result(1))),
        ("return", ("tuple", ("construct", CHANNEL + "SlotSender", "SlotSender", result(2)),
                    ("construct", CHANNEL + "SlotReceiver", "SlotReceiver", result(1))))), "bad slot initialization")
    send, = units["send"]["coroutines"]
    callback, = send["closures"]
    for row in _paths(send):
        require(row["events"][1] == ("call", "core", "std::future::poll_fn",
                ("closure", callback["def_path"], ("ref", at(FRAME, 0, "*")), ("mut", _some(at(FRAME, 1))))),
                "send did not retain the original item")
    locked = (("call", "std", "std::sync::Mutex::<T>::lock", ("ref", at(result(0), "*"))),
              ("call", "core", "std::result::Result::<T, E>::unwrap", result(1)))
    take = ("call", "core", "std::option::Option::<T>::take")
    guard = ("drop", result(2))
    outcomes = {}
    for key, unit in (("send", callback), *((k, units[k]) for k in ("recv", "close", "finish"))):
        cases = set()
        for e in _events(unit):
            owner = at(FRAME, "*", 0, "*") if key == "send" else at(FRAME, "*")
            require(e[0][3] == ("ref", at(owner, ".shared")) and e[1:3] == locked, "different channel lock")
            if key == "send":
                require(e[4][:2] == ("branch", at(result(3), "*", ".receiver_dropped")), "receiver closure")
                if e[4][2]:
                    require(e[5] == guard and e[6][1][3][2] == "Err", "sent to dropped receiver")
                    cases.add("closed")
                    continue
                require(e[6][2:] == ("std::option::Option::<T>::is_some", ("ref", at(result(5), "*", ".item")))
                        and e[7][:2] == ("branch", result(6)), "missed backpressure")
                pending = e[7][2]
                if not pending:
                    require(e[8] == (*take, ("mut", at(FRAME, "*", 1, "*")))
                            and e[11] == ("write", at(result(9), "*", ".item"), result(8))
                            and e[-1] == _ready(_ok(("tuple",))), "replaced buffered page")
                index, other = 13, "receiver"
            elif key == "recv":
                require(e[4] == (*take, ("mut", at(result(3), "*", ".item")))
                        and e[5][:2] == ("branch", result(4)), "receive did not consume the slot")
                pending = e[5][2] == "None"
                if pending:
                    require(e[7][:2] == ("branch", at(result(6), "*", ".sender_dropped")), "sender closure")
                    if e[7][2]:
                        require(e[8:] == (guard, _ready(NONE)), "wrong exhaustion")
                        cases.add("closed")
                        continue
                else:
                    require(e[-1] == _ready(_some(at(result(4), "Some", 0))), "wrong channel item")
                index, other = 7, "sender"
            else:
                pending = False
                side, other = ("receiver", "sender") if key == "close" else ("sender", "receiver")
                require(e[4] == ("write", at(result(3), "*", "." + side + "_dropped"), True),
                        "drop lost closure")
                index = 6
            if pending:
                own = "sender" if key == "send" else "receiver"
                require(e[9:] == (("call", "scylla", CHANNEL + "register",
                                    ("mut", at(result(8), "*", "." + own + "_waker")), ("ref", at(CONTEXT, "*"))),
                                   guard, PENDING), "lost waiter or overwritten slot")
                cases.add("waiting")
                continue
            require(e[index] == (*take, ("mut", at(result(index-1), "*", "." + other + "_waker")))
                    and e[index+1] == guard and e[index+2][:2] == ("branch", result(index)), "wrong peer wake")
            wake = e[index+2][2]
            expected = ("call", "core", "std::task::Waker::wake", at(result(index), "Some", 0))
            require(e[index+3:-1] == ((expected,) if wake == "Some" else ()), "peer waker discarded")
            cases.add("wake-" + wake)
        require(len(cases) == (4 if key in ("send", "recv") else 2), "channel path missing")
        outcomes[key] = sorted(cases)
    for e in _events(units["register"]):
        require(e[1][2:] == ("std::task::Context::<'a>::waker", ("ref", at(CONTEXT, "*")))
                and e[2][-1] == ("ref", at(result(1), "*")), "wrong context")
        if e[0][2] == "Some":
            require(e[2][2:4] == ("std::clone::Clone::clone_from", ("mut", at(FRAME, "*", "Some", 0))),
                    "did not replace the waiter")
        else:
            require(e[4] == ("write", at(FRAME, "*"), _some(result(2))), "did not save the waiter")
    abort, = _events(units["abort"])
    own, = _events(units["own"])
    require(abort[0] == ("call", "tokio_util", "tokio_util::task::AbortOnDropHandle::<T>::new", FRAME)
            and abort[1][1][3] == _some(result(0)) and own[0][1][3:] == (FRAME, CONTEXT),
            "receiver lost abort-on-drop ownership")
    return outcomes


def _fill(units):
    active = at(result(4), "Ready", 0, "Some", 0)
    for key in ("fill", "next"):
        seen = set()
        for e in _events(units[key]):
            if key == "fill":
                require(e[1][2] == units["exhausted"]["def_path"] and e[2][:2] == ("branch", result(1)),
                        "missing exhaustion check")
                if not e[2][2]:
                    require(e[3:] == (_ready(_some(_ok(False))),), "overwrote unread rows")
                    seen.add("current")
                    continue
                require(e[4][2] == units["next"]["def_path"], "skipped next page")
            else:
                require(e[2][3] == ("mut", at(result(1), "*", ".page_receiver"))
                        and e[3][:2] == ("branch", result(2)), "wrong page receiver")
                if e[3][2] == "None":
                    require(e[4:] == (_ready(NONE),), "non-empty single page tail")
                    seen.add("single")
                    continue
                require(e[4][2:4] == (units["recv"]["def_path"],
                                      ("mut", at(result(2), "Some", 0, "*", ".receiver"))), "changed receiver")
            if e[5][2] == "Pending":
                require(e[6:] == (PENDING,), "pending treated as EOF")
                seen.add("pending")
            elif e[6][2] == "None":
                require(e[7:] == (_ready(NONE),), "lost EOF")
                seen.add("end")
            elif e[7][2] == "Err":
                require(e[8][2:] == ("std::convert::Into::into", at(active, "Err", 0))
                        and e[-1] == _ready(_some(("construct", RESULT, "Err", result(8)))), "lost fetch error")
                seen.add("error")
            elif key == "fill":
                require(e[9][2] == units["exhausted"]["def_path"] and e[10][:2] == ("branch", result(9)),
                        "missing new page exhaustion check")
                if e[10][2]:
                    require(e[11][3] == ("ref", at(CONTEXT, "*")) and
                            e[12][2:] == ("std::task::Waker::wake_by_ref", ("ref", at(result(11), "*")))
                            and e[-1] == PENDING, "empty page lost self-wake")
                    seen.add("empty")
                else:
                    require(e[11:] == (_ready(_some(_ok(True))),), "fresh page not announced")
                    seen.add("fresh")
            else:
                require(e[8][2:] == ("scylla_cql::" + RAW + "::new", at(active, "Ok", 0, ".rows"))
                        and e[11] == ("write", at(result(9), "*", ".current_page"), result(8))
                        and not _calls(e, "scylla_cql::" + RAW + "::next")
                        and e[-1] == _ready(_some(_ok(("tuple",)))), "skipped first row of received page")
                seen.add("installed")
        require(len(seen) == (6 if key == "fill" else 5), "incomplete receive paths")


def _consumer(units):
    initial, = units["initial"]["coroutines"]
    eager, = [p["events"] for p in _paths(initial) if
              ("branch", at(FRAME, 1, ".content"), "Rows") in p["events"]]
    require(eager[7][2:] == ("scylla_cql::" + RAW + "::new", at(FRAME, 1, ".content", "Rows", ".rows"))
            and eager[-1][1][3][3:5] == (result(7), at(FRAME, 2)), "lost first page or receiver")
    row, = units["row"]["coroutines"]
    fill, tag = row["closures"]
    calls, = _events(fill)
    label, = _events(tag)
    require(calls[1][2] == units["fill"]["def_path"] and calls[-1] == ("return", result(1))
            and label[0][1][1] == CONTEXT, "raw row projection")
    for path in _paths(row):
        e = path["events"]
        raw = _calls(e, "scylla_cql::" + RAW + "::next")
        success = ("branch", at(result(4), "Ready", 0, "Some", 0), "Ok") in e
        require(e[0][3][1] == fill["def_path"] and len(raw) == int(success), "row consumed without data")
        if success:
            require(raw[0][1][3] == ("mut", at(FRAME, 0, "*", ".current_page"))
                    and e[11][3] == result(10) and e[12][3] == result(11) and e[13][3] == result(12)
                    and e[13][4][1] == tag["def_path"] and e[-1] == ("return", _some(result(13))), "lost row")
    entry, = _events(units["stream"])
    require(entry[0][2:] == (units["check"]["def_path"], FRAME) and entry[-1] == ("return", result(0)),
            "different typed stream")
    for e in _events(units["check"]):
        if e[2][2] == "Continue":
            require(e[-1][1][3][3:5] == (FRAME, True), "wrong initial stream")
        else:
            require(("drop", FRAME) in e, "type error retained the pager")
    typed, = units["typed"]["coroutines"]
    for e in _events(units["typed"]):
        require(e[0][3][1][1] == typed["def_hash"] and e[1][2] == "futures::Future::poll", "wrong typed future")
        value = at(result(1), "Ready", 0, "Some", 0)
        if ("branch", value, "Ok") in e:
            require(e[-1] == _ready(_some(_ok(at(value, "Ok", 0)))), "changed typed result")
        if ("branch", value, "Err") in e:
            require(e[5][3] == at(value, "Err", 0)
                    and e[-1] == _ready(_some(("construct", RESULT, "Err", result(5)))), "lost typed error")
    for path in _paths(typed):
        e = path["events"]
        require(e[1][2:] == (units["row"]["def_path"], ("mut", at(result(0), "*", ".raw_row_lending_stream")))
                and len(_calls(e, units["row"]["def_path"])) == 1, "wrong row cursor")
        if path["returned"]:
            require(e[10][3] == at(result(5), "Ready", 0) and e[-1] == ("return", result(10)), "lost typed row")
    apply, decode, _ = typed["closures"]
    mapped, = _events(apply)
    require(mapped[0][2:4] == ("std::result::Result::<T, E>::and_then", CONTEXT)
            and mapped[0][4][1] == decode["def_path"] and mapped[-1] == ("return", result(0)),
            "wrong typed mapping")
    for e in _events(decode):
        calls = _calls(e, "scylla_cql::deserialize::row::DeserializeRow::deserialize")
        if calls:
            (i, call), = calls
            require(call[3] == at(CONTEXT, 0) and e[i+1][3] == result(i)
                    and e[-1] == ("return", result(i+1)), "different row decoded")


def _cursor(units):
    init, = _events(units["new"])
    require(init[0][2:] == (units["unpack"]["def_path"], FRAME)
            and init[1][1][3:5] == (at(result(0), 0), at(result(0), 1))
            and init[1][1][6] == at(result(0), 2), "wrong cursor source")
    kind, origin = init[1][1][5]
    require(kind == "usize", "cursor origin")
    rows = _effects(units["step"])
    loop, = [p for p in rows if not p["returned"]]
    e = loop["events"]
    require(len(rows) == 4 and loop["restart"] == 17 and not loop["changed"], "changed column loop")
    remaining, offset = at(FRAME, "*", ".remaining"), at(FRAME, "*", ".at")
    require(e[0][:4] == ("call", "core", "core::num::<impl usize>::checked_sub", remaining)
            and e[0][4][0] == "usize" and e[3] == ("write", remaining, at(result(1), "Continue", 0)),
            "row count update")
    require(e[4][3] == ("ref", at(FRAME, "*", ".raw_rows"))
            and e[6][3:] == (("ref", at(result(5), "*")), ("construct", "std::ops::RangeFrom", "RangeFrom", offset))
            and e[8] == ("write", at(result(7), "*"), ("ref", at(result(6), "*")))
            and e[11][2].endswith("::new") and e[11][4] == result(4)
            and e[12] == e[9] and e[13][2] == e[10][2] and e[14][3] == ("ref", at(result(13), "*")),
            "wrong row suffix or metadata")
    require(e[17] == ("call", "core", "std::iter::Iterator::next", ("mut", result(16)))
            and e[18] == ("branch", result(17), "Some") and e[19] == e[23] and e[19][3] == ("ref", result(4))
            and e[20][3] == ("ref", at(result(19), "*")) and e[24][3] == ("ref", at(result(23), "*"))
            and e[21][2].endswith("::read_cql_bytes") and e[21][3] == ("mut", result(4))
            and e[22] == ("branch", result(21), "Ok"), "column read")
    delta = at(("SubWithOverflow", result(20), result(24)), 0)
    require(e[27:] == (("write", offset, at(("AddWithOverflow", offset, delta), 0)),), "byte cursor drift")
    success, = [p["events"] for p in rows if ("branch", result(17), "None") in p["events"]]
    require(success[:18] == e[:18] and success[-1] == ("return", _some(_ok(result(11)))),
            "cursor skipped a row")
    return dict(origin=origin, debit=e[0][4][1], loop=loop["backedge"])


def _worker_drops(units):
    """Check lowered destructor paths for the worker, pending send and admitted fetch.

    A single saved local can appear under multiple suspension variants.
    Compare its layout index instead of the variant used to address it.
    """
    receipts = {}
    for role, index in (("query_pages", 2), ("prepared_pages", 2), ("pages", 0), ("fetch_next", 0)):
        frame = units[role]["coroutines"][index]
        blocks, layout = frame["drop_blocks"], frame["layout"]
        entries = {c["value"]: c["target"] for c in blocks[0]["cases"]}

        def paths(i, visited=()):
            block = blocks[i]
            require(i not in visited and not block["cleanup"], "non-returning pager drop")
            if block["kind"] == "return":
                yield (*visited, i)
                return
            require(block["kind"] in ("goto", "switch", "drop"), "unreviewed pager drop")
            for target in block["successors"]:
                if not blocks[target]["cleanup"]:
                    yield from paths(target, (*visited, i))

        for state in _await_paths(frame, direct_drop=False)["states"]:
            variant = state["variant"]
            saved = layout["variants"][variant]
            traces = list(paths(entries[variant]))
            require(traces, "missing pager drop")
            for trace in traces:
                released = []
                for i in trace:
                    block = blocks[i]
                    if block["kind"] != "drop":
                        continue
                    place = block["ownership"]["term"]["drop"]
                    if len(place) == 2:
                        continue  # captures owned by the outer task
                    root, tag, field = place
                    local = layout["variants"][tag][field]
                    require(root == 1 and local in saved and block["drop_type"] == layout["saved"][local]["type"],
                            "worker dropped a different field")
                    released.append(local)
                if state["pin"]["needs_drop"]:
                    require(released[:1] == [state["pin"]["saved"]], "worker retained a pending child")
                if role == "pages":
                    require(released[-2:] == [1, 0] and layout["saved"][1]["type"].startswith(CHANNEL + "SlotSender"),
                            "worker retained the sender")
                if role == "fetch_next":
                    require(released == [3 if variant == 3 else 4, 2, 1]
                            and "PagingExecutor::fetch_one_page" in layout["saved"][released[0]]["type"]
                            and layout["saved"][1]["type"] == "client::in_flight::InFlightGuard",
                            "guard must follow the pending fetch")
            receipts[f"{role}-{variant}"] = traces
    return receipts


def inspect_paging(driver, cql):
    require(driver["source_revision"] and driver["source_revision"] == cql["source_revision"]
            and all(inv["source_dirty"] is False and inv["profiles"][0]["id"] == "rust-dev"
                    for inv in (driver, cql)), "paging requires one clean dev revision")
    units = _sources(driver, cql)
    frames = [frame for k, u in units.items() if k not in ("wrapper", "fiber", "execute_raw_with_consistency",
                                                          "query_raw_with_consistency")
              for frame in u["coroutines"]]
    require(all(_await_paths(f, direct_drop=False)["status"] == "linked" for f in frames),
            "missing pager repoll")
    _request(units)
    for prepared in (False, True):
        _entry(units, prepared)
    _fill(units)
    _consumer(units)
    return dict(source_revision=driver["source_revision"], sources={k: canonical_digest(v) for k, v in units.items()},
                frames=len(frames), first=_store(units["process_first_page"], True),
                later=_store(units["process_next_page"], False), worker=_worker(units),
                channel=_channel(units), cursor=_cursor(units), drops=_worker_drops(units))
