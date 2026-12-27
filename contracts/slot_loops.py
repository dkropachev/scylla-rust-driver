"""Check one traversal of each loop and the origins returned to its header."""

from collections import Counter

from cpp_contracts.rust_frontend.effects import at, result, trace_effects
from ownership import SELF, OPTION, UNIT, borrow, core, local, lock, mutable, some, unwrap
from synchronization import MODULE

STATE = MODULE + "SlotState"
CLOSED = ("ref", at(SELF, "*", ".closed"))
NONE = ("construct", OPTION, "None")
ITER = "core::slice::<impl [T]>::iter"
ORDER = "std::sync::atomic::Ordering"
FENCE = core("sync::atomic::fence", ("construct", ORDER, "SeqCst"))


def failure(index):
    return ("construct", STATE, "Ready", ("construct", "std::result::Result", "Err", result(index)))


def publish(guard, dest, value):
    location = at(result(dest), "*")
    return (mutable(guard), ("drop", location), ("write", location, value))


WORDS = ("cast", "BoxDerefTransmute", "*const [std::sync::atomic::Atomic<u64>]", at(SELF, "*", ".used", 0))


def release():
    stream = ("cast", "i16 as usize", "usize", ("arg", 2))
    width = ("usize", 64)
    nonzero = ("assert", ("Eq", width, ("usize", 0)), False)
    block = ("Div", stream, width)
    words = at(WORDS, "*")
    length = ("PtrMetadata", ("metadata", words))
    offset = ("cast", "usize as u32", "u32", ("Rem", stream, width))
    yield (
        nonzero, ("assert", ("Lt", block, length), True), nonzero,
        local("stream_mask", offset),
        local("clear_bit", ("ref", ("index", words, block)), ("Not", result(3))),
        UNIT,
    ), None, ()


def allocate():
    next_word = (
        ("call", "core", ITER, borrow(WORDS)),
        core("iter::Iterator::enumerate", result(0)),
        core("iter::IntoIterator::into_iter", result(1)),
        core("iter::Iterator::next", ("mut", result(2))),
    )
    yield next_word + (("branch", result(3), "None"), ("return", NONE)), None, ()
    pair = at(result(3), "Some", 0)
    word = borrow(at(pair, 1))
    load = next_word + (
        ("branch", result(3), "Some"),
        core("sync::atomic::Atomic::<u64>::load", word, ("construct", ORDER, "Relaxed")),
    )
    available = ("Ne", result(5), ("u64", (1 << 64) - 1))
    yield load + (("branch", available, False),), 3, ()
    claim = load + (
        ("branch", available, True),
        ("call", "core", "core::num::<impl u64>::trailing_ones", result(5)),
        local("stream_mask", result(7)),
        local("claim_bit", word, result(8)),
        local("won_claim", result(9), result(8)),
    )
    # Preserve all previously excluded bits on the loop backedge.
    yield claim + (("branch", result(10), False),), 6, ((result(5), ("BitOr", result(5), result(9))),)
    won = claim + (
        ("branch", result(10), True), local("stream_id", at(pair, 0), result(7)),
        local("StreamSlots::slot", borrow(SELF), result(12)), lock(borrow(result(13))), unwrap(14),
        core("ops::Deref::deref", ("ref", result(15))), ("branch", at(result(16), "*"), "Free"),
        FENCE, ("call", "std", "std::sync::OnceLock::<T>::get", CLOSED),
    )
    handle = ("construct", MODULE + "AllocatedStream", "AllocatedStream", borrow(SELF), result(12))
    end = (("drop", result(15)), ("return", some(handle)))
    closed = won + (("branch", result(19), "Some"), core("clone::Clone::clone", borrow(at(result(19), "Some", 0))))
    yield closed + publish(15, 22, failure(21)) + end, None, ()
    waiting = ("construct", STATE, "Waiting", NONE)
    yield won + (("branch", result(19), "None"),) + publish(15, 21, waiting) + end, None, ()


def fail_all():
    name = MODULE + "StreamSlots::fail_all::"
    segments = ("cast", "PointerCoercion(Unsize, Implicit)",
                "&[std::sync::OnceLock<std::boxed::Box<[std::sync::Mutex<" + STATE + ">]>>]",
                ("ref", at(SELF, "*", ".segments")))
    scan = (
        ("call", "std", "std::sync::OnceLock::<T>::get_or_init", CLOSED,
         ("closure", name + "{closure#0}", borrow(("arg", 2)))),
        FENCE, local("KeyspaceOrder::close", ("ref", at(SELF, "*", ".keyspace"))),
        ("call", "core", ITER, segments),
        core("iter::Iterator::filter_map", result(3), ("function", "std::sync::OnceLock::<T>::get")),
        core("iter::Iterator::flat_map", result(4), ("closure", name + "{closure#1}")),
        core("iter::IntoIterator::into_iter", result(5)),
        core("iter::Iterator::next", ("mut", result(6))),
    )
    yield scan + (("branch", result(7), "None"), UNIT), None, ()
    locked = scan + (("branch", result(7), "Some"), lock(borrow(at(result(7), "Some", 0))), unwrap(9), mutable(10))
    slot = at(result(11), "*")
    for tag in ("Free", "Orphaned", "Ready"):
        yield locked + (("branch", slot, tag), ("drop", result(10))), 7, ()
    waiting = locked + (
        ("branch", slot, "Waiting"),
        core("option::Option::<T>::take", ("mut", at(slot, "Waiting", 0))),
        core("clone::Clone::clone", borrow(result(0))),
    )
    notify = waiting + publish(10, 15, failure(14)) + (core("mem::drop", result(10)),)
    yield notify + (("branch", result(13), "None"),), 7, ()
    yield notify + (("branch", result(13), "Some"), core("task::Waker::wake", at(result(13), "Some", 0))), 7, ()


def slot_loops(inventory):
    units = inventory["profiles"][0]["definitions"]
    hashes = {u["source_receipt"]["def_path"]: u["source_receipt"]["def_hash"] for u in units}
    checks = []
    for method, spec in (("allocate", allocate), ("release", release), ("fail_all", fail_all)):
        name = "scylla::" + MODULE + "StreamSlots::" + method
        unit, = [u for u in units if u["qualified_name"] == name]
        graph = unit["source_receipt"]["effects"]
        trace = trace_effects(graph, stop_at_backedge=True)
        paths = [p for p in trace["paths"] if p["returned"] or "backedge" in p]
        actual = Counter((p["events"], p.get("restart"), p.get("changed", ())) for p in paths)
        matched = (actual == Counter(spec())
                   and all(hashes.get(b["callee"]) == b["def_hash"] for b in graph["blocks"]
                           if b.get("crate") == "scylla"))
        checks.append(dict(method=name, target_id=unit["target_id"], unit_fingerprint=unit["unit_fingerprint"],
                           graph=trace["graph_fingerprint"], paths=[p["blocks"] for p in paths],
                           backedges=[p["backedge"] for p in paths if "backedge" in p],
                           nonreturning=len(trace["paths"]) - len(paths), passed=matched))
    return {"scope": "normal MIR returns and first backedges with symbolic calls", "checks": checks,
            "passed": all(c["passed"] for c in checks)}
