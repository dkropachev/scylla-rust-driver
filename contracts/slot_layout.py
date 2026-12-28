"""Check the bitmap and segmented slot mapping for every valid stream ID."""

from collections import Counter
from copy import deepcopy

from cpp_contracts.rust_frontend.effects import at, result, trace_effects
from cpp_contracts.shared.schema import canonical_digest
from async_paths import require
from ownership import SELF, core, local
from slot_loops import ITER, STATE
from synchronization import MODULE

SLOTS = MODULE + "StreamSlots::"
CAPTURE = at(SELF, 0, "*")
ARG = ("arg", 2)
ZERO, ONE, WIDTH = (("usize", i) for i in (0, 1, 64))
NONZERO = ("assert", ("Eq", WIDTH, ZERO), False)
DEFAULT = core("default::Default::default")


def initialization(capacity):
    words = ("construct", "std::ops::Range", "Range", ZERO, ("Div", ("usize", capacity), WIDTH))
    make = ("closure", SLOTS + "new::{closure#0}")
    yield (NONZERO, core("iter::Iterator::map", words, make), core("iter::Iterator::collect", result(1)),
           DEFAULT, local("OrphanageTracker::new"), ("call", "std", "std::sync::Mutex::<T>::new", result(4)),
           ("call", "std", "std::sync::OnceLock::<T>::new"),
           ("call", "std", "std::sync::OnceLock::<T>::new"),
           local("KeyspaceOrder::new"),
           ("return", ("construct", MODULE + "StreamSlots", "StreamSlots",
                       result(2), result(3), result(5), result(6), result(7), result(8))))


def locate(base):
    stream = ("cast", "i16 as usize", "usize", SELF)
    prefix = (NONZERO, ("call", "core", "core::num::<impl usize>::checked_ilog2", ("Div", stream, WIDTH)))
    yield prefix + (("branch", result(1), "None"), ("return", ("tuple", ZERO, stream)))
    log = at(result(1), "Some", 0)
    segment = ("AddWithOverflow", ("cast", "u32 as usize", "usize", log), ONE)
    offset = ("SubWithOverflow", stream, ("Shl", ("usize", base), log))
    yield prefix + (("branch", result(1), "Some"), ("assert", at(segment, 1), False),
                    ("assert", ("Lt", log, ("u32", 64)), True), ("assert", at(offset, 1), False),
                    ("return", ("tuple", at(segment, 0), at(offset, 0))))


def storage(box):
    return at(("cast", "BoxDerefTransmute", "*const [std::sync::Mutex<" + STATE + ">]",
               at(box, "*", 0)), "*")


def lookup(box, offset):
    slots = storage(box)
    return (("assert", ("Lt", offset, ("PtrMetadata", ("metadata", slots))), True),
            ("return", ("ref", ("index", slots, offset))))


def slot():
    segment, offset = at(result(0), 0), at(result(0), 1)
    slots = ("ref", ("index", at(SELF, "*", ".segments"), segment))
    previous = ("SubWithOverflow", segment, ONE)
    for first in (True, False):
        prefix = (local("StreamSlots::locate", ARG), ("branch", ("Eq", segment, ZERO), first))
        size = WIDTH
        if not first:
            prefix += (("assert", at(previous, 1), False), ("assert", ("Lt", at(previous, 0), WIDTH), True))
            size = ("Shl", WIDTH, at(previous, 0))
        prefix += (("assert", ("Lt", segment, ("usize", 10)), True),)
        init = ("closure", SLOTS + "slot::{closure#0}", ("ref", size))
        get = ("call", "std", "std::sync::OnceLock::<T>::get_or_init", slots, init)
        yield prefix + (get,) + lookup(result(len(prefix)), offset)


def children():
    fresh = "slot::{closure#0}"
    fill = fresh + "::{closure#0}"
    indices = ("construct", "std::ops::Range", "Range", ZERO, CAPTURE)
    return {
        "new::{closure#0}": (core("sync::atomic::Atomic::<u64>::new", ("u64", 0)), ("return", result(0))),
        fresh: (core("iter::Iterator::map", indices, ("closure", SLOTS + fill)),
                core("iter::Iterator::collect", result(0)), ("return", result(1))),
        fill: (DEFAULT, ("return", result(0))),
        "complete::{closure#0}": lookup(ARG, CAPTURE),
        "fail_all::{closure#0}": (core("clone::Clone::clone", ("ref", CAPTURE)), ("return", result(0))),
        "fail_all::{closure#1}": (("call", "core", ITER, ("ref", storage(ARG))), ("return", result(0))),
    }


def scan_coverage(words):
    """Induct over the full prefix in a quiescent allocation scan.

    A non-full word has k low ones, a zero, then arbitrary higher
    bits. The first zero and its mask are independent of that suffix.
    """
    candidates = []
    for word in range(words):
        for low in range(64):
            bit = 1 << low
            below = bit - 1
            arbitrary = ((1 << 64) - 1) ^ (bit | below)
            require((below | arbitrary) & bit == 0 and below.bit_count() == low, "invalid first free bit")
            stream = word * 64 + low
            require(divmod(stream, 64) == (word, low), "claim and release disagree")
            candidates.append(stream)
    require(candidates == list(range(32768)), "missing allocation choice")
    return {"full_prefixes": words + 1, "choices": len(candidates), "digest": canonical_digest(candidates),
            "full": "A word advances when the accumulated mask is full. Iterator exhaustion returns None.",
            "quiescent": "The first non-full word selects its first zero and wins if the word stays unchanged.",
            "concurrent": "A loss unions the previous mask with the returned word. The observations need not coexist."}


def check_layout(inventory):
    """Match the MIR schemas before applying their integer equations."""
    profile = inventory["profiles"][0]
    source = {u["source_receipt"]["def_path"]: u for u in profile["definitions"]}
    graphs = {}
    report = {
        "scope": "nonnegative i16 stream IDs, normal calls and initialized segments",
        "assumptions": [
            "checked_ilog2 returns None on zero and the floor binary logarithm otherwise.",
            "Range, map and collect preserve the specified elements in order.",
            "OnceLock initializes once, and a boxed slice retains its length and distinct elements.",
            "Default initializes an empty segment table and each mutex with the checked Free default.",
        ],
        "graphs": graphs, "status": "unsupported", "passed": False,
    }

    def compare(name, graph, expected):
        trace = trace_effects(graph)
        graphs[name] = trace["graph_fingerprint"]
        actual = [p["events"] for p in trace["paths"] if p["returned"]]
        require(trace["status"] == "observed" and Counter(actual) == Counter(expected), name)
        for b in graph["blocks"]:
            if b.get("crate") == "scylla":
                require(source[b["callee"]]["source_receipt"]["def_hash"] == b["def_hash"], b["callee"])

    def nested(graph):
        for child in graph["closures"]:
            yield child
            yield from nested(child["effects"])

    try:
        config = profile["configuration"]
        require(config["pointer_width"] == 64 and config["overflow_checks"], "unsupported machine profile")
        methods = {m: source[SLOTS + m]["source_receipt"]["effects"]
                   for m in ("new", "slot", "locate", "complete", "fail_all")}
        capacity = word_count_operand(methods["new"])["usize"]
        compare("new", methods["new"], initialization(capacity))
        words = capacity // 64
        if words != 512:
            return dict(report, status="violated", counterexample=dict(
                words=words, first_mismatched_id=min(words * 64, 32768)))
        compare("slot", methods["slot"], slot())
        expected = children()
        for parent in methods.values():
            for child in nested(parent):
                name = child["def_path"].removeprefix(SLOTS)
                compare(name, child["effects"], [expected.pop(name)])
        require(not expected, "missing slot closure")
        base = shift_operand(methods["locate"])["usize"]
        compare("locate", methods["locate"], locate(base))
        # The first segment has 64 slots. The others double total capacity.
        lengths = [64] + [64 << (segment - 1) for segment in range(1, 10)]
        seen = set()
        for stream in range(32768):
            word, bit = divmod(stream, 64)
            log = word.bit_length() - 1
            segment, index = (0, stream) if not word else (log + 1, stream - ((base << log) % (1 << 64)))
            if (segment >= len(lengths) or not 0 <= index < lengths[segment]
                    or (segment, index) in seen or sum(lengths[:segment]) + index != stream):
                return dict(report, status="violated", counterexample=dict(
                    stream=stream, word=word, bit=bit, segment=segment, index=index, base=base))
            seen.add((segment, index))
        require(len(seen) == sum(lengths), "incomplete slot coverage")
        return dict(report, status="conditional", passed=True, words=words, segments=lengths,
                    checked_ids=len(seen), mapping=canonical_digest(sorted(seen)))
    except (IndexError, KeyError, ValueError, TypeError) as error:
        return dict(report, reason=str(error))


def word_count_operand(graph):
    operand, = [s["value"]["args"][0] for b in graph["blocks"] if not b["cleanup"]
                for s in b["statements"] if isinstance(s.get("value"), dict) and s["value"].get("operation") == "Div"]
    return operand


def shift_operand(graph):
    operand, = [s["value"]["args"][0] for b in graph["blocks"] if not b["cleanup"]
                for s in b["statements"] if isinstance(s.get("value"), dict) and s["value"].get("operation") == "Shl"]
    return operand


def layout_controls(inventory, loops):
    result = check_layout(inventory)
    if not result["passed"]:
        return result
    if not loops["passed"]:
        return dict(result, status="unsupported", passed=False, reason="unverified allocation loop")
    result["scan"] = scan_coverage(result["words"])
    result["allocation_paths"] = canonical_digest(loops)
    result["assumptions"].extend([
        "Enumeration visits each bitmap word once in index order and trailing_ones counts the low run.",
        "The mask, ID, claim, win and release operations satisfy the selected production contracts.",
    ])
    profile = inventory["profiles"][0]
    original, = [u for u in profile["definitions"] if u["source_receipt"]["def_path"] == SLOTS + "locate"]
    changed = deepcopy(original)
    modified = dict(profile, definitions=[changed if u is original else u for u in profile["definitions"]])
    negatives = {}
    for base in (63, 65):
        shift_operand(changed["source_receipt"]["effects"])["usize"] = base
        negatives[str(base)] = check_layout({"profiles": [modified]})
    passed = all(n["status"] == "violated" and n["counterexample"]["stream"] == 64
                 for n in negatives.values())
    original, = [u for u in profile["definitions"] if u["source_receipt"]["def_path"] == SLOTS + "new"]
    changed = deepcopy(original)
    modified = dict(profile, definitions=[changed if u is original else u for u in profile["definitions"]])
    word_count_operand(changed["source_receipt"]["effects"])["usize"] -= 64
    short = check_layout({"profiles": [modified]})
    negatives["short_bitmap"] = short
    return dict(result, negatives=negatives, passed=passed and short["status"] == "violated"
                and short["counterexample"]["first_mismatched_id"] == 32704)
