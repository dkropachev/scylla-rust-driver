"""VInt production paths and conditional big-endian wire representation."""

from collections import Counter

from cpp_contracts.rust_frontend.effects import at, result, trace_effects

MODULE = "frame::types::"
RESULT = "std::result::Result"
VALUE = ("arg", 1)
CURSOR = ("mut", at(VALUE, "*"))
OUTPUT = ("mut", at(("arg", 2), "*"))


def local(name, *args):
    return ("call", "scylla_cql_core", MODULE + name, *args)


def core(name, *args):
    return ("call", "core", name, *args)


def put(name, *args):
    return ("call", "bytes", "bytes::BufMut::put_" + name, OUTPUT, *args)


def size(origin):
    return ("cast", "u32 as usize", "usize", origin)


def ok(value):
    return ("return", ("construct", RESULT, "Ok", value))


def failure(prefix):
    branch = len(prefix) - 1
    return prefix + (("branch", result(branch), "Break"),
                     core("std::ops::FromResidual::from_residual", at(result(branch), "Break", 0)),
                     ("return", result(branch + 2)))


def encoding():
    width = (core("core::num::<impl u64>::leading_zeros", VALUE), local("vint_width", result(0)))
    small = ("Eq", result(1), ("u32", 1))
    escape = ("Eq", result(1), ("u32", 9))
    yield width + (("branch", small, True), put("u8", ("cast", "u64 as u8", "u8", VALUE)),
                   ("return", result(3)))
    long = width + (("branch", small, False),)
    yield long + (("branch", escape, True), put("u8", ("u8", 255)),
                  put("uint", VALUE, ("usize", 8)), ("return", result(5)))
    extra = ("SubWithOverflow", result(1), ("u32", 1))
    yield long + (("branch", escape, False), ("assert", at(extra, 1), False),
                  local("vint_flags", at(extra, 0)), local("vint_pack", VALUE, result(5)),
                  put("uint", result(6), size(result(1))), ("return", result(7)))


def decoding():
    header = (local("read_byte", CURSOR), core("std::ops::Try::branch", result(0)))
    yield failure(header)
    first = at(result(1), "Continue", 0)
    extra = size(result(3))
    suffix = header + (
        ("branch", result(1), "Continue"), core("core::num::<impl u8>::leading_ones", first),
        local("read_raw_bytes", extra, CURSOR),
        core(RESULT + "::<T, E>::map_err", result(4), ("closure", MODULE + "unsigned_vint_decode::{closure#0}")),
        core("std::ops::Try::branch", result(5)),
    )
    yield failure(suffix)
    start = ("SubWithOverflow", ("usize", 8), extra)
    index = ("SubWithOverflow", ("usize", 7), extra)
    buf = ("buffer", 8)
    copy = suffix + (
        ("branch", result(6), "Continue"), ("initialize", buf, ("repeat", ("u8", 0), 8)),
        ("assert", at(start, 1), False),
        core("std::ops::IndexMut::index_mut", ("mut", buf),
             ("construct", "std::ops::RangeFrom", "RangeFrom", at(start, 0))),
        core("core::slice::<impl [T]>::copy_from_slice", ("mut", at(result(10), "*")),
             ("ref", at(result(6), "Continue", 0, "*"))),
    )
    for include_first in (False, True):
        assembled = copy + (("branch", ("Ne", result(3), ("u32", 8)), include_first),)
        if include_first:
            assembled += (("assert", at(index, 1), False),
                          ("assert", ("Lt", at(index, 0), ("usize", 8)), True),
                          ("write", ("index", buf, at(index, 0)), first))
        i = len(assembled)
        yield assembled + (
            ("snapshot", buf), core("core::num::<impl u64>::from_be_bytes", ("snapshot", i)),
            local("vint_flags", result(3)), local("vint_payload", result(i + 1), result(i + 2)),
            ok(result(i + 3)),
        )


def wire_paths(inventory):
    byte = (local("read_array", CURSOR), core("std::ops::Try::branch", result(0)))
    paths = {
        "read_byte": [failure(byte), byte + (("branch", result(1), "Continue"),
                                            ok(("offset", at(result(1), "Continue", 0), 0, 1)))],
        "unsigned_vint_encode": list(encoding()),
        "unsigned_vint_decode": list(decoding()),
        "vint_encode": [(local("zig_zag_encode", VALUE), local("unsigned_vint_encode", result(0), OUTPUT),
                         ("return", result(1)))],
        "vint_decode": [(local("unsigned_vint_decode", CURSOR),
                         core(RESULT + "::<T, E>::map", result(0), ("function", MODULE + "zig_zag_decode")),
                         ("return", result(1)))],
    }
    units = {u["source_receipt"]["def_path"]: u for u in inventory["profiles"][0]["definitions"]}
    checks = {}
    for name, expected in paths.items():
        unit = units[MODULE + name]
        graph = unit["source_receipt"]["effects"]
        trace = trace_effects(graph)
        actual = Counter(path["events"] for path in trace["paths"])
        calls = [b for b in graph["blocks"] if b.get("crate") == "scylla_cql_core"] if graph else []
        matched = (actual == Counter(expected)
                   and all(b["def_hash"] == units[b["callee"]]["source_receipt"]["def_hash"] for b in calls)
                   and all(b["constants"] == ["1"] for b in calls if b["callee"] == MODULE + "read_array"))
        checks[name] = dict(target=unit["target_id"], fingerprint=unit["unit_fingerprint"], passed=matched,
                            paths=len(trace["paths"]))
    return {"scope": "normal VInt paths, symbolic calls", "checks": checks,
            "passed": all(c["passed"] for c in checks.values())}


def _flags(extra):
    # Bit order throughout is most significant first.
    mask = 0 if extra == 8 else (255 ^ (255 >> extra)) << (8 * extra)
    return tuple(int(c) for c in f"{mask:064b}")


def _leading_ones(header):
    for i, bit in enumerate(header):
        if bit == 0:
            return i
        if bit != 1:
            raise ValueError("variable bit in VInt length prefix")
    return 8


def _assemble(first, suffix, extra):
    if not (0 <= extra <= 8 and len(first) == 8 and len(suffix) == 8 * extra):
        raise ValueError("invalid VInt suffix extent")
    word = [0] * 64
    word[8 * (8 - extra):] = suffix
    if extra != 8:
        start = 8 * (7 - extra)
        word[start:start + 8] = first
    return tuple(0 if flag else bit for bit, flag in zip(word, _flags(extra), strict=True))


def wire_model():
    """Partition all u64s by leading zeros. Keep each unconstrained bit distinct."""
    cases = []
    for zeros in range(65):
        # 64 zeros denotes the singleton zero. All lower bits in each
        # nonzero class are independent, with one symbol per bit position.
        bits = (0,) * zeros
        if zeros < 64:
            bits += (1,) + tuple(("bit", i) for i in range(zeros + 1, 64))
        width = max(1, min(9, (64 - zeros + 6) // 7))
        extra = width - 1
        if width == 9:
            encoded = (1,) * 8 + bits
        elif width == 1:
            encoded = bits[-8:]
        else:
            if any(bit != 0 and flag for bit, flag in zip(bits, _flags(extra), strict=True)):
                raise ValueError("payload overlaps VInt length flags")
            packed = tuple(1 if flag else bit for bit, flag in zip(bits, _flags(extra), strict=True))
            encoded = packed[-8 * width:]
        observed = _leading_ones(encoded[:8])
        restored = _assemble(encoded[:8], encoded[8:], observed)
        cases.append({"zeros": zeros, "width": width, "cardinality": 1 << max(0, 63 - zeros),
                      "passed": observed == extra and len(encoded) == 8 * width and restored == bits})

    # Include noncanonical headers accepted by the decoder. The first
    # zero terminates the prefix. The escape byte has no data bits.
    headers = []
    for header in range(256):
        first = tuple(int(c) for c in f"{header:08b}")
        extra = _leading_ones(first)
        suffix = tuple(("suffix", i) for i in range(extra * 8))
        payload = first[extra + 1:] + suffix
        expected = (0,) * (64 - len(payload)) + payload
        headers.append({"first": header, "extra": extra, "consumed": 1 + extra,
                        "passed": _assemble(first, suffix, extra) == expected})
    return {
        "scope": "symbolic big-endian VInt model", "source_correspondence": "unproved",
        "assumptions": [
            "Leading-zero and leading-one counts have their integer definitions.",
            "The output has sufficient capacity. BufMut writes the indicated low bytes in big-endian order.",
            "Slice copies preserve byte order and from_be_bytes reads the same order.",
            "The width, flag, packing, payload and cursor contracts hold at the observed calls.",
        ],
        "classes": cases, "headers": headers,
        "passed": sum(c["cardinality"] for c in cases) == 1 << 64 and all(c["passed"] for c in cases + headers),
    }
