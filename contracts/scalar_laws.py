"""Independent operation laws for the driver scalar proofs, including private helpers."""

from dataclasses import dataclass

from cpp_contracts.rust_frontend.contracts import BOOL, INT_SUFFIX_TYPES, parse_rust_contract_expr
from cpp_contracts.shared.schema import canonical_digest

from async_paths import require


@dataclass(frozen=True)
class Law:
    inputs: str
    result: str
    ensures: str
    requires: str = "true"
    modifies: str = ""
    ordering: str = ""


FLAGS = ("self.was_unavailable_retry", "self.was_read_timeout_retry", "self.was_write_timeout_retry")
SESSION = " ".join(field + ":bool" for field in FLAGS)
SHARDER = "self.nr_shards:u16 self.msb_ignore:u8 "
LAWS = {
    "token-bias": Law("bits:u64", "u64", "result == bits.wrapping_add(9223372036854775808u64)"),
    "token-scale": Law("token:u64 count:u16", "u32",
                       "result == token * count / 18446744073709551616 && result < count", "count > 0"),
    "source-port": Law("port:u16 count:u16", "u16", "result == port % count && result < count", "count > 0"),
    "first-port": Law("start:u16 shard:u16 count:u16", "u32",
                      "result >= start && result < start + count && result % count == shard",
                      "count > 0 && shard < count"),
    "range-end": Law("candidate:u32 end:u16", "bool", "result == (candidate <= end)"),
    "port-method": Law(SHARDER + "source_port:u16", "u32",
                       "result == source_port % self.nr_shards && result < self.nr_shards"),
    "token-shift": Law(SHARDER + "token.value:i64", "u32",
                       "result < self.nr_shards && result == "
                       "(token.value.cast_unsigned().wrapping_add(9223372036854775808u64) << self.msb_ignore)"
                       " * self.nr_shards / 18446744073709551616", "self.msb_ignore < 64"),
    "serial": Law("self.tag:u16", "bool", "result == (self.tag == 8 || self.tag == 9)"),
    "timeout-floor": Law("millis:u64", "u64", "result == if millis == 0 { 1 } else { millis }"),
    "reset": Law(SESSION, "unit", " && ".join("!" + f for f in FLAGS), modifies="self"),
    "retry-limit": Law(SESSION + " serial:bool candidate.tag:u8", "u8",
                       "result == if serial { 0 } else { "
                       "if candidate.tag == 1 || (candidate.tag == 2 && !old(self.was_unavailable_retry)) { 2 } "
                       "else { if (candidate.tag == 3 && !old(self.was_read_timeout_retry)) || "
                       "(candidate.tag == 4 && !old(self.was_write_timeout_retry)) { 1 } else { 0 } } }"
                       + "".join(f" && {field} == (old({field}) || (!serial && candidate.tag == {i}))"
                                 for i, field in enumerate(FLAGS, 2)), modifies="self"),
    "read-eligibility": Law("received:i32 required:i32 data_present:bool", "bool",
                            "result == (received >= required && !data_present)"),
    "write-eligibility": Law("idempotent:bool batch_log:bool", "bool", "result == (idempotent && batch_log)"),
    "insufficient": Law("received:i32 required:i32", "bool", "result == (received < required)"),
    "acknowledged": Law("received:i32", "bool", "result == (received > 0)"),
    "reduction": Law("known_ok:i32 each_quorum:bool", "u8",
                     "result == if known_ok >= 3 { 3 } else { if known_ok == 2 { 2 } "
                     "else { if known_ok == 1 || each_quorum { 1 } else { 0 } } }"),
    "launch-budget": Law("remaining:usize", "bool",
                         "result == (old(remaining) > 0) && remaining == if result { old(remaining) - 1 } else { 0 }",
                         modifies="remaining"),
    "stream-id": Law("block:usize offset:u32", "i16",
                     "result >= 0 && result == block * 64 + offset && result.cast_unsigned() / 64 == block "
                     "&& result.cast_unsigned() % 64 == offset", "block < 512 && offset < 64"),
    "stream-mask": Law("offset:u32", "u64", "result == (1u64 << offset)", "offset < 64"),
    "orphan": Law("state.tag:isize", "bool", "result == (state.tag == 1)"),
    "claim": Law("word:u64 bit:u64", "u64",
                 "result == old(word) && word == (old(word) | bit) && (word & bit) == bit",
                 modifies="word", ordering="Acquire"),
    "unique-winner": Law("previous:u64 bit:u64", "bool", "result == ((previous & bit) == 0)"),
    "release": Law("word:u64 keep:u64", "u64", "result == old(word) && word == (old(word) & keep)",
                   modifies="word", ordering="Release"),
    "value-length": Law("len:i32", "u8", "result == if len >= 0 { 0 } else { if len == -1 { 1 } "
                        "else { if len == -2 { 2 } else { 3 } } }"),
    "raw-bytes": Law("count:usize buf.len:usize", "bool", "result == (count <= old(buf.len)) && "
                     "buf.len == if result { old(buf.len) - count } else { old(buf.len) }", modifies="buf"),
    "vint-width": Law("zeros:u32", "u32", "result >= 1 && result <= 9 && "
                      "if zeros == 64 { result == 1 } else { if zeros < 8 { result == 9 } "
                      "else { (result - 1) * 7 < 64 - zeros && 64 - zeros <= result * 7 } }", "zeros <= 64"),
    "vint-mask": Law("extra:u32", "u64", "result == if extra == 8 { 0 } else { "
                     "(255u64 ^ (255u64 >> extra)) << 8u32.wrapping_mul(extra) }", "extra <= 8"),
    "pack": Law("value:u64 flags:u64", "u64", "result == (value | flags)"),
    "payload": Law("word:u64 flags:u64", "u64", "result == (word & (flags ^ 18446744073709551615u64))"),
    "zigzag-encode": Law("v:i64", "u64", "result == if v >= 0 { v * 2 } else { 0 - v * 2 - 1 }"),
    "zigzag-decode": Law("v:u64", "i64", "result == if v % 2 == 0 { v / 2 } else { 0 - v / 2 - 1 }"),
}

PUBLIC = {
    "token-shift": ("u32", "Bias the signed token by 2^63, shift left by msb_ignore modulo 2^64, "
                    "multiply by the shard count and take the upper 64 bits."),
    "port-method": ("u32", "Return source_port modulo the positive shard count."),
    "reset": ("()", "Restore all used retry allowances to the initial state."),
    "serial": ("bool", "True exactly for Serial and LocalSerial."),
}

RESULT_TAGS = {
    "retry-limit": "None Same Next",
    "reduction": "Stop One Two Three",
    "value-length": "Bytes Null Unset Invalid",
}


def check_projection(area, source):
    """Resolve the numeric constants of the scalar statements against compiler types."""
    fields = source["parameter_projections"]
    tags = RESULT_TAGS.get(area)
    expected = [dict(name=name, tag=i) for i, name in enumerate(tags.split())] if tags else None
    require(source["result_variants"] == expected, "different result variants " + area)
    if area in {"token-shift", "port-method"}:
        receiver = fields[0]
        count, shift = receiver["bindings"]
        require(receiver["shared"] and not receiver["exclusive"]
                and count["name"] == "self.nr_shards" and count["nonzero"]
                and shift["name"] == "self.msb_ignore" and not shift["nonzero"],
                "invalid shard domain")
        if area == "token-shift":
            token, = fields[1]["bindings"]
            require(token["name"] == "token.value" and token["type"] == INT_SUFFIX_TYPES["i64"],
                    "wrong signed token")
    if area in {"reset", "retry-limit"}:
        receiver = fields[0]
        require(receiver["exclusive"] and not receiver["shared"]
                and tuple(b["name"] for b in receiver["bindings"]) == FLAGS
                and all(b["type"] == BOOL for b in receiver["bindings"])
                and [b["parameter"] for b in receiver["bindings"]] == source["mutable_parameters"],
                "different retry flags")
    for which, names in (("retry-limit", "Never Next Unavailable ReadTimeout WriteTimeout"),
                         ("orphan", "Free Waiting Ready Orphaned")):
        if area == which:
            require([(v["tag"], v["name"]) for v in fields[-1]["variants"]] == list(enumerate(names.split())),
                    "different parameter variants " + area)


def check_contract(area, source, contract):
    """Parse the independent clauses with the frontend's mathematical and machine arithmetic."""
    law = LAWS[area]
    width = source["pointer_width"]
    types = {**INT_SUFFIX_TYPES, "bool": BOOL}
    for kind in ("usize", "isize"):
        types[kind] = dict(kind="integer", bits=width, signed=kind == "isize", source_type=kind)
    symbols = {name: types[kind] for name, kind in (p.split(":") for p in law.inputs.split())}
    pre = parse_rust_contract_expr(law.requires, symbols, phase="requires", pointer_width=width)
    if law.result != "unit":
        symbols["result"] = types[law.result]
    post = parse_rust_contract_expr(law.ensures, symbols, pointer_width=width)
    require(contract["requires"] == [pre] and contract["ensures"] == [post],
            "different scalar operation " + area)
    require(contract["contract_fingerprint"] == canonical_digest(dict(
                schema_version=contract["metadata_version"], macro_version=source["macro_version"],
                **contract["raw_clauses"])) and contract["status"] == "ready" and not contract["proof"]
            and contract["outcomes"] == dict(panics="forbidden", throws=[dict(op="literal", type=BOOL, value=False)]),
            "unexpected contract or exits " + area)
    fields = {"self": FLAGS, "buf": ("buf.len",), "": ()}.get(law.modifies, (law.modifies,))
    frame = [dict(op="atomic-input" if law.ordering else "exclusive-input", name=name) for name in fields]
    require(contract["modifies"] == (frame or [dict(op="empty-footprint")])
            and len(source["mutable_parameters"]) == len(fields)
            and contract["models"] == ({"atomic_ordering": law.ordering} if law.ordering else {})
            and not source["cleanups"] and not source["is_async"] and not source["coroutines"]
            and not source["induction"] and not source["unrolled_backedges"], "unexpected frame " + area)
    check_projection(area, source)


def check_public(area, spec):
    shape, success = PUBLIC[area]
    domain = ("msb_ignore < 64." if area == "token-shift" else
              "Well-typed inputs satisfying the documented domain and Rust ownership rules.")
    policy = {"policy": "Advance only the affected policy's local state."} if area == "reset" else {}
    require(spec["return_shape"] == shape and spec["requires"] == domain and spec["success"] == success
            and spec["mode"] == "synchronous" and spec["errors"] is None and spec["failure"] is None
            and spec["effects"] == list(policy) and spec["transitions"] == policy and spec["progress_if"] == ["local"]
            and spec["cancellation"] == "No caller cancellation point within this synchronous operation."
            and spec["frame"] == "Only the listed effects and ownership transfers in the signature are permitted, including on early exit."
            and spec["cleanup"] == "Drop untransferred owned values once on exit. Borrowed outputs retain their declared lifetimes.",
            "different public law " + area)
