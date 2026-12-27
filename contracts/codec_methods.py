"""Match compiler-selected value methods to the operations in Codec.antt.

Trace normal MIR including promoted conversion closures. Each metadata
case, early return and conversion step has a separate expectation.
External calls are symbolic. This check is independent of the kernels.
"""

from collections import Counter

from cpp_contracts.rust_frontend.effects import at, result, trace_effects

from codec_paths import BUILDER, DES, FRAME, SER, WRITER, unsize
from codec_sources import FIXED, NATIVE, require

RESULT = "std::result::Result"
OPTION = "std::option::Option"
COMPOSITE = {"Collection", "Vector", "Tuple", "UserDefinedType"}
TAGS = COMPOSITE | set(NATIVE)
COLUMNS = COMPOSITE | {"Native"}
COLLECTIONS = {"Collection Set", "Collection List", "Collection Map"}
SHAPES = (COLUMNS - {"Collection"}) | COLLECTIONS
SELF = at(("arg", 1), "*")
BREAK = "branch Break from_residual return"


def success(value):
    return ("return", ("construct", RESULT, "Ok", value))


def payload(i):
    return at(result(i), "Continue", 0)


def trace(graph, name):
    observed = trace_effects(graph, budget=8192, stop_at_backedge=True)
    require(observed["status"] == "observed" and all("restart" not in p for p in observed["paths"]), name)
    return [p["events"] for p in observed["paths"]]


def shape(events):
    return " ".join(e[2].split("::")[-1] if e[0] == "call" else str(e[2]) if e[0] == "branch" else e[0]
                    for e in events if e[0] not in {"assert", "drop"})


def match(paths, expected, name):
    actual = Counter(map(shape, paths))
    wanted = Counter(expected)
    require(actual == wanted, f"{name}: unexpected {actual - wanted}, missing {wanted - actual}")
    for events in paths:
        for i, event in enumerate(events):
            if event[0] == "branch" and event[2] in ("Break", "Continue"):
                require(event[1] == result(i - 1) and events[i - 1][2:] == ("std::ops::Try::branch", result(i - 2)), name)
                if event[2] == "Break":
                    require(events[i + 1][2:] == ("std::ops::FromResidual::from_residual",
                            at(result(i - 1), "Break", 0)) and events[-1] == ("return", result(i + 1)), name)


def fallible(*steps, finish="return", prefix=""):
    """One propagation path per '?' and the remaining normal continuations."""
    for step in steps:
        yield prefix + step + " " + BREAK
        prefix += step + " branch Continue "
    yield prefix + finish


def native_encode(rust, tag, feature):
    if tag == "Inet":
        return ["V4 octets set_value unwrap return", "V6 octets set_value unwrap return"]
    if tag in ("Uuid", "Timeuuid"):
        return ["as_bytes as_ref set_value unwrap return"]
    if tag == "Boolean":
        return ["set_value unwrap return"]
    if tag == "Duration":
        return ["initialize index_mut vint_encode vint_encode vint_encode len len index set_value unwrap return"]
    if tag == "Decimal":
        if feature:
            return fallible("into_value_builder as_bigint_and_exponent try_into map_err",
                            "to_be_bytes append_bytes to_signed_bytes_be deref append_bytes finish map_err")
        return fallible("into_value_builder as_signed_be_bytes_slice_and_exponent to_be_bytes "
                        "append_bytes append_bytes finish map_err")
    if tag == "Blob":
        step = {"bytes::Bytes": "deref ", "&[u8]": ""}.get(rust, "as_ref ")
        return fallible(step + "set_value map_err")
    if tag == "Varint":
        step = "to_signed_bytes_be as_slice" if feature else "as_signed_bytes_be_slice"
        return fallible(step + " set_value map_err")
    if tag in ("Ascii", "Text"):
        return fallible("as_bytes set_value map_err")
    if feature:
        if rust == "chrono::NaiveTime":
            return fallible("try_from map_err", "serialize")
        return fallible("into serialize")
    return ["to_be_bytes as_slice set_value unwrap return"]


def native_decode(rust, tag, feature):
    strict = "ensure_not_null_slice"
    if tag == "Blob":
        return fallible("ensure_not_null_owned" if rust == "bytes::Bytes" else strict,
                        finish="to_vec return" if rust.startswith("std::vec") else "return")
    if tag == "Duration":
        return fallible(strict, *(["vint_decode map_err", "try_from map_err"] * 2), "vint_decode map_err")
    if tag == "Decimal":
        return fallible("get_unscaled_and_scale_from_decimal_column", finish=(
            "from_signed_bytes_be from return" if feature else "from_signed_be_bytes_slice_and_exponent return"))
    if tag == "Varint":
        return fallible(strict, "ensure_not_empty", finish=(
            "from_signed_bytes_be return" if feature else "from_signed_bytes_be_slice return"))
    if tag == "Ascii|Text":
        return fallible(strict, "check_ascii", "from_utf8 map_err",
                        finish="to_string return" if rust == "std::string::String" else "return")
    if tag == "Inet":
        return [strict + " " + BREAK, *(strict + " branch Continue try_from " + tail for tail in
                ("Ok from return", "Err try_from Ok from return", "Err try_from Err len mk_deser_err return"))]
    if tag == "Time":
        steps = ["try_into map_err"] if feature else []
        return fallible("get_nanos_from_time_column", *steps)
    if tag == "Timestamp":
        start = "get_millis_from_timestamp_column"
        if feature == "chrono-04":
            return [start + " " + BREAK, *(start + " branch Continue timestamp_millis_opt " + tail for tail in
                    ("None mk_deser_err return", "Ambiguous mk_deser_err return", "Single return"))]
        return fallible(start, finish="from_unix_timestamp_nanos map_err return" if feature else "return")
    if tag == "Date" and feature:
        start = "get_days_since_epoch_from_date_column"
        if feature == "chrono-04":
            return fallible(start, "try_days ok_or_else", finish="from_ymd_opt unwrap checked_add_signed ok_or_else return")
        return fallible(start, finish="days from_calendar_date unwrap checked_add ok_or_else return")
    end = {"Boolean": "return", "Uuid": "from_be_bytes from_u128 return",
           "Timeuuid": "from_be_bytes from_u128 from return"}.get(tag, "from_be_bytes return")
    return fallible(strict, "ensure_exact_length", finish=end)


def encoding_operands(name, rust, tag, events):
    writes = [e for e in events if e[0] == "call" and e[2] == WRITER + "set_value"]
    wrapped = rust in ("value::Counter", "value::CqlDate", "value::CqlTime", "value::CqlTimestamp")
    if tag in ("Time", "Timestamp", "Date") and not wrapped:
        require(events[2][3:] == (SELF,), name)
        fallible_time = rust == "chrono::NaiveTime"
        if not fallible_time or events[5][2] == "Continue":
            converted = payload(4) if fallible_time else result(2)
            require(events[6 if fallible_time else 3][2:] == (
                SER + "SerializeValue::serialize", ("ref", converted), ("ref", at(("arg", 2), "*")), ("arg", 3)), name)
        return
    if tag != "Decimal":
        require(len(writes) == 1 and writes[0][3] == ("arg", 3), name)
        write, = writes
    if rust in FIXED or wrapped:
        receiver = SELF if rust in FIXED else at(SELF, 0)
        require(events[2][3:] == (receiver,) and events[3][3:] == (("ref", result(2)),)
                and write[4] == ("ref", at(result(3), "*")) and events[5][3:] == (result(4),)
                and events[-1] == success(result(5)), name)
    elif tag == "Boolean":
        require(write[4] == unsize(("array", ("cast", "bool as u8", "u8", SELF))), name)
    elif tag == "Inet":
        require(events[2][1] == SELF and events[3][3:] == (("ref", at(SELF, events[2][2], 0)),)
                and write[4] == unsize(result(3)), name)
    elif tag in ("Blob", "Ascii", "Text", "Uuid", "Timeuuid", "Varint"):
        value = SELF
        if rust != "&[u8]":
            require(events[2][3:] == (("ref", SELF),), name)
            value = result(2)
            if tag in ("Uuid", "Timeuuid") or rust == "num_bigint::BigInt":
                ref = value if tag == "Varint" else at(value, "*")
                require(events[3][3:] == (("ref", ref),), name)
                value = result(3)
        require(write[4] == ("ref", at(value, "*")), name)
    elif tag == "Duration":
        require([e[3] for e in events[4:7]] == [
            ("cast", "i32 as i64", "i64", at(SELF, ".months")),
            ("cast", "i32 as i64", "i64", at(SELF, ".days")), at(SELF, ".nanoseconds")], name)
    elif tag == "Decimal":
        require(events[2][3:] == (("arg", 3),) and events[3][3:] == (("ref", SELF),)
                and events[4][3:] == (at(result(3), 1),), name)
        appends = [e for e in events if e[0] == "call" and e[2] == BUILDER + "append_bytes"]
        if appends:
            index, = [i for i, e in enumerate(events) if e[0] == "call" and e[2].endswith("::to_be_bytes")]
            digits = at(result(3), 0)
            if rust == "bigdecimal::BigDecimal":
                require(events[index][3:] == (payload(6),) and events[10][3:] == (("ref", digits),)
                        and events[11][3:] == (("ref", result(10)),), name)
                digits = result(11)
            require([e[3:] for e in appends] == [
                (("mut", result(2)), unsize(result(index))), (("mut", result(2)), ("ref", at(digits, "*")))], name)


def native_method(receipt, op, rust, family, feature):
    name, graph = receipt["def_path"], receipt["effects"]
    paths = trace(graph, name)
    if op == "deserialize":
        child, = graph["closures"]
        promoted = ("promoted", receipt["def_hash"], 0, child["def_path"])
        require(paths == [(("call", "core", "std::ops::Fn::call", ("ref", at(promoted, "*")),
                            ("tuple", ("arg", 1), ("arg", 2))), ("return", result(0)))], name)
        graph = child["effects"]
        paths = trace(graph, name)
        match(paths, native_decode(rust, family, feature), name)
        widths = [b["constants"] for b in graph["blocks"] if b.get("callee") == DES + "ensure_exact_length"]
        direct_width = rust in FIXED or family in ("Uuid", "Timeuuid", "Boolean", "Counter") or (
            family == "Date" and not feature)
        require(widths == ([[str(NATIVE[family][1])]] if direct_width else []), name)
        for events in paths:
            require(events[0][3:] == (("ref", at(("arg", 2), "*")), ("arg", 3)), name)
            if widths and events[2][2] == "Continue":
                require(events[3][4] == ("ref", at(payload(1), "*")), name)
                if events[5][2] == "Continue":
                    if family == "Boolean":
                        require(events[-1] == success(("Ne", ("index", at(payload(4), "*"), ("usize", 0)), ("u8", 0))), name)
                    else:
                        require(events[6][3:] == (at(payload(4), "*"),), name)
                        value = result(len(events) - 2)
                        if family in ("Counter", "Date"):
                            value = ("construct", rust, rust.split("::")[-1], value)
                        require(events[-1] == success(value), name)
        return len(paths)
    accepted = set(family.split("|"))
    rejected = TAGS - accepted
    column = at(("arg", 1 if op == "type_check" else 2), "*")
    expected = []
    for tag in TAGS:
        prefix = ("Native " if tag in NATIVE else "") + tag + " "
        if tag in rejected:
            expected.append(prefix + "mk_typck_err return")
        elif op == "type_check":
            expected.append(prefix + "return")
        else:
            expected.extend(prefix + tail for tail in native_encode(rust, tag, feature))
    match(paths, expected, name)
    for events in paths:
        require(events[0][:2] == ("branch", column), name)
        tag = events[0][2]
        if tag == "Native":
            require(events[1][:2] == ("branch", at(column, "Native", 0)), name)
            tag = events[1][2]
        if tag in rejected:
            require(events[-2][3] == ("ref", column) and events[-2][4][2] == "MismatchedType"
                    and events[-1] == ("return", ("construct", RESULT, "Err", result(len(events) - 2))), name)
        elif op == "type_check":
            require(events[-1] == success(("tuple",)), name)
        else:
            encoding_operands(name, rust, tag, events)
    return len(paths)


def tuple_reads(graph, arity, name):
    """Split by the first missing field, avoiding 2^16 impossible paths.

    After is_empty succeeds, no raw cell is read. Check the same cursor,
    each missing-field None and the exact position in the returned tuple.
    """
    tests = [b for b in graph["blocks"] if b.get("callee") == FRAME + "is_empty"]
    require(len(tests) == arity, name)
    total = 0
    for count in range(arity + 1):
        blocks = list(graph["blocks"])
        for field, test in enumerate(tests):
            index = test["normal"]
            branch = blocks[index]
            require(branch["kind"] == "switch" and branch["boolean"]
                    and branch["discr"] == {"move": [test["dest"]]}
                    and not branch["statements"], name)
            blocks[index] = {**branch, "discr": field >= count}
        paths = trace({**graph, "blocks": blocks}, name)
        steps = ["ensure_tuple_type expect ensure_not_null_frame_slice"]
        for i in range(arity):
            if i < count:
                steps.extend(["is_empty read_cql_bytes map_err", "deserialize map_err"])
            else:
                steps.append("is_empty deserialize map_err")
        match(paths, fallible(*steps), name)
        for events in paths:
            values = []
            raw = None
            end = False
            for i, event in enumerate(events):
                if event[0] != "call":
                    continue
                if event[2] == FRAME + "is_empty":
                    require(event[3:] == (("ref", payload(3)),), name)
                if event[2] == FRAME + "read_cql_bytes":
                    require(not end and event[3:] == (("mut", payload(3)),), name)
                    raw = payload(i + 2)
                if event[2] == DES + "DeserializeValue::deserialize":
                    end = raw is None
                    field = len(values)
                    require(end == (field >= count) and event[3:] == (
                        ("ref", ("offset", at(result(1), "*"), field, arity)),
                        ("construct", OPTION, "None") if end else raw), name)
                    values.append(payload(i + 2))
                    raw = None
            if "Break" not in shape(events):
                require(events[-1] == success(("tuple", *values)), name)
        total += len(paths)
    return total


def tuple_method(receipt, op, rust):
    name, graph = receipt["def_path"], receipt["effects"]
    arity = rust.count("T")
    if op != "serialize":
        lengths = [b["constants"] for b in graph["blocks"] if b.get("callee") == DES + "ensure_tuple_type"]
        require(lengths == [[str(arity)]], name)
    if op == "deserialize":
        return tuple_reads(graph, arity, name)
    paths = trace(graph, name)
    if op == "type_check":
        match(paths, fallible("ensure_tuple_type", *(["type_check map_err"] * arity)), name)
        for events in paths:
            calls = [e for e in events if e[0] == "call" and e[2] == DES + "DeserializeValue::type_check"]
            for i, event in enumerate(calls):
                require(event[3] == ("ref", ("offset", at(payload(1), "*"), i, arity)), name)
        return len(paths)
    expected = [t + " mk_typck_err return" for t in COLUMNS - {"Tuple"}]
    expected.append("Tuple as_slice False len mk_typck_err return")
    expected.extend(fallible(*(["make_sub_writer serialize map_err"] * arity),
                             prefix="Tuple as_slice True into_value_builder ", finish="finish map_err return"))
    match(paths, expected, name)
    for events in paths:
        if events[0][2] != "Tuple":
            continue
        require(events[2][1] == ("Ge", ("PtrMetadata", result(1)), ("usize", arity)), name)
        field = 0
        for i, event in enumerate(events):
            if event[0] == "call" and event[2] == SER + "SerializeValue::serialize":
                require(events[i - 1][2:] == (BUILDER + "make_sub_writer", ("mut", result(3)))
                        and event[3:] == (("ref", at(SELF, field)),
                            ("ref", ("offset", at(result(1), "*"), field, arity)), result(i - 1)), name)
                field += 1
    return len(paths)


def dynamic():
    yield "ensure_not_null_frame_slice " + BREAK
    start = "ensure_not_null_frame_slice branch Continue as_slice is_empty "
    for tag in TAGS:
        prefix = start + "True " + ("Native " if tag in NATIVE else "") + tag + " "
        if tag in ("Ascii", "Blob", "Text"):
            yield from fallible("deserialize", prefix=prefix)
        else:
            yield prefix + "return"
    start += "False "
    for tag in [*("Native " + k for k in NATIVE), "Collection List", "Collection Set"]:
        yield from fallible("deserialize", prefix=start + tag + " ")
    yield from fallible("deserialize", "collect_exact_vec", prefix=start + "Collection Map ")
    yield from fallible("deserialize", "into_vec", prefix=start + "Vector ")
    yield from fallible("deref iter map collect_exact_vec", prefix=start + "Tuple ")
    yield from fallible("deserialize", "map collect_exact_vec", prefix=start + "UserDefinedType ",
                        finish="deref clone into_owned deref clone into_owned return")


def composite(op, rust, family):
    if op == "type_check":
        if family in ("dynamic", "raw", "FrameSliceWithMetadata"):
            return ["return"]
        if family in ("UdtIterator", "VectorIterator"):
            vector = family == "VectorIterator"
            tag = "Vector" if vector else "UserDefinedType"
            expected = [t + " mk_typck_err return" for t in COLUMNS - {tag}]
            if vector:
                expected.extend(fallible("Vector type_check map_err"))
            else:
                expected.append("UserDefinedType return")
            return expected
        if family in ("ListlikeIterator", "MapIterator", "set", "list|set|vector"):
            accepted = {"Collection Set"}
            if family in ("ListlikeIterator", "list|set|vector"):
                accepted.add("Collection List")
            if family == "list|set|vector":
                accepted.add("Vector")
            if family == "MapIterator":
                accepted = {"Collection Map"}
            expected = [t + " mk_typck_err return" for t in SHAPES - accepted]
            if family == "MapIterator":
                expected.extend(fallible("Collection Map type_check map_err", "type_check map_err"))
            else:
                expected.extend(t + " type_check map_err return" for t in accepted)
            return expected
        return ["type_check map_err return"]
    if op == "serialize":
        if family in ("secret", "delegate"):
            receiver = {"secret": "expose_secret "}.get(family, "")
            if "Cow" in rust or "Arc" in rust:
                receiver = "as_ref " if "Cow" in rust else "deref "
            return [receiver + "serialize map_err return"]
        if family == "list|set|vector":
            step = " type_name len " + ("deref " if rust.startswith("std::vec") else "") + "iter "
            return [t + (step + "serialize_vector return" if t == "Vector" else
                         step + "serialize_sequence return" if t in ("Collection Set", "Collection List") else
                         " type_name mk_typck_err_named return") for t in SHAPES]
        if family == "unset" and rust == "value::Unset":
            return ["set_unset return"]
        return {
            "map": ["type_name len iter serialize_mapping return"],
            "set": ["type_name len iter serialize_sequence return"],
            "unset": ["Set serialize map_err return", "Unset set_unset return"],
            "optional": ["Some serialize map_err return", "None set_null return"],
            "dynamic": ["serialize_cql_value map_err return"],
            "empty": ["supports_special_empty_value True Value serialize map_err return",
                      "supports_special_empty_value True Empty set_value unwrap return",
                      "supports_special_empty_value False mk_typck_err return"],
        }[family]
    if family == "dynamic":
        return dynamic()
    if family in ("raw", "FrameSliceWithMetadata"):
        return ["return"]
    if family in ("secret", "delegate"):
        return ["deserialize map map_err return"]
    if family in ("map", "set"):
        return ["deserialize and_then map_err return"]
    if family == "optional":
        return ["map transpose map_err return"]
    if family == "empty":
        return ["ensure_not_null_slice " + BREAK, "ensure_not_null_slice branch Continue is_empty True return",
                *fallible("ensure_not_null_slice branch Continue is_empty False deserialize map_err")]
    panic = " from_str_nonconst panic_fmt"
    if family == "VectorIterator":
        return [*(t + panic for t in COLUMNS - {"Vector"}),
                *fallible("Vector ensure_not_null_frame_slice", finish="type_size_for_vector new return")]
    if family == "UdtIterator":
        start = "ensure_not_null_frame_slice branch Continue "
        return ["ensure_not_null_frame_slice " + BREAK, *(start + t + panic for t in COLUMNS - {"UserDefinedType"}),
                start + "UserDefinedType deref as_ref deref as_ref deref as_ref new return"]
    accepted = {"Collection Map"} if family == "MapIterator" else {"Collection List", "Collection Set"}
    if family == "list|set|vector":
        accepted.add("Vector")
        return [t + (" deserialize and_then map_err return" if t in accepted else panic) for t in SHAPES]
    require(family in ("ListlikeIterator", "MapIterator"), family)
    expected = [t + panic for t in SHAPES - accepted]
    for tag in accepted:
        expected.append(tag + " None empty return")
        expected.extend(fallible(tag + " Some as_slice_mut read_int_length map_err", finish="new return"))
    return expected


def composite_method(receipt, op, rust, family):
    name, graph = receipt["def_path"], receipt["effects"]
    paths = trace(graph, name)
    match(paths, composite(op, rust, family), name)
    for events in paths:
        if op != "deserialize" or "Break" in shape(events) or events[-1][0] != "return":
            continue
        if family == "raw":
            require(events[-1] == success(("arg", 2)), name)
        elif family == "FrameSliceWithMetadata":
            require(events[-1] == success(("construct", DES + family, family, ("arg", 2), ("ref", SELF))), name)
        elif family in ("MapIterator", "ListlikeIterator") and "Some" in shape(events):
            count = payload(6)
            if family == "MapIterator":
                operands = (("usize", 2), count)
                if receipt["overflow_checks"]:
                    product = ("MulWithOverflow", *operands)
                    require(events[8] == ("assert", at(product, 1), False), name)
                    count = at(product, 0)
                else:
                    count = ("Mul", *operands)
            require(events[-2][-2:] == (count, at(("arg", 2), "Some", 0)), name)
        elif family == "dynamic":
            # Check the actual operand of the returned enum, even when
            # replacing it would leave the set of callees unchanged.
            tag = events[6][2]
            if tag == "Native" or tag == "Collection" and not events[5][2]:
                tag = events[7][2]
            if events[5][2] and tag not in ("Ascii", "Blob", "Text"):
                tag, fields = "Empty", ()
            elif tag == "UserDefinedType":
                fields = (result(16), result(19), payload(12))
            else:
                fields = (payload(len(events) - 3),)
            require(events[-1] == success(("construct", "value::CqlValue", tag, *fields)), name)
    return len(paths)


def methods(inventory, selected):
    """Reconcile two compiler views. Keep both versions of a duplicate name."""
    profile = inventory["profiles"][0]
    config = profile["configuration"]
    require(config["profile_name"] == selected["id"] and config["features"] == selected["features"],
            "MIR configuration differs from the trait matrix")
    expected = {}
    for record in selected["methods"].values():
        op, rust, feature = record["role"]
        key = record["method"]
        # num-bigint versions share a display path and a wire contract.
        # Their distinct expansion sites are checked in codec_sources.
        expected.setdefault(key, []).append((op, rust, record["family"], feature))
    checked = {}
    local = {row["source_receipt"]["def_hash"]: row["source_receipt"]["def_path"]
             for row in profile["definitions"]}
    traits = {SER + "SerializeValue::serialize", DES + "DeserializeValue::deserialize",
              DES + "DeserializeValue::type_check"}

    def check_calls(graph):
        if graph is None:
            return
        for block in graph["blocks"]:
            if block.get("crate") == "scylla_cql_core" and block["callee"] not in traits:
                require(local.get(block["def_hash"]) == block["callee"], block["callee"])
        for closure in graph["closures"]:
            check_calls(closure["effects"])

    for row in profile["definitions"]:
        name = row["qualified_name"]
        receipt = row["source_receipt"]
        if name not in expected:
            continue
        require(expected[name], f"extra implementation {name}")
        op, rust, family, feature = expected[name].pop()
        check_calls(receipt["effects"])
        if family in NATIVE or family == "Ascii|Text":
            count = native_method(receipt, op, rust, family, feature)
        elif family == "tuple":
            count = tuple_method(receipt, op, rust)
        else:
            count = composite_method(receipt, op, rust, family)
        identity = receipt["def_hash"]
        require(identity not in checked, f"duplicated receipt {name}")
        checked[identity] = {"method": name, "family": family, "checked_paths": count,
                             "laws": obligations(family, feature or family in ("delegate", "secret")),
                             "fingerprint": row["unit_fingerprint"]}
    require(not any(expected.values()), f"missing MIR methods {[n for n in expected if expected[n]]}")
    return checked


def obligations(family, has_adapter):
    """Model laws used by each representation after metadata selection."""
    if family == "unset":
        # Unset is request-only. Request classifiers are in Readers.antt.
        return ["word32", "header_inverse"]
    laws = {"typed_frame", "incompatible", "checked_frame"}
    if has_adapter:
        laws.add("adapter")
    if family in NATIVE:
        width = NATIVE[family][1]
        if isinstance(width, int):
            laws.update(("word" + str(width * 8), "numeric_cell", "bad_width"))
        laws.update({
            "Boolean": ("canonical_bool",),
            "Decimal": ("decimal_fields", "decimal_digits", "decimal_length"),
            "Duration": ("duration_signed", "duration_overflow", "vint_prefix_error"),
            "Varint": ("empty_varint", "unwrap"),
            "Time": ("time_cell", "day_clock", "day_bound"),
            "Timestamp": ("millis",),
            "Date": ("epoch",),
            "Inet": ("bad_inet", "unwrap"),
            "Blob": ("unwrap",),
        }.get(family, ()))
    elif family == "Ascii|Text":
        laws.update(("bad_ascii", "bad_utf", "unwrap"))
    else:
        laws.add("metadata_round")
        if family in ("map", "MapIterator", "dynamic"):
            laws.update(("map_both", "map_truncated", "raw_priority", "key_priority", "value_failure"))
        if family in ("set", "map", "ListlikeIterator", "MapIterator", "list|set|vector", "dynamic"):
            laws.update(("collection", "counted_items", "short_count", "negative_count", "wrong_element"))
        if family in ("VectorIterator", "list|set|vector", "dynamic"):
            laws.update(("vector", "vector_checked", "vector_short", "vint_prefix_error"))
        if family in ("tuple", "UdtIterator", "dynamic"):
            laws.update(("missing_field", "null_field", "malformed_field", "nested_payload"))
        if family in ("empty", "optional", "raw", "FrameSliceWithMetadata", "dynamic"):
            laws.update(("null_response", "checked_null", "mixed_nulls"))
    return sorted(laws)
