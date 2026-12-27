"""Check selected rustc MIR paths independently of the codec model."""

from collections import Counter

from cpp_contracts.rust_frontend.effects import at, result, trace_effects

from codec_sources import NATIVE, require


WRITER = "serialize::writers::CellWriter::<'buf>::"
BUILDER = "serialize::writers::CellValueBuilder::<'buf>::"
FRAME = "deserialize::frame_slice::FrameSlice::<'frame>::"
VECTOR = "deserialize::value::VectorIterator::<'frame, 'metadata, T>::"
SER = "serialize::value::"
DES = "deserialize::value::"
UDT = SER + "UdtFieldValues::<'a>::"
MAP_NEXT = "<" + DES + "MapIterator<'frame, 'metadata, K, V> as std::iter::Iterator>::next"
UDT_NEXT = "<" + DES + "UdtIterator<'frame, 'metadata> as std::iter::Iterator>::next"
BREAK = "branch Break from_residual return"
EXIT = "branch Break from_residual drop return"
OK = "branch Continue"


def iterator_paths():
    yield UDT + "new", [
        "iter peekable into_iter next Some next_if repeat",
        "iter peekable into_iter next None peek is_none True iter peekable return",
        "iter peekable into_iter next None peek is_none False iter map collect return"]
    yield UDT + "take", ["Indexed remove return", "InOrder next_if map return"]
    yield UDT + "smallest_leftover", ["Indexed keys min copied return", "InOrder return"]
    start = "split_first branch Continue write next "
    err = start + "Some Err into into to_owned new mk_deser_err drop "
    yield UDT_NEXT, ["split_first " + BREAK, start + "None return", start + "Some Ok return",
                     err + "Some return", err + "None return"]
    for it, paths in {
        "BytesSequenceIterator<'frame>": ["as_slice is_empty True return", "as_slice is_empty False read_cql_bytes return"],
        "FixedLengthBytesSequenceIterator<'frame>": [
            "checked_sub " + BREAK, "checked_sub branch Continue write read_cql_bytes return"],
        "ListlikeIterator<'frame, 'metadata, T>": ["next " + BREAK, "next branch Continue map_err and_then return"],
        "VectorIterator<'frame, 'metadata, T>": [
            "Some next_constant_length_elem return", "None next_variable_length_elem return"],
    }.items():
        yield f"<{DES}{it} as std::iter::Iterator>::next", paths
    # MIR re-tests the raw Results for conditional drop. Retain even the
    # infeasible combinations, independently of the semantic error priority.
    paths = ["Some Ok None", "None Some Ok", "None None"]
    for final in ("Some", "None"):
        paths.append("None Some Err drop " + final)
        for previous in ("Some", "None"):
            paths.append("Some Ok Some Ok call " + previous + " " + final)
        for previous in ("Some Err ", "Some Ok ", "None "):
            paths.append("Some Err mk_deser_err " + previous + ("drop " if previous == "Some Err " else "") + final)
            paths.append("Some Ok Some Err mk_deser_err " + previous + final)
    yield MAP_NEXT, ["next next " + path + " return" for path in paths]
    run = ("filter Some with_capacity as_slice len assert min assert split_at write assert write "
           "chunks_exact into_iter next ")
    rest = run + "None into_iter next "
    yield VECTOR + "into_vec", [
        "filter None collect_exact_vec return", run + "Some deserialize map_err " + EXIT,
        run + "Some deserialize map_err branch Continue push repeat", rest + "Some " + EXIT,
        rest + "Some branch Continue push repeat", rest + "None return"]


def projections():
    """Event order through each exit and loop backedge, including errors."""
    yield from iterator_paths()
    yield "frame::types::classify_length", [
        "('i32', -1) return", "('i32', -2) return",
        "('otherwise', 'i32', (-2, -1)) True return", "('otherwise', 'i32', (-2, -1)) False return"]
    yield "frame::types::read_bytes_opt", [
        "read_int " + BREAK, "read_int branch Continue True return",
        "read_int branch Continue False read_raw_bytes " + BREAK,
        "read_int branch Continue False read_raw_bytes branch Continue return"]
    for tag in ("set_null", "set_unset"):
        yield WRITER + tag, ["to_be_bytes extend_from_slice new return"]
    yield BUILDER + "new", ["len Omitted return", "len UnsignedVint extend_from_slice return",
                            "len Int to_be_bytes extend_from_slice return"]
    yield FRAME + "read_cql_bytes", ["read_bytes_opt " + BREAK, "read_bytes_opt branch Continue write map return"]
    yield FRAME + "read_exact_bytes", ["read_raw_bytes " + BREAK, "read_raw_bytes branch Continue write return"]
    yield "frame::types::read_int_length", [
        "read_int " + BREAK, "read_int branch Continue try_into " + BREAK,
        "read_int branch Continue try_into branch Continue return"]
    start = "len try_into map_err "
    yield WRITER + "set_value", [
        start + BREAK, start + OK + " Omitted extend_from_slice new return",
        start + OK + " Int to_be_bytes extend_from_slice extend_from_slice new return",
        start + OK + " UnsignedVint len unsigned_vint_encode extend_from_slice new return"]
    yield BUILDER + "finish", [
        "Omitted new return", "UnsignedVint write_vint_size " + BREAK,
        "UnsignedVint write_vint_size branch Continue new return", "Int len assert assert try_into map_err " + BREAK,
        "Int len assert assert try_into map_err branch Continue assert index_mut to_be_bytes copy_from_slice new return"]
    vint = "assert len assert try_from map_err "
    shift = vint + OK + " initialize index_mut unsigned_vint_encode len len assert index split_first expect index_mut write is_empty "
    yield BUILDER + "write_vint_size", [
        vint + BREAK, shift + "True return",
        shift + "False extend_from_slice deref_mut len assert copy_within len assert index_mut copy_from_slice return"]
    for mode in ("constant", "variable"):
        maker = "make_sub_writer_" + ("without_size" if mode == "constant" else "with_vint_size")
        yield SER + f"serialize_next_{mode}_length_elem", [
            maker + " serialize map_err " + BREAK, maker + " serialize map_err branch Continue return"]
    for mapping in (False, True):
        paths = [tag + " mk_typck_err_named drop return" for tag in ("Tuple", "UserDefinedType", "Vector", "Native")]
        for tag in ("Map", "Set", "List"):
            base = "Collection " + tag + " "
            if mapping != (tag == "Map"):
                paths.append(base + "mk_typck_err_named drop return")
                continue
            prefix = base + "into_value_builder try_into map_err "
            scan = prefix + OK + " to_be_bytes append_bytes into_iter next "
            paths.extend((prefix + EXIT, scan + "None drop finish map_err return"))
            step = scan + "Some "
            for _ in range(2 if mapping else 1):
                step += "make_sub_writer serialize map_err "
                paths.append(step + EXIT)
                step += OK + " "
            paths.append(step + "repeat")
        yield SER + ("serialize_mapping" if mapping else "serialize_sequence"), paths
    paths = ["True mk_ser_err_named drop return"]
    for tag, kind in (("Some", "constant"), ("None", "variable")):
        prefix = f"False into_value_builder type_size_for_vector {tag} into_iter next "
        step = prefix + f"Some serialize_next_{kind}_length_elem "
        paths.extend((prefix + "None drop finish map_err return", step + EXIT, step + OK + " repeat"))
    yield SER + "serialize_vector", paths

    for udt in (False, True):
        prefix = ("UserDefinedType deref deref deref ne False ne False deref new into_value_builder "
                  if udt else "into_value_builder zip enumerate ") + "into_iter next "
        step = prefix + ("Some deref take and_then " if udt else "Some ") + "make_sub_writer "
        present = step + "Some serialize_cql_value map_err "
        paths = [step + "None set_null repeat", present + EXIT, present + OK + " repeat"]
        if udt:
            paths.extend(t + " mk_typck_err return" for t in ("Tuple", "Vector", "Collection", "Native"))
            paths.extend("UserDefinedType deref deref deref ne " + cond + "clone into_owned clone into_owned mk_typck_err return"
                         for cond in ("True ", "False ne True "))
            paths.extend((prefix + "None smallest_leftover Some to_string mk_typck_err drop return",
                          prefix + "None smallest_leftover None finish map_err drop return"))
        else:
            paths.append(prefix + "None drop finish map_err return")
        yield SER + ("serialize_udt" if udt else "serialize_tuple_like"), paths

    yield SER + "serialize_cql_value", [
        *(tag + " serialize return" for tag in (*NATIVE, "Vector", "Set", "List")),
        "Map type_name len deref iter map serialize_mapping return", "UserDefinedType deref deref deref serialize_udt return",
        "Tuple Tuple len len True len len mk_typck_err return",
        "Tuple Tuple len len False deref iter deref iter serialize_tuple_like return",
        *("Tuple " + tag + " mk_typck_err return" for tag in ("UserDefinedType", "Vector", "Collection", "Native")),
        "Empty supports_special_empty_value True set_value unwrap return",
        "Empty supports_special_empty_value False mk_typck_err return"]
    yield VECTOR + "next_constant_length_elem", [
        "checked_sub " + BREAK, "checked_sub branch Continue write read_exact_bytes map_err and_then return"]
    yield VECTOR + "next_variable_length_elem", [
        "checked_sub " + BREAK,
        "checked_sub branch Continue write as_slice_mut unsigned_vint_decode map_err and_then and_then and_then return"]
    collect = "len with_capacity into_iter next "
    yield DES + "collect_exact_vec", [collect + "Some branch Break from_residual drop drop return",
                                      collect + "Some branch Continue push repeat", collect + "None drop return"]
    yield DES + "check_ascii", [
        *(tag + " return" for tag in ("Tuple", "UserDefinedType", "Vector", "Collection")),
        *("Native " + tag + " return" for tag in NATIVE if tag != "Ascii"),
        "Native Ascii is_ascii True return", "Native Ascii is_ascii False mk_deser_err return"]
    yield DES + "ensure_exact_length", ["try_into map_err return"]
    yield DES + "ensure_not_empty", ["is_empty True mk_deser_err return", "is_empty False return"]
    yield DES + "ensure_not_null_frame_slice", ["ok_or_else return"]
    for kind in ("slice", "owned"):
        yield DES + "ensure_not_null_" + kind, ["ensure_not_null_frame_slice map return"]
    yield DES + "ensure_tuple_type", [
        "Tuple as_slice try_into map_err map_err return",
        *(tag + " map_err return" for tag in ("UserDefinedType", "Vector", "Collection", "Native"))]
    nonnull = "ensure_not_null_slice "
    yield DES + "get_millis_from_timestamp_column", [
        nonnull + BREAK, nonnull + OK + " ensure_exact_length " + BREAK,
        nonnull + OK + " ensure_exact_length branch Continue from_be_bytes return"]
    nonempty = nonnull + OK + " ensure_not_empty "
    scale = nonempty + OK + " read_int map_err "
    yield DES + "get_unscaled_and_scale_from_decimal_column", [
        nonnull + BREAK, nonempty + BREAK, scale + BREAK,
        scale + OK + " is_empty True mk_deser_err return", scale + OK + " is_empty False return"]


def unsize(value):
    return ("cast", "PointerCoercion(Unsize, Implicit)", "&[u8]", ("ref", value))


def arguments(name, events):
    """Check data dependencies that call names alone cannot distinguish."""
    if name == MAP_NEXT:
        raw = ("mut", at(("arg", 1), "*", ".raw_iter"))
        require(events[0][3:] == events[1][3:] == (raw,), name)
        if len(events) > 6 and events[6][2:3] == ("std::ops::Fn::call",):
            captured = events[6][3][1]
            require(captured == ("closure", MAP_NEXT + "::{closure#0}",
                    *(("ref", at(("arg", 1), "*", field, "*")) for field in (".coll_typ", ".k_typ", ".v_typ")),
                    *(("ref", at(result(i), "Some", 0, "Ok", 0)) for i in (0, 1))), name)
            require(events[-1][1] == ("construct", "std::option::Option", "Some", result(6)), name)
    if name == UDT_NEXT and events[2][2] == "Continue":
        require(events[4][3:] == (("mut", at(("arg", 1), "*", ".raw_iter")),), name)
        if events[5][2] == "None" or events[6][2] == "Ok":
            value = (("Some", at(result(4), "Some", 0, "Ok", 0)) if events[5][2] == "Some" else ("None",))
            require(events[-1][1][3][2] == ("construct", "std::result::Result", "Ok",
                    ("construct", "std::option::Option", *value)), name)
    if name == "frame::types::classify_length":
        require(events[0][1] == ("arg", 1), name)
        if len(events) == 2:
            tag = {("i32", -1): "Null", ("i32", -2): "Unset"}[events[0][2]]
        else:
            require(events[1][1] == ("Le", "i32", ("i32", 0), ("arg", 1)), name)
            tag = "Bytes" if events[1][2] else "Invalid"
        require(events[-1] == ("return", ("construct", "frame::types::ValueLength", tag)), name)
    if name == "frame::types::read_bytes_opt":
        cursor = ("mut", at(("arg", 1), "*"))
        require(events[0][3:] == (cursor,), name)
        if events[2][2] == "Continue":
            size = at(result(1), "Continue", 0)
            require(events[3][1] == ("Lt", "i32", size, ("i32", 0)), name)
            if events[3][2]:
                require(events[-1][1][3] == ("construct", "std::option::Option", "None"), name)
            else:
                require(events[4][3:] == (("cast", "i32 as usize", "usize", size), cursor), name)
                if events[6][2] == "Continue":
                    require(events[-1][1][3] == ("construct", "std::option::Option", "Some",
                                                 at(result(5), "Continue", 0)), name)
    if name in (WRITER + "set_null", WRITER + "set_unset"):
        bits = -1 if name.endswith("set_null") else -2
        require(events[0][2:] == ("core::num::<impl i32>::to_be_bytes", ("i32", bits))
                and events[1][3:] == (("mut", at(("arg", 1), ".buf", "*")), unsize(result(0))), name)
    if name == BUILDER + "new" and events[1][2] == "Int":
        require(events[2][2:] == ("core::num::<impl i32>::to_be_bytes", ("i32", -3))
                and events[3][3:] == (("mut", at(("arg", 1), "*")), unsize(result(2))), name)
    if name.startswith(FRAME):
        frame = at(("arg", 1), "*", ".frame_subslice")
        prefix = (("arg", 2),) if name.endswith("read_exact_bytes") else ()
        require(events[0][3:] == (*prefix, ("mut", frame)), name)
        if events[2][2] == "Continue":
            require(events[3] == ("write", frame, ("ref", at(frame, "*"))), name)
            if name.endswith("read_cql_bytes"):
                require(events[4][3] == at(result(1), "Continue", 0), name)
    if name == WRITER + "set_value":
        contents = ("ref", at(("arg", 2), "*"))
        buf = ("mut", at(("arg", 1), ".buf", "*"))
        require(events[0][3:] == (contents,) and events[1][3:] == (result(0),), name)
        if events[4][2] == "Continue":
            tag = events[5][2]
            require(events[5][1] == at(("arg", 1), ".size_prefix") and events[-3][3:] == (buf, contents), name)
            if tag == "Int":
                require(events[6][2:] == ("core::num::<impl i32>::to_be_bytes", at(result(3), "Continue", 0))
                        and events[7][3:] == (buf, unsize(result(6))), name)
            if tag == "UnsignedVint":
                require(events[6][3:] == (contents,) and events[7][3:] == (("cast", "usize as u64", "u64", result(6)), buf), name)
    if name in (SER + "serialize_sequence", SER + "serialize_mapping") and len(events) > 8 and events[6][2] == "Continue":
        require(events[3][3:] == (("arg", 2),) and events[7][3:] == (at(result(5), "Continue", 0),)
                and events[8][3:] == (("mut", result(2)), unsize(result(7))), name)
        for index, pos in enumerate((13, 18)):
            if len(events) <= pos or events[pos - 1][2:3] != (BUILDER + "make_sub_writer",):
                continue
            require(events[pos][2] == SER + "SerializeValue::serialize", name)
            field = (index,) if name.endswith("mapping") else ()
            item = ("ref", at(result(10), "Some", 0, *field, "*"))
            require(events[pos][3] == item and events[pos][5] == result(pos - 1), name)
            require(events[pos][4][1][1][3] == at(("arg", 4), "*", "Collection", ".typ", events[1][2], index, 0), name)


def project(name, path):
    events = path["events"]
    arguments(name, events)
    tokens = [e[2].split("::")[-1] if e[0] == "call" else str(e[2]) if e[0] == "branch" else e[0]
              for e in events]
    if not path["returned"]:
        require("restart" in path and not path["changed"], f"{name} backedge")
        tokens.append("repeat")
    return " ".join(tokens)


def children(name, graph):
    """Check conversion bodies independently of their parent call sites."""
    closures = graph["closures"]
    if name == MAP_NEXT:
        child, = closures
        trace = trace_effects(child["effects"])
        require(trace["status"] == "observed" and child["def_path"] == name + "::{closure#0}", name)
        actual = Counter(project(child["def_path"], p) for p in trace["paths"])
        step = "deserialize map_err "
        require(actual == Counter([step + BREAK, step + OK + " " + step + EXIT,
                                   step + OK + " " + step + OK + " return"]), name)
        for path in trace["paths"]:
            events = path["events"]
            for field, i in enumerate((0, 4)):
                if events[i][2] == DES + "DeserializeValue::deserialize":
                    require(events[i][3:] == (("ref", at(("arg", 1), "*", field + 1, "*")),
                            at(("arg", 1), "*", field + 3, "*")), name)
            if events[-2][0] == "branch":
                require(events[-1] == ("return", ("construct", "std::result::Result", "Ok", ("tuple",
                        at(result(2), "Continue", 0), at(result(6), "Continue", 0)))), name)
        return sorted(actual.elements())
    expected = {
        UDT + "new": ["eq return", "as_str return"],
        UDT + "take": ["eq return", "return"],
        VECTOR + "into_vec": ["return", "mk_deser_err return"],
        VECTOR + "next_constant_length_elem": ["mk_deser_err return", "deserialize map_err return"],
        VECTOR + "next_variable_length_elem": ["new mk_deser_err return", "try_into map_err return",
                                               "read_exact_bytes map_err return", "deserialize map_err return"],
    }
    if name not in expected:
        return []
    actual = []
    for index, child in enumerate(closures):
        trace = trace_effects(child["effects"])
        require(trace["status"] == "observed" and len(trace["paths"]) == 1, name)
        path, = trace["paths"]
        events = path["events"]
        actual.append(project(child["def_path"], path))
        if name.startswith(UDT) and index == 0:
            require(events[0][3:] == (("ref", ("ref", at(("arg", 2), "*", "*", 0))),
                                      ("ref", at(("arg", 1), 0, "*"))), name)
        if name == VECTOR + "into_vec" and index == 0:
            require(events[0] == ("return", ("Gt", at(("arg", 2), "*"), ("usize", 0))), name)
        if events[0][0] == "call" and events[0][2] == DES + "DeserializeValue::deserialize":
            require(events[0][4] == ("construct", "std::option::Option", "Some", ("arg", 2)), name)
    require(actual == expected[name], name)
    return actual


def mir(inventory):
    rows = {r["source_receipt"]["def_path"]: r for r in inventory["profiles"][0]["definitions"]}
    checked = {}
    for name, expected in projections():
        row = rows[name]
        graph = row["source_receipt"]["effects"]
        trace = trace_effects(graph, stop_at_backedge=True)
        require(trace["status"] == "observed", name)
        for block in graph["blocks"]:
            if block.get("crate") == "scylla_cql_core":
                if block["callee"] in (SER + "SerializeValue::serialize", DES + "DeserializeValue::deserialize"):
                    continue  # Trait declaration. Concrete implementations are checked separately.
                require(block["def_hash"] == rows[block["callee"]]["source_receipt"]["def_hash"], name)
        actual = Counter(project(name, p) for p in trace["paths"])
        require(actual == Counter(expected), f"{name} {actual - Counter(expected)}")
        checked[name] = {"target": row["target_id"], "fingerprint": row["unit_fingerprint"],
                         "event_paths": sorted(actual.elements()), "child_paths": children(name, graph)}
    return checked
