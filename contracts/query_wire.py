"""Check the statement serializers and recover CQL tags from promoted MIR."""

from cpp_contracts.rust_frontend.effects import at, result, trace_effects

from async_paths import Path, require
from prepared_evidence import A, B, DEREF, PREP, effects, ok, ref

PARAMS = "frame::request::query::QueryParameters::<'_>::serialize"
BATCH_WRITE = "frame::request::batch::Batch::<'_, Statement, Values>::do_serialize"
ITEM = "frame::request::batch::serialize_batch_statement"
STATEMENT = ("statement::batch::<impl std::convert::From<&'a statement::batch::BatchStatement> for "
             "scylla_cql::frame::request::batch::BatchStatement<'b>>::from")
SCALAR = "scylla_cql_core::serialize::row::SerializedValues::"
ITER = "serialize::raw_batch::RawBatchValuesIterator::"
SLICE = "core::slice::<impl [T]>::"
WRITER = "scylla_cql_core::serialize::RowWriter::<'buf>::"
BUF = ("mut", at(B, "*"))
THIS = at(A, "*")
SUCCESS = ok(("tuple",))
PUT = "bytes::BufMut::put_u8"


def serializer(kind):
    receiver = {"Batch": "Batch<'_, Statement, Values>", "Query": "Query<'_>", "Execute": "Execute<'_>"}[kind]
    return f"<frame::request::{kind.lower()}::{receiver} as frame::request::SerializableRequest>::serialize"


def borrowed(value):
    return ("construct", "std::borrow::Cow", "Borrowed", value)


def write(p, name, value):
    return p.call("scylla_cql", "frame::types::write_" + name, value, BUF)


def serial_flags(p, mask, bit, field):
    yes = p.core("option::Option::<T>::is_some", ref(field))
    return ("BitOr", mask, ("u8", bit)) if p.branch(yes, True, False) else mask


def optional(p, field, name):
    if p.branch(field, "Some", "None") == "Some":
        write(p, name, at(field, "Some", 0))


def parameters(graph):
    # There are two reads of each optional field. The interpreter explores
    # even inconsistent combinations. Check both reads independently.
    report = trace_effects(graph, budget=50000)
    require(report["status"] == "observed" and len(report["paths"]) == 2304, "missing parameter cases")
    masks = set()
    for raw in report["paths"]:
        p = Path(raw)
        write(p, "consistency", at(THIS, ".consistency"))
        state = p.call("scylla_cql_core", "scylla_cql_core::frame::request::query::PagingState::as_bytes_slice",
                       ref(THIS, ".paging_state"))

        def values():
            return ref(p.call("core", DEREF, ref(THIS, ".values")), "*")

        def empty():
            return p.branch(p.call("scylla_cql_core", SCALAR + "is_empty", values()), True, False)

        mask = ("u8", 0)
        if not empty():
            mask = ("BitOr", mask, ("u8", 1))
        if p.branch(at(THIS, ".skip_metadata"), True, False):
            mask = ("BitOr", mask, ("u8", 2))
        size, serial, time = (at(THIS, f) for f in (".page_size", ".serial_consistency", ".timestamp"))
        for bit, field in ((4, size), (8, state), (16, serial), (32, time)):
            mask = serial_flags(p, mask, bit, field)
        p.call("bytes", PUT, BUF, mask)
        masks.add(mask)
        if not empty():
            p.call("scylla_cql_core", SCALAR + "write_to_request", values(), BUF)
        optional(p, size, "int")
        if p.branch(state, "Some", "None") == "Some":
            view = p.call("core", DEREF, ref(state, "Some", 0, "*"))
            if p.propagate(write(p, "bytes", ref(view, "*"))) is None:
                continue
        optional(p, serial, "serial_consistency")
        optional(p, time, "long")
        p.finish(SUCCESS)
    require(len(masks) == 64, "missing query parameter mask")
    return len(report["paths"])


def envelope(graph, kind):
    count = {"Query": 3, "Execute": 8, "Batch": 2}[kind]
    for events in effects(graph, count):
        p = Path({"events": events})

        def mapped(value, error):
            constructor = "scylla_cql_core::frame::frame_errors::" + kind + "SerializationError::" + error
            return p.propagate(p.core("result::Result::<T, E>::map_err", value, ("function", constructor)))

        if kind == "Batch":
            if p.propagate(p.call("scylla_cql", BATCH_WRITE, ref(THIS), BUF)) is None:
                continue
        else:
            if kind == "Query":
                text = p.call("core", DEREF, ref(THIS, ".contents"))
                if mapped(write(p, "long_string", ref(text, "*")), "StatementStringSerialization") is None:
                    continue
            else:
                key = p.core("convert::AsRef::as_ref", ref(THIS, ".id"))
                if mapped(write(p, "short_bytes", ref(key, "*")), "StatementIdSerialization") is None:
                    continue
                meta = p.core("option::Option::<T>::as_ref", ref(THIS, ".result_metadata_id"))
                if p.branch(meta, "Some", "None") == "Some":
                    key = p.core("convert::AsRef::as_ref", ref(meta, "Some", 0, "*"))
                    if mapped(write(p, "short_bytes", ref(key, "*")), "ResultMetadataIdSerialization") is None:
                        continue
            body = p.call("scylla_cql", PARAMS, ref(THIS, ".parameters"), BUF)
            if mapped(body, "QueryParametersSerialization") is None:
                continue
            hint = at(THIS, ".tablet_version_block")
            if kind == "Execute" and p.branch(hint, "Some", "None") == "Some":
                p.call("alloc", "std::vec::Vec::<T, A>::push", BUF, at(hint, "Some", 0))
        p.finish(SUCCESS)
    return count


def statement(units):
    for row in effects(units[STATEMENT]["effects"], 2):
        p = Path({"events": row})
        form = p.branch(THIS, "Query", "PreparedStatement")
        if form == "Query":
            value = ref(THIS, form, 0, ".contents")
        else:
            value = ref(p.call("scylla", PREP + "get_id", ref(THIS, form, 0)), "*")
            form = "Prepared"
        v = p.call("core", DEREF, value)
        p.finish(("return", ("construct", "scylla_cql::frame::request::batch::BatchStatement",
                             form, borrowed(ref(v, "*")))))
    tags = {}
    for row in effects(units[ITEM]["effects"], 4):
        p = Path({"events": row})
        form = p.branch(THIS, "Query", "Prepared")
        _, call = p.next()
        require(call[:4] == ("call", "bytes", PUT, BUF) and call[4][0] == "u8", "missing statement tag")
        tag = call[4][1]
        require(tags.setdefault(form, tag) == tag, "unstable statement tag")
        field, name = (".text", "long_string") if form == "Query" else (".id", "short_bytes")
        source = p.call("core", DEREF, ref(THIS, form, field))
        wire = write(p, name, ref(source, "*"))
        mapped = p.core("result::Result::<T, E>::map_err", wire, row[4][4])
        if p.propagate(mapped) is not None:
            p.finish(SUCCESS)
    require(tags == {"Query": 0, "Prepared": 1}, "wrong batch entry tags")
    return tags


def batch(graph):
    report = trace_effects(graph, stop_at_backedge=True)
    require(report["status"] == "observed" and len(report["paths"]) == 40, "missing batch cases")
    kinds = None
    steps = 0
    for raw in report["paths"]:
        e = raw["events"]
        # Local destruction leaves the statement and value cursors untouched.
        p = Path(raw)
        p.events = [(i, e) for i, e in p.events if e[0] != "drop"]
        _, call = p.next()
        require(call[:4] == ("call", "bytes", PUT, BUF) and call[4][:3] == ("cast", "isize as u8", "u8")
                and call[4][3][:2] == ("tag", at(THIS, ".batch_type")), "wrong batch kind")
        tags = call[4][3][2]
        require(tags == ((0, "Logged"), (1, "Unlogged"), (2, "Counter")), "unknown batch kinds")
        kinds = dict((kind, tag) for tag, kind in tags)

        def statements():
            return ref(p.call("core", DEREF, ref(THIS, ".statements")), "*")

        length = p.call("core", SLICE + "len", statements())
        narrow = p.core("convert::TryInto::try_into", length)
        size = p.propagate(p.core("result::Result::<T, E>::map_err", narrow, e[4][4]))
        if size is None:
            continue
        write(p, "short", size)
        values = p.call("scylla_cql", "serialize::raw_batch::RawBatchValues::batch_values_iter", ref(THIS, ".values"))
        items = p.call("core", SLICE + "iter", statements())
        pairs = p.core("iter::Iterator::enumerate", items)
        cursor = p.core("iter::IntoIterator::into_iter", pairs)
        current = p.core("iter::Iterator::next", ("mut", cursor))
        if p.branch(current, "Some", "None") == "Some":
            stmt = p.core("convert::From::from", ref(current, "Some", 0, 1, "*"))
            written = p.call("scylla_cql", ITEM, ref(stmt), BUF)
            if p.propagate(p.core("result::Result::<T, E>::map_err", written, e[17][4])) is None:
                continue
            pos = p.call("alloc", "std::vec::Vec::<T, A>::len", ref(B, "*"))
            p.call("alloc", "std::vec::Vec::<T, A>::extend_from_slice", BUF, e[22][4])
            row = p.call("scylla_cql_core", WRITER + "new", BUF)
            encoded = p.call("scylla_cql", ITER + "serialize_next", ("mut", values), ("mut", row))
            value = p.propagate(p.core("option::Option::<T>::ok_or_else", encoded, e[25][4]))
            if value is None or p.propagate(p.core("result::Result::<T, E>::map_err", value, e[28][4])) is None:
                continue
            n = p.call("scylla_cql_core", WRITER + "value_count", ref(row))
            short = p.core("convert::TryInto::try_into", n)
            if p.branch(short, "Ok", "Err") == "Err":
                require(e[-1][1][2] == "Err" and e[-1][1][3][-1][2] == "TooManyValues", "narrowed value count")
                continue
            end = ("AddWithOverflow", pos, ("usize", 2))
            require(p.next()[1] == ("assert", at(end, 1), False), "missing count range check")
            slot = p.core("ops::IndexMut::index_mut", BUF, ("construct", "std::ops::Range", "Range", pos, at(end, 0)))
            data = p.call("core", "core::num::<impl u16>::to_be_bytes", at(short, "Ok", 0))
            p.call("core", SLICE + "copy_from_slice", ("mut", at(slot, "*")),
                   ("cast", "PointerCoercion(Unsize, Implicit)", "&[u8]", ref(data)))
            p.finish(("assert", at(("AddWithOverflow", ("usize", 0), ("usize", 1)), 1), False))
            require(not raw["returned"], "batch stopped after first entry")
            steps += 1
            continue
        extra = p.call("scylla_cql", ITER + "skip_next", ("mut", values))
        if (p.branch(p.core("option::Option::<T>::is_some", ref(extra)), True, False)
                or p.branch(("Ne", ("usize", 0), p.call("core", SLICE + "len", statements())), True, False)):
            require(e[-1][1][2] == "Err", "accepted different statement and value counts")
            continue
        write(p, "consistency", at(THIS, ".consistency"))
        serial, time, hint = (at(THIS, field) for field in (".serial_consistency", ".timestamp", ".routing_hint"))
        mask = serial_flags(p, ("u8", 0), 16, serial)
        p.call("bytes", PUT, BUF, serial_flags(p, mask, 32, time))
        optional(p, serial, "serial_consistency")
        optional(p, time, "long")
        if p.branch(hint, "Some", "None") == "Some":
            write(p, "short", at(hint, "Some", 0, ".routing_statement_index"))
            p.call("bytes", PUT, BUF, at(hint, "Some", 0, ".tablet_version_block"))
        p.finish(SUCCESS)
    require(steps == 1, "missing batch induction step")
    return kinds
