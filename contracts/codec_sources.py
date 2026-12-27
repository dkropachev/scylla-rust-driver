"""Independent source obligations for the driver CQL codec normal forms.

Bind compiler trait identities, including expansion provenance and nested
closures, to the built-in type matrix. Separately check the Rust operations
and guards that select the representation. These checks do not establish
arbitrary MIR equivalence or apply to downstream implementations.
"""

from collections import Counter
from pathlib import Path
import re


ROOT = Path(__file__).resolve().parents[1]
CORE = ROOT / "scylla-cql-core/src"
FILES = ("serialize/value", "deserialize/value", "serialize/writers",
         "deserialize/frame_slice", "frame/types", "frame/response/result", "value")
TRAITS = {
    "scylla_cql_core::serialize::value::SerializeValue::serialize": "serialize",
    "scylla_cql_core::deserialize::value::DeserializeValue::deserialize": "deserialize",
    "scylla_cql_core::deserialize::value::DeserializeValue::type_check": "type_check",
}

# Native tag, compiler self type, width or variable representation.
# String and str check both Text and Ascii. CQL type, Rust width and
# Cassandra's fixed stride for a vector are independent properties.
NATIVE = {
    "TinyInt": ("i8", 1), "SmallInt": ("i16", 2), "Int": ("i32", 4), "BigInt": ("i64", 8),
    "Float": ("f32", 4), "Double": ("f64", 8), "Counter": ("value::Counter", 8),
    "Date": ("value::CqlDate", 4), "Time": ("value::CqlTime", 8),
    "Timestamp": ("value::CqlTimestamp", 8), "Boolean": ("bool", 1),
    "Uuid": ("uuid::Uuid", 16), "Timeuuid": ("value::CqlTimeuuid", 16),
    "Inet": ("std::net::IpAddr", "4|16"), "Duration": ("value::CqlDuration", "3 VInts"),
    "Varint": ("value::CqlVarint", "signed"), "Decimal": ("value::CqlDecimal", "scale+signed"),
    "Ascii": ("std::string::String", "ascii"), "Text": ("std::string::String", "utf8"),
    "Blob": ("std::vec::Vec<u8>", "octets"),
}
STRIDE = {"Boolean", "Int", "Float", "Double", "BigInt", "Timestamp", "Timeuuid", "Uuid"}
FIXED = {"i8", "i16", "i32", "i64", "f32", "f64"}
FEATURES = {
    "bigdecimal-04": {"bigdecimal::BigDecimal": "Decimal"},
    "num-bigint-03": {"num_bigint::BigInt": "Varint"},
    "num-bigint-04": {"num_bigint::BigInt": "Varint"},
    "time-03": {"time::Date": "Date", "time::Time": "Time", "time::OffsetDateTime": "Timestamp"},
    "chrono-04": {"chrono::NaiveDate": "Date", "chrono::NaiveTime": "Time",
                  "chrono::DateTime<chrono::Utc>": "Timestamp"},
}


def matrix(features):
    """Yield one expected role per method. Preserve duplicate crate versions."""
    def methods(name, family, encode, decode, check="type_check", feature=None):
        if encode is not None:
            yield ("serialize", name, feature), (family, encode)
        if decode is not None:
            yield ("deserialize", name, feature), (family, decode)
            yield ("type_check", name, feature), (family, check)

    def primitive(name, tag, feature=None, *, writing=True, reading=True):
        enc, dec = "set_value", "ensure_not_null_slice"
        if tag in ("Uuid", "Timeuuid"):
            enc += " as_bytes"
            dec += " ensure_exact_length from_be_bytes from_u128"
        elif tag == "Boolean":
            dec += " ensure_exact_length"
        elif tag == "Inet":
            enc += " octets"
            dec += " try_from"
        elif tag == "Duration":
            enc += " vint_encode"
            dec += " vint_decode try_from"
        elif tag == "Decimal":
            enc = "into_value_builder append_bytes to_be_bytes finish"
            dec = "get_unscaled_and_scale_from_decimal_column"
            if feature:
                enc += " to_signed_bytes_be try_into"
                dec += " from_signed_bytes_be"
            else:
                enc += " as_signed_be_bytes_slice_and_exponent"
                dec += " from_signed_be_bytes_slice_and_exponent"
        elif tag == "Varint":
            enc += " to_signed_bytes_be" if feature else " as_signed_bytes_be_slice"
            dec += " ensure_not_empty " + ("from_signed_bytes_be" if feature else "from_signed_bytes_be_slice")
        elif tag == "Blob":
            if name == "bytes::Bytes":
                dec = "ensure_not_null_owned"
        elif tag == "Ascii|Text":
            enc += " as_bytes"
            dec += " check_ascii from_utf8"
        else:
            enc = "serialize" if feature else "set_value to_be_bytes"
            dec = {"Time": "get_nanos_from_time_column", "Timestamp": "get_millis_from_timestamp_column",
                   "Date": "get_days_since_epoch_from_date_column" if feature else "ensure_exact_length from_be_bytes"
                   }.get(tag, "ensure_exact_length from_be_bytes")
        yield from methods(name, tag, (enc + " mk_typck_err") if writing else None,
                           dec if reading else None, "mk_typck_err", feature)

    for tag, (name, _) in NATIVE.items():
        if tag != "Ascii":
            yield from primitive(name, "Ascii|Text" if tag == "Text" else tag)
    for tag in ("Decimal", "Varint"):
        for life in ("'_", "'b"):
            yield from primitive(f"value::Cql{tag}Borrowed<{life}>", tag, writing=life == "'_", reading=life == "'b")
    yield from primitive("bytes::Bytes", "Blob")
    for name in ("&[u8]", "[u8; N]"):
        yield from primitive(name, "Blob", reading=False)
    yield from primitive("&'a [u8]", "Blob", writing=False)
    yield from primitive("str", "Ascii|Text", reading=False)
    yield from primitive("&'a str", "Ascii|Text", writing=False)
    for feature, types in FEATURES.items():
        if feature in features:
            for name, tag in types.items():
                yield from primitive(name, tag, feature)

    for version, kind in (("secrecy-08", "Secret"), ("secrecy-10", "SecretBox")):
        if version in features:
            yield from methods(f"secrecy::{kind}<V>", "secret", "serialize expose_secret", None)
            yield from methods(f"secrecy::{kind}<T>", "secret", None, "deserialize")
    if "secrecy-10" in features:
        for name in ("str", "[S]"):
            yield from methods(f"secrecy::SecretBox<{name}>", "secret", None, "deserialize")
    for name in ("std::boxed::Box", "std::sync::Arc"):
        yield from methods(f"{name}<T>", "delegate", "serialize", "deserialize")
        yield from methods(f"{name}<str>", "delegate", None, "deserialize")
    yield from methods("&T", "delegate", "serialize", None)
    yield from methods("std::borrow::Cow<'_, T>", "delegate", "serialize", None)
    yield from methods("std::borrow::Cow<'frame, T>", "delegate", None, "deserialize")
    yield from methods("std::option::Option<T>", "optional", "serialize set_null", "deserialize transpose")
    yield from methods("value::Unset", "unset", "set_unset", None)
    yield from methods("value::MaybeUnset<V>", "unset", "serialize set_unset", None)
    yield from methods("value::MaybeEmpty<T>", "empty", "supports_special_empty_value serialize set_value",
                       "ensure_not_null_slice is_empty deserialize")
    yield from methods("value::CqlValue", "dynamic", "serialize_cql_value",
                       "deserialize read_cql_bytes collect_exact_vec into_vec", "")
    for name in ("[T]", "std::vec::Vec<T>"):
        yield from methods(name, "list|set|vector", "iter serialize_sequence serialize_vector",
                           None if name == "[T]" else "deserialize")
    for kind, suffix in (("Hash", ", S"), ("BTree", "")):
        base = "std::collections::" + kind
        yield from methods(f"{base}Set<V{suffix}>", "set", "iter serialize_sequence", None)
        yield from methods(f"{base}Set<T{suffix}>", "set", None, "deserialize")
        yield from methods(f"{base}Map<K, V{suffix}>", "map", "iter serialize_mapping", "deserialize")
    for it, params, required in (("ListlikeIterator", ", T", "read_int_length"),
                                 ("MapIterator", ", K, V", "read_int_length"),
                                 ("VectorIterator", ", T", "type_size_for_vector ensure_not_null_frame_slice"),
                                 ("UdtIterator", "", "ensure_not_null_frame_slice"),
                                 ("FrameSliceWithMetadata", "", "")):
        yield from methods(f"deserialize::value::{it}<'frame, 'metadata{params}>", it, None, required,
                           "type_check" if params else "")
    yield from methods("std::option::Option<deserialize::frame_slice::FrameSlice<'frame>>", "raw", None, "", "")
    for arity in range(17):
        def fields(start):
            return "(" + ", ".join(f"T{i}" for i in range(start, start + arity)) + ("," if arity == 1 else "") + ")"
        if arity:
            yield from methods(fields(16 - arity), "tuple", "make_sub_writer serialize finish", None)
        reads = "ensure_tuple_type ensure_not_null_frame_slice" + (" read_cql_bytes deserialize" if arity else "")
        yield from methods(fields(0), "tuple", None, reads, "ensure_tuple_type")


def require(ok, description):
    if not ok:
        raise ValueError(f"CQL correspondence failure, {description}")


def sources():
    return {name: (CORE / (name + ".rs")).read_bytes() for name in FILES}


def compact(data):
    return re.sub(r"\s+", "", re.sub(r"//[^\n]*", "", data.decode()))


def calls(row, definitions):
    """A generated DeserializeValue calls a closure containing the actual conversion."""
    pending, visited, seen = [row], set(), set()
    while pending:
        item = pending.pop()
        for use in item["uses"]:
            target = use["target"]
            if use["kind"] == "nested-body" and target not in visited:
                visited.add(target)
                pending.append(definitions[target])
            if use["kind"] == "call":
                if target in definitions:
                    require(definitions[target]["name"] == use["detail"], use["detail"])
                seen.add(use["detail"].split("::")[-1])
    require(not (seen & {"to_le_bytes", "from_le_bytes", "to_ne_bytes", "from_ne_bytes"}), row["name"])
    return seen


def native_path(rust, family, feature, body, op):
    """Check value origins and conversion arguments inside the invocation.

    The compiler reports the enclosing macro call as a source range. For
    delegating adapters check both the source shape and the callee set.
    """
    if op == "type_check":
        return
    if op == "serialize":
        if rust in FIXED:
            require("writer.set_value(me.to_be_bytes().as_slice()).unwrap()})" in body, rust)
        elif family in ("Time", "Timestamp", "Date", "Counter") and not feature:
            require("writer.set_value(me.0.to_be_bytes().as_slice()).unwrap()})" in body, rust)
        elif family in ("Time", "Timestamp", "Date"):
            conversion = "cql_time" if rust == "chrono::NaiveTime" else "(*me).into()"
            require(f"<Cql{family}asSerializeValue>::serialize(&{conversion},typ,writer)?" in body, rust)
        elif family == "Varint":
            value = "me.to_signed_bytes_be().as_slice()" if feature else "me.as_signed_bytes_be_slice()"
            require(f"writer.set_value({value})" in body, rust)
        elif family == "Decimal":
            digits = "&value.to_signed_bytes_be()" if feature else "bytes"
            ordered(body, "writer.into_value_builder()", "builder.append_bytes(&scale.to_be_bytes());",
                    f"builder.append_bytes({digits});", "builder.finish()")
        elif family in ("Uuid", "Timeuuid"):
            require("writer.set_value(me.as_bytes().as_ref()).unwrap()" in body, rust)
        elif family == "Ascii|Text":
            require("writer.set_value(me.as_bytes())" in body, rust)
        elif family == "Blob":
            payload = "me" if rust in ("&[u8]", "bytes::Bytes") else "me.as_ref()"
            require(f"writer.set_value({payload})" in body, rust)
        elif family == "Inet":
            for v in (4, 6):
                require(f"IpAddr::V{v}(ip)=>writer.set_value(&ip.octets()).unwrap()" in body, rust)
        return
    if rust in FIXED:
        require(body == f"impl_fixed_numeric_type!({rust},{family})", rust)
    elif family in ("Counter", "Boolean", "Uuid", "Timeuuid") or family == "Date" and not feature:
        size = NATIVE[family][1]
        ordered(body, "ensure_not_null_slice::<Self>(typ,v)?;", f"ensure_exact_length::<Self,{size}>(typ,val)?;")
        if family != "Boolean":
            kind = {"Date": "u32", "Counter": "i64"}.get(family, "u128")
            require(f"{kind}::from_be_bytes(*arr)" in body, rust)
    elif family == "Varint":
        ordered(body, "ensure_not_null_slice::<Self>(typ,v)?;", "ensure_not_empty::<Self>(typ,val)?;",
                "from_signed_bytes_be(val)" if feature else "from_signed_bytes_be_slice(val)")
    elif family == "Decimal":
        ordered(body, "let(unscaled,scale)=get_unscaled_and_scale_from_decimal_column::<Self>(typ,v)?;",
                "from_signed_bytes_be(unscaled)" if feature else "from_signed_be_bytes_slice_and_exponent(unscaled,scale,)")
    elif family == "Ascii|Text":
        ordered(body, "ensure_not_null_slice::<Self>(typ,v)?;", "check_ascii::<",
                ">(typ,val)?;", "std::str::from_utf8(val).map_err(", "InvalidUtf8(err)")
    elif family == "Inet":
        ordered(body, "ensure_not_null_slice::<Self>(typ,v)?;", "<[u8;4]>::try_from(val)", "IpAddr::from(ipv4)",
                "<[u8;16]>::try_from(val)", "IpAddr::from(ipv6)", "BadInetLength{got:val.len()}")
    elif family == "Blob":
        result = "val.to_vec()" if rust == "std::vec::Vec<u8>" else "val"
        require(f"(typ,v)?;Ok({result})" in body, rust)


def compiler(profile, files):
    definitions = profile["definitions"]
    unit, = [key for key, row in profile["invocations"].items() if row["crate_name"] == "scylla_cql_core"]
    features = profile["invocations"][unit]["features"]
    targets = {key: TRAITS[row["name"]] for key, row in definitions.items() if row["name"] in TRAITS}
    require(Counter(targets.values()) == Counter(TRAITS.values()), "missing trait method")
    expected = dict(matrix(features))
    bound = {}
    for key, row in definitions.items():
        if row["implements"] not in targets:
            continue
        op = targets[row["implements"]]
        name = row["name"]
        require(name.endswith("::" + op) and row["unit"] == unit, name)
        if name.startswith("scylla_cql_core::<"):
            rust = name.removeprefix("scylla_cql_core::<").split(" as ")[0]
        else:
            rust = name.split(" for ")[-1].removesuffix(">::" + op)
        macros = row["expansion"]
        span = macros[-1]["call"] if macros else row["source"]
        a, b = span["begin"], span["end"]
        file = a["file"].removeprefix("scylla-cql-core/src/").removesuffix(".rs")
        body = compact(files[file][a["offset"]:b["offset"]])
        feature = None
        if rust == "num_bigint::BigInt":
            origin = body
            if op == "serialize":
                origin = compact(files[file][:a["offset"]]).rsplit("implSerializeValuefor", 1)[-1]
            feature, = [f"num-bigint-{v}" for v in ("03", "04") if f"num_bigint_{v}::" in origin]
        else:
            for f, types in FEATURES.items():
                if rust in types:
                    feature = f
        role = op, rust, feature
        require(role in expected, f"unexpected or repeated method {role}")
        family, required = expected.pop(role)
        seen = calls(row, definitions)
        require(set(required.split()) <= seen, f"{role} missing {set(required.split()) - seen}")
        if family in NATIVE or family == "Ascii|Text":
            require(macros and all(m["macro"] for m in macros), f"missing expansion {role}")
            if op == "serialize":
                require(f"exact_type_check!(typ,{family.replace('|',',')});" in body, role)
            elif family == "Ascii|Text":
                require(body.startswith("impl_string_type!("), role)
            else:
                require(body.split(",", 2)[1].rstrip(");") == family, role)
            native_path(rust, family, feature, body, op)
        if family == "tuple":
            require(any(m["kind"] == 'Macro(Bang, "impl_tuple")' for m in macros), role)
        bound[key] = {"method": name, "role": role, "family": family, "calls": sorted(seen),
                      "expansions": [m["macro"] for m in macros]}
    require(not expected, f"missing methods {list(expected)}")
    return {"id": profile["id"], "unit": unit, "features": features, "methods": bound}


def ordered(source, *parts):
    for part in parts:
        _, found, source = source.partition(part)
        require(found, f"missing or reordered operation {part}")


def body(source, anchor):
    """Select exactly one balanced Rust block. Never borrow a later method's guard."""
    require(source.count(anchor) == 1, f"ambiguous block {anchor}")
    start = source.index("{", source.index(anchor))
    level = 0
    for token in re.finditer(r'"(?:[^"\\]|\\.)*"|[{}]', source[start:]):
        if token.group() == "{":
            level += 1
        elif token.group() == "}":
            level -= 1
            if level == 0:
                return source[start:start + token.end()]
    raise ValueError(f"CQL correspondence failure, unterminated block {anchor}")


def macros(encode, decode):
    for code in (encode, decode):
        ordered(body(code, "macro_rules!exact_type_check"), "match$typ{$(ColumnType::Native(NativeType::$cql))|*=>{},",
                "_=>returnErr(mk_typck_err::<Self>(", "BuiltinTypeCheckErrorKind::MismatchedType")
    ordered(body(encode, "macro_rules!impl_serialize_via_writer"),
            "let$writer=writer;let$typ=typ;let$me=self;letproof=$e;Ok(proof)")
    ordered(body(decode, "macro_rules!impl_strict_type"), "exact_type_check!(typ,$($cql),*);Ok(())", "$conv(typ,v)")
    ordered(body(decode, "macro_rules!impl_fixed_numeric_type"), "constSIZE:usize=std::mem::size_of::<$t>();",
            "letval=ensure_not_null_slice::<Self>(typ,v)?;letarr=ensure_exact_length::<Self,SIZE>(typ,val)?;",
            "Ok(<$t>::from_be_bytes(*arr))")
    ordered(body(decode, "macro_rules!impl_string_type"), "[Ascii|Text]")
    ordered(body(encode, "macro_rules!impl_tuple{"), "[$($tidents),*,..]=>",
            "<$typsasSerializeValue>::serialize($fidents,$tidents,builder.make_sub_writer())")
    ordered(body(decode, "macro_rules!impl_tuple{"), "letcql_bytes=ifv.is_empty(){None}else{v.read_cql_bytes()",
            "<$Ti>::deserialize($idf,cql_bytes)")


def primitive_helpers(decode):
    ordered(body(decode, "fnget_unscaled_and_scale_from_decimal_column"), "ensure_not_empty::<T>(typ,val)?",
            "types::read_int(&mutval)", "ifval.is_empty()", "EmptyDecimalUnscaledValue", "Ok((val,scale))")
    ordered(body(decode, "fncheck_ascii"), "ColumnType::Native(NativeType::Ascii))&&!s.is_ascii()", "ExpectedAscii")
    ordered(body(decode, "fnget_days_since_epoch_from_date_column"), "ensure_exact_length::<T,4>(typ,val)?;",
            "letdays=u32::from_be_bytes(*arr);letdays_since_epoch=daysasi64-(1i64<<31);Ok(days_since_epoch)")
    ordered(body(decode, "fnget_nanos_from_time_column"), "ensure_exact_length::<T,8>(typ,val)?;",
            "letnanoseconds=i64::from_be_bytes(*arr);if!(0..=86399999999999).contains(&nanoseconds)",
            "ValueOverflow", "Ok(nanoseconds)")
    ordered(body(decode, "fnget_millis_from_timestamp_column"), "ensure_exact_length::<T,8>(typ,val)?;",
            "letmillis=i64::from_be_bytes(*arr);Ok(millis)")
    ordered(body(decode, "fnensure_not_null_frame_slice"), "v.ok_or_else(", "ExpectedNonNull")
    ordered(body(decode, "fnensure_not_empty"), "ifv.is_empty()", "ExpectedNonEmpty", "Ok(v)")
    ordered(body(decode, "fnensure_exact_length"), "v.try_into().map_err(", "ByteLengthMismatch{expected:SIZE,got:v.len()")
    ordered(body(decode, "impl_strict_type!(bool,"), "Ok(arr[0]!=0x00)")
    ordered(body(decode, "impl_strict_type!(CqlDuration,"), "letmonths_i64=types::vint_decode", "i32::try_from(months_i64)",
            "letdays_i64=types::vint_decode", "i32::try_from(days_i64)", "letnanoseconds=types::vint_decode",
            "Ok(CqlDuration{months,days,nanoseconds,})")
    ordered(body(decode, "impl_strict_type!(time_03::OffsetDateTime,"),
            "from_unix_timestamp_nanos(millisasi128*1_000_000)")


def dynamic_decoder(decode, result):
    implementation = body(decode, "DeserializeValue<'frame,'metadata>forCqlValue{")
    dynamic = body(implementation, "fndeserialize(")
    ordered(dynamic, "ifframe_slice.as_slice().is_empty()", "Native(Ascii)|Native(Blob)|Native(Text)=>{}",
            "_=>returnOk(CqlValue::Empty)", "letv=Some(frame_slice);")
    dynamic = dynamic.partition("letv=Some(frame_slice);")[2]
    vector_size = body(body(result, "implNativeType{"), "fntype_size_for_vector(")
    ordered(body(result, "fnsupports_special_empty_value("),
            "ColumnType::Native(NativeType::Counter)|ColumnType::Native(NativeType::Duration)|"
            "ColumnType::Collection{..}|ColumnType::UserDefinedType{..}=>false,_=>true,")
    ordered(result, "ColumnType::Vector{typ,dimensions}=>typ.type_size_for_vector()"
            ".map(|size|size*usize::from(*dimensions))")
    # Each arm has to pass the exact decoded operand to the corresponding
    # enum constructor. Check the receiver too, including UUID and Counter.
    for tag, (rust, width) in NATIVE.items():
        stride = f"Some({width})" if tag in STRIDE else "None"
        ordered(vector_size, f"NativeType::{tag}=>{stride},")
        receiver = {"Blob": "Vec::<u8>", "Counter": "crate::value::Counter", "Uuid": "uuid::Uuid"}.get(
            tag, rust.split("::")[-1])
        arm = body(dynamic, f"Native({tag})=>")
        pattern = (r"\{let([a-z_]+)=" + re.escape(receiver) +
                   r"::deserialize\(typ,v\)\?;CqlValue::" + tag + r"\(\1\)\}")
        require(re.fullmatch(pattern, arm), f"dynamic return operand {tag}")
    require(set(re.findall(r"Native\((\w+)\)=>", dynamic)) == set(NATIVE), "native dispatch")


def framing(writers, frame, types):
    for method, sentinel in (("set_null", -1), ("set_unset", -2)):
        ordered(body(writers, "fn" + method + "("), f"extend_from_slice(&({sentinel}i32).to_be_bytes())")
    ordered(body(writers, "fnset_value("), "letvalue_len:i32=contents.len().try_into()",
            "SizePrefix::Int=>self.buf.extend_from_slice(&value_len.to_be_bytes())",
            "SizePrefix::UnsignedVint=>unsigned_vint_encode(contents.len()asu64,self.buf)",
            "SizePrefix::Omitted=>{}}self.buf.extend_from_slice(contents);")
    ordered(body(writers, "fnnew(buf:&'bufmutVec<u8>,size_prefix:SizePrefix)"),
            "SizePrefix::Int=>buf.extend_from_slice(&(-3i32).to_be_bytes())",
            "SizePrefix::UnsignedVint=>buf.extend_from_slice(&[0])")
    ordered(body(writers, "fnfinish("), "self.buf.len()-self.starting_pos-4",
            "self.buf[self.starting_pos..self.starting_pos+4].copy_from_slice(&value_len.to_be_bytes())")
    ordered(body(writers, "fnwrite_vint_size("), "buf.copy_within(contents_start..contents_end,contents_start+rest.len());",
            "buf[contents_start..contents_start+rest.len()].copy_from_slice(rest);")
    ordered(body(types, "fnread_bytes_opt"), "letlen=read_int(buf)?;iflen<0{returnOk(None);}",
            "letlen=lenasusize;letv=Some(read_raw_bytes(len,buf)?);Ok(v)")
    for method, read in (("read_cql_bytes", "read_bytes_opt(&mutslice)"),
                         ("read_exact_bytes", "read_raw_bytes(count,&mutslice)")):
        ordered(body(frame, "fn" + method + "("), "{letmutslice=self.frame_subslice;letcql_bytes=types::" + read +
                "?;self.frame_subslice=slice;Ok(", "frame_subslice:" + ("slice" if method == "read_cql_bytes" else "cql_bytes") +
                ",original_frame:self.original_frame,")


def writer_rules(encode):
    ordered(body(encode, "implSerializeValueforbool{"), "writer.set_value(&[*measu8])")
    ordered(body(encode, "SerializeValueforOption<T>{"), "None=>Ok(writer.set_null())")
    ordered(body(encode, "implSerializeValueforCqlDuration{"), "vint_encode(me.monthsasi64,&mutunused);",
            "vint_encode(me.daysasi64,&mutunused);", "vint_encode(me.nanoseconds,&mutunused);")
    ordered(body(encode, "SerializeValueforMaybeUnset<V>{"), "MaybeUnset::Unset=>Ok(writer.set_unset())")
    ordered(body(encode, "SerializeValueforMaybeEmpty<T>{"), "if!typ.supports_special_empty_value()",
            "MaybeEmpty::Empty=>Ok(writer.set_value(&[]).unwrap())")
    fields = body(encode, "impl<'a>UdtFieldValues<'a>{")
    ordered(body(fields, "fnnew("), "for(fname,_)infield_types", "in_order.next_if(|(name,_)|name==fname);",
            "ifin_order.peek().is_none()", "Self::InOrder(values.iter().peekable())",
            "Self::Indexed(values.iter().map(|(k,v)|(k.as_str(),v)).collect())")
    ordered(body(fields, "fntake("), "Self::InOrder(values)=>values.next_if(|(n,_)|n==name).map(|(_,v)|v)",
            "Self::Indexed(values)=>values.remove(name)")
    ordered(body(fields, "fnsmallest_leftover("), "Self::InOrder(_)=>None",
            "Self::Indexed(values)=>values.keys().min().copied()")
    ordered(body(encode, "fnserialize_udt<"), "for(fname,ftyp)infield_types", "field_values.take(fname)",
            "None=>writer.set_null()", "serialize_cql_value(v,ftyp,writer)", "field_values.smallest_leftover()")
    ordered(body(encode, "fnserialize_tuple_like<"), "field_values.zip(field_types).enumerate()", "None=>sub.set_null()",
            "serialize_cql_value(el,el_typ,sub)")
    ordered(body(encode, "fnserialize_sequence<"), "builder.append_bytes(&element_count.to_be_bytes());foreliniter{",
            "T::serialize(el,elt,builder.make_sub_writer())")
    ordered(body(encode, "fnserialize_next_constant_length_elem<"), "builder.make_sub_writer_without_size()")
    ordered(body(encode, "fnserialize_next_variable_length_elem<"), "builder.make_sub_writer_with_vint_size()")
    ordered(body(encode, "fnserialize_vector<"), "iflen!=dimensionsasusize")
    ordered(body(encode, "fnserialize_mapping<"), "builder.append_bytes(&element_count.to_be_bytes());for(k,v)initer{",
            "K::serialize(k,ktyp,builder.make_sub_writer())", "V::serialize(v,vtyp,builder.make_sub_writer())")


def iterator_rules(decode):
    ordered(body(decode, "fninto_vec("), "self.element_length.filter(|&len|len>0)",
            "returncollect_exact_vec(self);", "letbulk=(self.slice.as_slice().len()/element_length).min(self.remaining);",
            "self.slice.split_at(bulk*element_length)", "self.slice=rest;self.remaining-=bulk;",
            "forrawinrun.chunks_exact(element_length)", "T::deserialize(self.element_type,Some(raw))",
            "collected.push(elem);", "foreleminself{collected.push(elem?);}", "Ok(collected)")
    ordered(body(decode, "fnnext_constant_length_elem("), "self.slice.read_exact_bytes(element_length)")
    ordered(body(decode, "fnnext_variable_length_elem("), "types::unsigned_vint_decode(self.slice.as_slice_mut())",
            "self.slice.read_exact_bytes(size)")
    ordered(body(decode, "fncollect_exact_vec<"), "foriteminiter{collected.push(item?);}")
    for name, ops in {
        "UdtIterator": ("let(head,fields)=self.remaining_fields.split_first()?;", "self.remaining_fields=fields;",
                        "letraw_res=matchself.raw_iter.next()", "Some(Ok(raw))=>Ok(Some(raw))",
                        "Some(Err(err))=>Err(mk_deser_err", "RawCqlBytesReadError(err)",
                        "None=>Ok(None)", "Some((head,raw_res))"),
        "MapIterator": ("letraw_k_result=self.raw_iter.next();letraw_v_result=self.raw_iter.next();",
                        "letraw_k=matchraw_k_result", "RawCqlBytesReadError(err)",
                        "letraw_v=matchraw_v_result", "RawCqlBytesReadError(err)",
                        "K::deserialize(self.k_typ,raw_k)", "KeyDeserializationFailed(err)",
                        "V::deserialize(self.v_typ,raw_v)", "ValueDeserializationFailed(err)", "Ok((k,v))"),
        "ListlikeIterator": ("self.raw_iter.next()?", "raw.and_then(", "T::deserialize(self.elem_typ,raw)"),
        "FixedLengthBytesSequenceIterator": ("self.remaining=self.remaining.checked_sub(1)?;Some(self.slice.read_cql_bytes())",),
    }.items():
        selected = body(decode, ">Iteratorfor" + name + "<")
        ordered(body(selected, "fnnext("), *ops)


def calendar(values):
    ordered(body(values, "implFrom<chrono_04::NaiveDate>forCqlDate{"),
            "((1<<31)+value.signed_duration_since(unix_epoch).num_days())asu32")
    ordered(body(values, "implFrom<chrono_04::DateTime<chrono_04::Utc>>forCqlTimestamp{"), "Self(value.timestamp_millis())")
    ordered(body(values, "implTryFrom<chrono_04::NaiveTime>forCqlTime{"),
            "ifvalue.nanosecond()>=1_000_000_000{returnErr(ValueOverflow);}")
    ordered(body(values, "implTryInto<chrono_04::NaiveTime>forCqlTime{"),
            "self.0/1_000_000_000", "self.0%1_000_000_000")
    ordered(body(values, "implFrom<time_03::Date>forCqlDate{"),
            "(1<<31)-time_03::OffsetDateTime::UNIX_EPOCH.date().to_julian_day()asi64",
            "value.to_julian_day()asi64+JULIAN_DAY_OFFSET")
    ordered(body(values, "implFrom<time_03::OffsetDateTime>forCqlTimestamp{"),
            "Self(value.unix_timestamp()*1000+value.millisecond()asi64)")
    ordered(body(values, "implFrom<time_03::Time>forCqlTime{"),
            "(hasi64*3600+masi64*60+sasi64)*1_000_000_000+nasi64")
    ordered(body(values, "implTryInto<time_03::Time>forCqlTime{"),
            "leth=self.0/3_600_000_000_000;letm=self.0/60_000_000_000%60;",
            "lets=self.0/1_000_000_000%60;letn=self.0%1_000_000_000;")


def operations(files):
    encode, decode, writers, frame, types, result, values = (compact(files[k]) for k in FILES)
    macros(encode, decode)
    primitive_helpers(decode)
    dynamic_decoder(decode, result)
    framing(writers, frame, types)
    writer_rules(encode)
    iterator_rules(decode)
    calendar(values)
