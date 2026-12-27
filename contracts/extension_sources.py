"""Structural correspondence for the reviewed consumer, separate from AnTT."""

from collections import Counter
import hashlib
import json
from pathlib import Path
import re


HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
TRAITS = {
    "AuthenticatorSession": "evaluate_challenge success",
    "AuthenticatorProvider": "start_authentication_session",
    "SessionBuilderKind": "",
    "SessionBuilderKindSupportsKnownNodes": "",
    "SessionBuilderKindSupportsAddressTranslation": "",
    "SessionBuilderKindSupportsTls": "",
    "HistoryListener": "log_request_start log_request_success log_request_error log_new_speculative_fiber "
                       "log_attempt_start log_attempt_success log_attempt_error",
    "AddressTranslator": "translate_address",
    "HostFilter": "accept as_any",
    "HostListener": "on_event",
    "LoadBalancingPolicy": "pick fallback on_request_success on_request_failure name as_any",
    "ReconnectPolicySession": "get_delay on_successful_fill on_fill_error",
    "ReconnectPolicy": "new_session as_any reported_name",
    "RetryPolicy": "new_session as_any reported_name",
    "RetrySession": "decide_should_retry reset",
    "SpeculativeExecutionPolicy": "max_retry_count retry_interval as_any reported_name",
    "TimestampGenerator": "next_timestamp",
    "Partitioner": "build_hasher hash_one",
    "PartitionerHasher": "write finish",
    "SerializableRequest": "serialize serialized_size_hint to_bytes",
    "DeserializableRequest": "deserialize",
    "RawBatchValues": "batch_values_iter",
    "RawBatchValuesIterator": "serialize_next is_empty_next skip_next count",
    "SerializeRowByName": "partial",
    "PartialSerializeRowByName": "serialize_field check_missing",
    "SerializeRowInOrder": "serialize_in_order",
    "DeserializeRow": "type_check deserialize",
    "DeserializeValue": "type_check deserialize",
    "BatchValues": "batch_values_iter",
    "BatchValuesIterator": "serialize_next is_empty_next skip_next count",
    "SerializeRow": "serialize is_empty",
    "SerializeValue": "serialize",
    "Emptiable": "",
}
DERIVES = ("SerializeRow", "SerializeValue", "DeserializeRow", "DeserializeValue")
STRUCT = {"crate", "flavor", "skip_name_checks"}
FIELD = {"rename", "skip", "default_when_null"}


def require(condition, detail):
    if not condition:
        raise ValueError("extension correspondence: " + str(detail))


def digest(data):
    return hashlib.sha256(data.encode()).hexdigest()


def inventory():
    # Include gated declarations even when they have no default-profile MIR.
    found = {}
    for package in ("scylla", "scylla-cql", "scylla-cql-core"):
        for path in sorted((ROOT / package / "src").rglob("*.rs")):
            text = path.read_text()
            for match in re.finditer(r"(?m)^[ \t]*pub (?:unsafe )?trait (\w+)", text):
                trait = match[1]
                if trait == "Sealed" and path.name in ("partitioner.rs", "session_builder.rs"):
                    continue
                require(trait not in found and trait in TRAITS, trait)
                start = text.index("{", match.end())
                end = start + 1 if text[start + 1] == "}" else text.index("\n}", start) + 1
                body = text[match.start():end + 1]
                methods = re.findall(r"(?m)^\s*(?:async )?fn (\w+)", body)
                require(methods == TRAITS[trait].split(), (trait, methods))
                found[trait] = {"path": str(path.relative_to(ROOT)), "methods": methods, "sha256": digest(body)}
    require(found.keys() == TRAITS.keys(), "public trait inventory")
    macros = ROOT / "scylla-macros/src"
    actual = re.findall(r"(?m)^#\[proc_macro_derive\((\w+), attributes\(scylla\)\)\]$",
                        (macros / "lib.rs").read_text())
    require(Counter(actual) == Counter(DERIVES), "derive inventory")
    attrs = {}
    for name in DERIVES:
        role, kind = re.fullmatch(r"(Serialize|Deserialize)(Row|Value)", name).groups()
        text = (macros / role.lower() / (kind.lower() + ".rs")).read_text()
        blocks = re.findall(r"(?ms)^#\[darling\(attributes\(scylla\)\)\]\nstruct \w+ \{(.*?)^}", text)
        require(len(blocks) == 2, f"attribute parsers {name}")
        attrs[name] = {}
        for scope, block in zip(("struct", "field"), blocks):
            # 'ident' and 'ty' are syn fields passed through by FromField.
            fields = re.findall(r'(?m)(?:^    #\[darling\(rename = "(\w+)"\)\]\n)?^    (\w+):', block)
            names = [new or old for new, old in fields if old not in ("ident", "ty")]
            expected = set(STRUCT if scope == "struct" else FIELD)
            if kind == "Value":
                expected.add("forbid_excess_udt_fields" if scope == "struct" else "allow_missing")
            elif name == "SerializeRow" and scope == "field":
                expected.add("flatten")
            require(Counter(names) == Counter(expected), (name, scope, names))
            attrs[name][scope] = names
    return {"traits": found, "attributes": attrs}


# Declaration order, wire names and field types are the specification.
# Flat exposes the three nested fields followed by extra.
FIELDS = {
    "Record": (("key", "k", "T"), ("other", "other", "T"), ("details", "details", "Option<Details<T>>")),
    "Details": (("value", "v", "T"), ("revision", "revision", "i32")),
    "Ordered": (("first", "first", "i32"), ("second", "second", "i32")),
    "Position": (("first", "first", "i32"), ("second", "second", "i32")),
    "Empty": (),
    "Flat": (("extra", "extra", "i32"),),
}
SHAPE = {"Record": "row", "Details": "udt", "Empty": "blank", "Flat": "flat"}
# The explicit projections below do not interpret arbitrary Rust statements.
# Reject any change outside those projections too, including new side effects.
BODIES = {
    "Details.DeserializeValue": "f3de200e2136ce96319ef48c433ebb1936f7c36a658b9951d038aada54f04fc4",
    "Details.SerializeValue": "6aa5b8e92b31ddce10c1b4e66d72dc6f6419d712a6e43cd4a2e15457f3ec0c9d",
    "Empty.DeserializeRow": "c544d8a216144a4a7d9086b0330a7ec346a92476fdade29445cd295288d9ccd1",
    "Empty.SerializeRow": "5d1d0ff85fae4548f3e9f8eb0eec06dd9cedb450070bc824d8e8ee697c6100a8",
    "Flat.SerializeRow": "4c65b8f37681f8e631705466493736e363346311b76655ef43afefe1e3b2a284",
    "Ordered.DeserializeRow": "a71bede150e99c3afb3f10408673bca7cc8bed252b5078cc44938be8d97e4888",
    "Ordered.SerializeRow": "1931d57668888957849cf4b13b7dd34d434cdd7a7ef84517ebaa95615123401b",
    "Position.DeserializeValue": "363dca6073c89d361d8f7e04d29fcf33cb350918394a3e7dec30ee9a8eba5d09",
    "Position.SerializeValue": "049459a785470d4a0c7d9b89d9b46b569bef1e186334d6af58e97a39bc675796",
    "Record.DeserializeRow": "5b2c919b5897497517a094346c43192e504e5efd171f44bb967412047d13e7fe",
    "Record.SerializeRow": "682080b0ea578a429ce703e7c139e4e2be10965b9337c00f87cca844cfd67dea"
}


def compact(text):
    return re.sub(r"\s+", "", re.sub(r"(?m)^\s*//.*$", "", text))


def generated(text):
    result = {}
    for block in re.findall(r"(?ms)^impl.*?^}", text):
        if "_macro_internal::" not in block:
            continue
        header = block.split("{", 1)[0]
        trait = re.search(r"_macro_internal::(\w+)", header)[1]
        name = re.search(r"\bfor\s+(\w+)", header)[1]
        key = name + "." + trait
        require(key not in result, f"duplicate impl {key}")
        result[key] = block
    return result


def contains(text, *tokens):
    for token in tokens:
        require(token in text, "missing " + token)


def named_fields(name, writer, reader):
    fields = FIELDS[name]
    names = [key for _, key, _ in fields]
    positions = {field: i for i, (field, _, _) in enumerate(fields, 1)}
    result = {}
    write = {}
    if name == "Details":
        calls = re.findall(r'"(\w+)"=>\{\(\);letsub_builder=[^;]+;match<([\w<>]+)as@SerializeValue>'
                           r'::serialize\(&self\.(\w+),field_type,sub_builder\)', writer)
        contains(writer, "for(field_name,field_type)infield_types", "match::std::ops::Deref::deref(field_name)",
                 "UdtTypeCheckErrorKind::NotUdt", "UdtTypeCheckErrorKind::NoSuchFieldInUdt",
                 "if!visited_flag_value{return", "FieldSerializationFailed", "::finish(builder).map_err",
                 "SizeOverflow")
        require("if!visited_flag_revision{return" not in writer, "allow_missing")
    else:
        calls = re.findall(r'"(\w+)"=>\{@ser::row::serialize_column::<\w+(?:<T>)?,([\w<>]+)>'
                           r'\(self\.(\w+),spec,writer\)\?', writer)
        contains(writer, "ByName::<Self>::serialize", "FieldStatus::NotUsed",
                 "fnis_empty(&self)->bool{" + ("false" if fields else "true") + "}")
        if fields:
            contains(writer, "matchspec.name()", "NoColumnWithName", "self.__scylla_remaining_count-=1;")
    require([key for key, _, _ in calls] == names, f"{name} write arms")
    for (key, typ, origin), (field, _, expected) in zip(calls, fields):
        require(typ == expected and origin in positions, f"{name} writer type")
        if name == "Details":
            contains(writer, f"if!visited_flag_{field}{{visited_flag_{field}=true;remaining_count-=1;")
        else:
            contains(writer, f"{origin}:&self.{origin},", f"if!self.__visited_flag_{field}",
                     f"self.__visited_flag_{field}=true;")
        write[key] = positions[origin]
    if name == "Flat":
        contains(writer, "partial(&self.inner)", "serialize_field(&mutself.inner,spec,writer)?",
                 "FieldStatus::Done=>{if!self.__visited_flag_inner", "FieldStatus::NotDone=>{return",
                 "FieldStatus::NotUsed=>{}", "check_missing(self.inner)")
        return {"write": {"extra": 3 + write["extra"]}}
    result["write"] = write
    check, read = reader.split("fndeserialize(")
    visited = re.findall(r'"(\w+)"=>\{if!visited_(\w+)\{<([\w<>]+)as@DeserializeValue', check)
    assignments = re.findall(r'"(\w+)"=>\{if!f_\w+\.is_none\(\).*?;f_(\w+)=::std::option::Option::Some\(', read)
    destinations = {local: field for field, local in re.findall(r"(\w+):f_(\w+)\.unwrap_or_else", read)}
    require([key for key, _, _ in visited] == names and [key for key, _ in assignments] == names,
            f"{name} read arms")
    result["check"] = {key: positions[flag] for key, flag, _ in visited}
    require(set(destinations) == set(positions), f"{name} finalizers")
    result["read"] = {key: positions[destinations[local]] for key, local in assignments}
    for (key, flag, typ), (field, _, expected) in zip(visited, fields):
        require(typ == expected, f"{name} check type {field}")
        contains(check, f"visited_{flag}=true;")
        if field != "revision":
            contains(check, f'if!visited_{flag}{{missing_fields.push("{key}");')
        arg = "cql_field_typ,value" if name == "Details" else "col.spec.typ(),col.slice"
        contains(read, f"<{typ}as@DeserializeValue<'lifetime,'lifetime_>>::deserialize({arg}).map_err")
    if name == "Details":
        contains(check, "remaining_required_cql_fields:::std::primitive::usize=1;",
                 "FieldTypeCheckFailed", "DuplicatedField", "ExcessFieldInUdt", "ValuesMissingForUdtFields")
        contains(read, "UdtIterator", "value_res.map_err", "letvalue=value.flatten();",
                 "f_revision=::std::option::Option::Some(ifvalue.is_some()", "FieldDeserializationFailed",
                 "revision:f_revision.unwrap_or_else(||<i32as::std::default::Default>::default())")
    elif name == "Record":
        contains(check, "remaining_required_fields:::std::primitive::usize=3usize;", "matchspec.name()",
                 "ColumnTypeCheckFailed", "DuplicatedColumn", "ColumnWithUnknownName", "ValuesMissingForColumns")
        contains(read, "matchcol.spec.name()", "col.map_err(", "ColumnDeserializationFailed",
                 "scratch:<boolas::std::default::Default>::default()")
    else:
        contains(check, "ColumnWithUnknownName")
        contains(read, "Ok(Self{})")
    return result


def positional(name, writer, reader):
    check, read = reader.split("fndeserialize(")
    fields = [f[0] for f in FIELDS[name]]
    if name == "Ordered":
        positions = re.findall(r'NextColumnSerializer::serialize::<Self,i32,true>\(columns,"(\w+)",&self\.(\w+),writer\)\?', writer)
        require(positions == list(zip(fields, fields)), "ordered serialize")
        require(re.findall(r'iff_(\d+).name\(\)!="(\w+)"', check) == [("0", "first"), ("1", "second")],
                "ordered names")
        contains(check, "matchspecs{[f_0,f_1]", "WrongColumnCount", "ColumnNameMismatch",
                 "type_check(f_0.typ())", "type_check(f_1.typ())")
        contains(read, "deserialize(col.spec.typ(),col.slice)", "::option::Option<i32>as@DeserializeValue",
                 "unwrap_or_else(||<i32as::std::default::Default>::default())")
    else:
        require(re.findall(r"::serialize\(&self\.(\w+),typ,sub_builder\)", writer) == fields, "position writes")
        require(writer.count("iftrue{::std::iter::Iterator::next(&mutfield_iter)") == 2, "skip names")
        contains(check, "iffields.len()<2", "FieldTypeCheckFailed")
        require(check.count("type_check(cql_field_typ)") == 2, "position types")
        require(read.count("deserialize(cql_field_typ,value)") == 2, "position decode")
    actual = re.findall(r"(\w+):\{let(?:col|maybe_next_cql_field)=", read)
    require(actual == fields, "ordered read")
    return [fields.index(field) + 1 for field in actual]


def projections(text):
    blocks = generated(text)
    require(blocks.keys() == BODIES.keys(), "generated impl set")
    results = {}
    for name in FIELDS:
        kind = "Value" if name in ("Position", "Details") else "Row"

        def body(prefix):
            key = f"{name}.{prefix}{kind}"
            value = compact(blocks[key])
            return re.sub(r"(?:::)?scylla::_macro_internal::", "@", value)

        writer = body("Serialize")
        reader = body("Deserialize") if name != "Flat" else None
        if name in SHAPE:
            mapping = named_fields(name, writer, reader)
            if name == "Flat":
                mapping["write"].update(results["Record"]["write"])
            expected = {key: i for i, (_, key, _) in enumerate(FIELDS[name], 1)}
            if name == "Flat":
                expected = {**results["Record"]["write"], "extra": 4}
            require(all(arm == expected for arm in mapping.values()), f"{name} field positions")
            results[name] = mapping
        else:
            results[name] = positional(name, writer, reader)
    for key, block in blocks.items():
        require(digest(block) == BODIES[key], f"unreviewed expansion {key}")
    return results


OPEN = {
    "provider": "caller of delegated, for every dynamic RetrySession",
    "requires": "truthful RequestInfo, fresh independent one-bit session and no reset during an attempt sequence",
    "ensures": "RetrySameTarget(None) iff idempotent and unspent, spending the bit, otherwise DontRetry",
    "effects": "normal return, no reentry, mutate only that session, reset restores one credit",
}
TYPES = ("i32", "std::string::String")
METHODS = {
    "Record": "serialize is_empty partial serialize_field check_missing type_check deserialize",
    "Details": "serialize type_check deserialize",
    "Flat": "serialize is_empty partial serialize_field check_missing",
    "Empty": "serialize is_empty partial serialize_field check_missing type_check deserialize",
    "Ordered": "serialize is_empty serialize_in_order type_check deserialize",
    "Position": "serialize type_check deserialize",
    "Once": "new_session decide_should_retry reset",
}


def type_args(args):
    return [a for a in args[1:-1].split(", ") if a and a != "'{erased}"]


def check_children(name, method, param, calls):
    if name == "Once":
        return []
    expected = [t.replace("<T>", f"<{param}>").replace("Option<", "std::option::Option<")
                if t != "T" else param for _, _, t in FIELDS[name]]
    if name == "Ordered" and method in ("type_check", "deserialize"):
        expected[1] = "std::option::Option<i32>"
    if method == "deserialize" and name in ("Details", "Position"):
        expected.insert(0, "scylla::deserialize::value::UdtIterator<'{erased}, '{erased}>")
    children = []
    for call in calls:
        item = call["name"]
        if item.endswith("::serialize_column") or "NextColumnSerializer::" in item:
            args = type_args(call["substitution"])
            if "NextColumnSerializer::" in item:
                require(args.pop() == "true", "ordered guard")
            require(args[0] == (f"Record<{param}>" if name == "Record" else name), "writer owner")
            child = args[1]
        elif "::DeserializeValue::" in item or "::SerializeValue::" in item:
            child = call["substitution"][1:-1].removesuffix(", '{erased}, '{erased}")
            target, = call["targets"]
            receiver = child.replace("'{erased}, '{erased}", "'frame, 'metadata")
            args = []
            if child.startswith("std::option::Option<"):
                receiver = "std::option::Option<T>"
                args = [child[len("std::option::Option<"):-1]]
            trait = ("scylla::serialize::value::SerializeValue" if method == "serialize"
                     else "scylla::deserialize::value::DeserializeValue<'frame, 'metadata>")
            require(target["name"] == f"<{receiver} as {trait}>::{method}" and
                    target["selection"] == "override" and type_args(target["args"]) == args, "child target " + child)
        else:
            continue
        children.append(child)
    if method not in ("type_check", "deserialize", "serialize_in_order", "serialize_field") and not (
            name in ("Position", "Details") and method == "serialize"):
        expected = []
    require(children == expected, (name, method, children, expected))
    return children


def instances(profile, source, assumption):
    inv, = profile["invocations"].values()
    require(inv["inputs"].get("<workspace>/src/lib.rs") == digest(source), "stale consumer")
    methods = {}
    macros = {}
    sites = []
    dispatch, = profile["dispatch"].values()
    expected = {(name, typ, method) for name in METHODS
                for typ in (TYPES if name in ("Record", "Details") else ("",))
                for method in METHODS[name].split()}
    for symbol, row in dispatch.items():
        definition = profile["definitions"][row["definition"]]
        qualified = row["name"]
        require(qualified == definition["name"], "substituted definition " + qualified)
        for call in row["calls"]:
            if call["kind"] == "open":
                require(qualified == "extension_consumer::delegated" and not call["targets"]
                        and call["name"] == "scylla::policies::retry::RetrySession::decide_should_retry"
                        and assumption == OPEN, "open dispatch requires retry contract")
                sites.append({"caller": symbol, "site": call, "assumption": assumption, "status": "conditional"})
                continue
            require(call["kind"] == "static" and len(call["targets"]) == 1, "unknown dispatch " + qualified)
            target, = call["targets"]
            if target["name"].startswith("extension_consumer::"):
                body = dispatch.get(target["symbol"])
                require(body and all(body[k] == target[k] for k in ("args", "definition", "name")),
                        "missing or substituted body")
        if " as scylla::" not in qualified or "closure#" in qualified:
            continue
        name = re.match(r"extension_consumer::<+([A-Za-z]+)", qualified)[1]
        method = qualified.split("::")[-1]
        params = type_args(row["args"])
        require(len(params) <= 1, "unknown type arguments")
        param = params[0] if params else ""
        key = (name, param, method)
        require(key in expected and key not in methods and definition["implements"], key)
        require(row["emitted"] or method == "is_empty", f"missing emission {key}")
        span = definition["expansion"]
        if name != "Once":
            role = "Deserialize" if method in ("type_check", "deserialize") else "Serialize"
            derive = role + ("Value" if name in ("Details", "Position") else "Row")
            origin, = span
            call = origin["call"]
            token = source.encode()[call["begin"]["offset"]:call["end"]["offset"]].decode()
            require(token == "scylla::" + derive and origin["kind"] == f'Macro(Derive, "{token}")'
                    and origin["macro"] and macros.setdefault(derive, origin["macro"]) == origin["macro"],
                    f"derive provenance {key}")
        if param:
            require(any(b.startswith(param + ":") for b in row["bounds"]), "generic bounds")
        if method == "is_empty":
            require(row["model"]["body"]["value"]["value"] is (name == "Empty"), "is_empty")
        children = check_children(name, method, param, row["calls"])
        methods[key] = {"type": name, "parameter": param, "method": method, "symbol": symbol,
                        "definition": row["definition"], "trait_item": definition["implements"],
                        "bounds": row["bounds"], "expansion": span, "children": children,
                        "emitted": row["emitted"], "digest": digest(json.dumps(row, sort_keys=True))}
    require(expected == methods.keys(), f"missing generated methods {expected - methods.keys()}")
    require(len(set(macros.values())) == len(DERIVES), "macro identities")
    require(len(sites) == 1, "missing open boundary")
    require(sites[0]["site"]["item"] == methods[("Once", "", "decide_should_retry")]["trait_item"],
            "unrelated retry trait")
    for root, typ in zip(("round_int", "round_text"), TYPES):
        caller, = [row for row in dispatch.values() if row["name"] == "extension_consumer::" + root]
        entry, = caller["calls"]
        arg = f"Record<{typ}>"
        require(entry["name"] == "extension_consumer::round" and type_args(entry["substitution"]) == [arg],
                f"generic caller {root}")
        calls = dispatch[entry["targets"][0]["symbol"]]["calls"]
        selected = [c for c in calls if c["name"].endswith(("::serialize", "::is_empty", "::deserialize", "::type_check"))]
        require([c["name"].split("::")[-1] for c in selected] == ["is_empty", "serialize", "type_check", "deserialize"]
                and all(type_args(c["substitution"]) == [arg] for c in selected), f"call order {root}")
        for c in selected:
            method = c["name"].split("::")[-1]
            if method != "type_check":
                require(c["targets"][0]["symbol"] == methods[("Record", typ, method)]["symbol"],
                        f"target {root} {method}")
    return {"profile": profile["id"], "unit": next(iter(profile["dispatch"])),
            "methods": list(methods.values()), "external": sites}


def helpers(source, execution, internal):
    # These adapters are called from the generated bodies and from the
    # request executor. Preserve the short-circuiting and the error target.
    contains(compact(source), "pubfndecide(&mutself,idempotent:bool)->RetryDecision{"
             "ifpermits_retry(idempotent,self.used){self.used=true;"
             "RetryDecision::RetrySameTarget(None)}else{RetryDecision::DontRetry}}",
             "fnreset(&mutself){self.used=false;}", "->RetryDecision{self.decide(info.is_idempotent)}",
             "->Box<dynRetrySession>{Box::new(Self::default())}", "->RetryDecision{policy.decide_should_retry(info)}",
             "columns.type_check::<R>().unwrap();R::deserialize(columns).unwrap()")
    contains(compact(execution), "->&mutdynRetrySession{self.retry_session.get_or_insert_with("
             "||retry_policy.new_session()).as_mut()}", "RequestInfo{error:&request_error,is_idempotent:self.params.is_idempotent,"
             "consistency:current_consistency,}", ".retry_session(self.params.retry_policy).decide_should_retry(request_info)",
             "set_boxed(&mutlast_error,request_error.into());matchretry_decision{"
             "RetryDecision::RetrySameTarget(new_cl)=>{self.params.inc_retries_num();"
             "current_consistency=new_cl.unwrap_or(current_consistency);continue'same_target_retries;}",
             "RetryDecision::DontRetry=>break'targets_in_plan", "last_error.map(|error|Err(*error))")
    contains(compact(internal), "forspecinctx.columns(){letserialized=partial.serialize_field(spec,writer)?;",
             "ifmatches!(serialized,FieldStatus::NotUsed){returnErr(", "partial.check_missing()",
             "value.serialize(spec.typ(),sub_writer).map_err", "ColumnSerializationFailed",
             "letspec=self.next_spec::<T,ENFORCE_NAME>(expected)?;serialize_column::<T,V>(value,spec,writer)",
             "ifENFORCE_NAME&&spec.name()!=expected", "next_serializer.finish::<T>()")


def render(mapping):
    """Generate AnTT selectors from rustc's expansion, leaving declared independent."""
    lines = ["abbrev selected : Operation → Shape → Name → ℕ"]
    for name, shape in SHAPE.items():
        for operation, arms in mapping[name].items():
            for wire, index in arms.items():
                lines.append(f"selected {operation} {shape} {wire} = {index}")
    lines.append("""selected _ _ _ = 0

abbrev contract : Operation → Shape → Name → ℕ
contract check flat n = 0
contract read flat n = 0
contract op shape n = declared shape n

pub correspondence : (op : Operation) → (shape : Shape) → (n : Name) →
  selected op shape n ≡ contract op shape n""")
    for op in ("write", "check", "read"):
        for shape in SHAPE.values():
            for key in ("k", "other", "details", "v", "revision", "extra", "unknown"):
                lines.append(f"correspondence {op} {shape} {key} = refl")
    for name, prefix in (("Ordered", "ordered"), ("Position", "pos")):
        for label, index in zip(("First", "Second"), mapping[name], strict=True):
            lines.extend([f"abbrev {prefix}{label} : ℕ", f"{prefix}{label} = {index}"])
    return (HERE / "Extensions.antt").read_text().replace("-- EXPANSION", "\n".join(lines))

def external_sites(profiles, unexamined):
    # The scalar certificate covers only the selected items. Every open
    # edge outside that proof must be accounted for at the original site.
    expected = []
    for profile in profiles:
        boundary, = profile["external"]
        require(boundary["status"] == "conditional" and boundary["assumption"] == OPEN, "lost provider law")
        expected.append([profile["profile"], profile["unit"], boundary["caller"], boundary["site"]["block"], "open"])
    require(unexamined == expected, "unaccounted dispatch boundary")
