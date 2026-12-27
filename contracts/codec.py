"""Run independent compiler/source, AnTT and mutation checks for CQL values."""

import argparse
import copy
import hashlib
import json
from pathlib import Path
import re
import resource
import subprocess
import time

import cpp_contracts
from cpp_contracts.rust_frontend.coverage import validate_coverage
from cpp_contracts.rust_frontend.inventory import inventory_rust
from cpp_contracts.verification import ProofTools
from cpp_contracts.verification.check import invoke
from cpp_contracts.verification.temporal import ModelClaim, verify_safety_model

from codec_methods import methods, native_method, tuple_method
from codec_paths import mir
from codec_sources import CORE, FILES, ROOT, compiler, operations, require, sources


HERE = Path(__file__).resolve().parent
MODEL = HERE / "Codec.antt"
PREMISES = {
    "normal": "Finite, well-typed, representable canonical forms and normal execution with available resources.",
    "layout": "Schema and checked element counts reflect the metadata, selected codecs and wire order.",
    "vint": "Use lengths and signed for the concrete VInt instances proved in the model.",
    "adapter": "The selected library conversion preserves its documented observation on admissible inputs.",
    "utf8": "Rust str::from_utf8 decides UTF-8 validity and returns the original valid text.",
}
# One independently elaborated semantic mutation per public claim. A syntax
# error or tool failure is not evidence that a changed implementation failed.
CLAIMS = {
    "short_count": ("Preserve a short count header.", "(13, xs)\n  (cond", "(13, end)\n  (cond"),
    "negative_count": ("Reject a negative count after its header.", "(14, drop 4 xs)", "(14, xs)"),
    "counted_items": ("Read exactly the accepted item count.", "read_count (read_items check)\n",
                      "read_count (read_items (λ x. 1))\n"),
    "missing_field": ("An absent UDT field is missing.", "(15, xs) (read_cell xs)", "(1, xs) (read_cell xs)"),
    "null_field": ("An explicit null is present.", "field (put32 4294967295 tail)", "field (put32 0 tail)"),
    "malformed_field": ("Only an empty suffix counts as missing.", "eqb (length xs) 0) (15, xs)",
                        "ltb (length xs) 4) (15, xs)"),
    "failed_vint_write": ("A failed VInt builder retains one zero byte.", "before (octet 0 end) partial",
                          "before (octet 1 end) partial"),
    "failed_fixed_write": ("No prefix for a failed fixed vector element.", "before end partial", "before (octet 0 end) partial"),
    "no_vint": ("A missing VInt reports a read error.", "checked_vint end = (16, end)", "checked_vint end = (0, end)"),
    "vint_prefix_error": ("A short VInt consumes just its first byte.", "(16, xs) (0, (vpop", "(16, end) (0, (vpop"),
    "vector_short": ("A short vector payload retains the remaining bytes.", "(12, r.1)\n  (check", "(12, end)\n  (check"),
    "vector_checked": ("A vector element checks its exact payload.", "(check (take r.0 r.1), drop r.0 r.1)",
                       "(check r.1, drop r.0 r.1)"),
    "duration_overflow": ("Reject a Duration field outside i32.", "true (leb 18446744071562067968 n)",
                          "true (leb 18446744071562067967 n)"),
    "duration_signed": ("Preserve all three signed Duration components.", "(vput (zig d) (vput (zig n) tail))",
                        "(vput (zig m) (vput (zig n) tail))"),
    "metadata_round": ("Read nested fields using recursive metadata and each wire count.",
                       "on_count (parse u s) (get32 xs)", "on_count (parse u s) (suc (get32 xs))"),
    "mixed_counts": ("One schema reads lists of different counts.", "counted (cell fixed (raw 4))",
                     "counted (cell fixed (raw 2))"),
    "mixed_nulls": ("One tuple schema reads empty and null fields.", "(cell fixed (raw 8)) optional_bytes",
                    "(cell fixed (raw 8)) (variable fixed)"),
    "raw_priority": ("A key read failure has priority.", "0 4) 3) 2) 1", "0 4) 3) 2) 2"),
    "key_priority": ("A typed key failure precedes a typed value failure.", "0 4) 3) 2) 1", "0 4) 4) 2) 1"),
    "value_failure": ("A bad value follows a valid key.", "0 4) 3) 2) 1", "0 0) 3) 2) 1"),
    "map_truncated": ("A truncated value precedes a wrong-width key and leaves its header intact.",
                      "0 4) 3) 2) 1", "0 4) 3) 3) 1"),
    "map_both": ("A map consumes two complete raw cells before key conversion.",
                 "(val ys), tail)", "(val ys), ys)"),
    "day_clock": ("Recover all sub-day fields.", "(t / 60000000000) % 60", "(t / 60000000000) % 59"),
    "day_bound": ("Time fields stay within a day.", "h * 3600 + m", "h * 3601 + m"),
    "millis": ("Only sub-millisecond precision is lost.", "sec * 1000 + subsec", "sec * 100 + subsec"),
    "epoch": ("Recover the day after removing the epoch bias.", "2147483648 - origin", "2147483647 - origin"),
    "decimal_fields": ("Separate signed scale and nonempty digits.", "decimal (length xs), (get32 xs, drop 4 xs)",
                       "decimal (length xs), (get32 xs, drop 5 xs)"),
    "checked_null": ("A null cell leaves the exact suffix.", "read_cell (put32 4294967295 xs)",
                     "read_cell (put32 0 xs)"),
    "scan_prefix": ("Consume any complete nullable prefix.", "write_cells (missing rest) tail = put32 4294967295",
                    "write_cells (missing rest) tail = put32 1"),
    "nested_header": ("A short inner header retains its entire suffix.", "≡ (2, tail)", "≡ (2, end)"),
    "nested_payload": ("A short child retains its entire header and payload.",
                       "≡ (3, put32 b tail)", "≡ (3, tail)"),
    "typed_frame": ("Apply the typed validator only to the isolated payload.", "(check piece.0)", "(check piece.1)"),
    "strict_null": ("A strict typed read rejects null.", "(eqb r.0 1) 2", "(eqb r.0 1) 0"),
    "numeric_cell": ("Check exact numeric width.", "primitive true true n (length xs) true",
                     "primitive true true n (length xs) false"),
    "time_cell": ("Check the actual decoded time bits.", "(ltb (get64 xs) 86400000000000)",
                  "(ltb (get64 xs) 86400000000001)"),
    "bad_ascii": ("Reject non-ASCII before UTF-8 conversion.", "(seven_bit xs) (cond (utf xs) 0 9) 8", "(seven_bit xs) (cond (utf xs) 0 9) 0"),
    "bad_utf": ("Propagate UTF-8 failure.", "text xs = cond (utf xs) 0 9", "text xs = cond (utf xs) 0 0"),
    "bad_inet": ("Reject non-IP lengths.", "(length xs) 16) 0 10", "(length xs) 16) 0 0"),
    "empty_varint": ("An empty integer is invalid.", "(length xs) 0) 4 0", "(length xs) 0) 0 0"),
    "valid_prefix": ("Advance exactly once per successful typed element.", "(eqb r.0 0) (next r.1) r",
                     "(eqb r.0 0) (next end) r"),
    "wrong_element": ("Stop at the first typed failure.", "(eqb r.0 0) (next r.1) r",
                      "(eqb r.0 0) (next r.1) (next r.1)"),
    "enclosing_frame": ("Preserve the next column on any child failure.", "fixed xs ys)) tail) ≡ (check xs, tail)", "fixed xs ys)) tail) ≡ (check xs, ys)"),
    "checked_frame": ("Commit the exact checked byte split.", "drop (cursor (length xs) (get32 xs)) xs",
                      "drop (suc (cursor (length xs) (get32 xs))) xs"),
    "vround": ("Read all nine unsigned VInt widths.", "get16 xs % 16384", "get16 xs % 8192"),
    "zig_inverse": ("Restore signed 64-bit patterns after zig-zag.", "(z + 1) / 2", "(z + 3) / 2"),
    "signed_round": ("Preserve signed VInts with suffix.", "unzig (vpop xs).0", "(vpop xs).0"),
    "prefix": ("The payload prefix is intact.", "take zero xs = end", "take zero xs = xs"),
    "suffix": ("Splitting the payload preserves the suffix.", "drop zero xs = xs", "drop zero xs = end"),
    "word8": ("Preserve an octet.", "put8 n xs = octet n xs", "put8 n xs = octet 0 xs"),
    "word16": ("Preserve a 16-bit pattern.", "octet (n / 256) (octet (n % 256) xs)",
               "octet (n % 256) (octet (n / 256) xs)"),
    "word32": ("Preserve a 32-bit pattern.", "((a * 256 + b) * 256 + c) * 256 + d",
               "((d * 256 + c) * 256 + b) * 256 + a"),
    "word64": ("Preserve a 64-bit pattern.", "get32 (drop 4 xs)", "get32 (drop 3 xs)"),
    "word128": ("Preserve a 128-bit pattern.", "get64 (drop 8 xs)", "get64 (drop 9 xs)"),
    "header_inverse": ("Preserve the signed-length payload boundary.", "fixed xs = (get32 xs, drop 4 xs)", "fixed xs = (get32 xs, drop 5 xs)"),
    "unwrap": ("Recover arbitrary framed bytes and tail.", "(length payload) (append payload rest)",
               "(length payload) (append rest payload)"),
    "round_trip": ("Preserve nested canonical forms and trailing bytes.", "emit u a (emit u b rest)",
                   "emit u b (emit u a rest)"),
    "slot_schema": ("Unroll a homogeneous schema once per item.", "slots s zero = raw 0", "slots s zero = raw 1"),
    "collection": ("Read exactly the encoded count of list, set or map entries.", "(slots s (get32 bytes))",
                   "(slots s (suc (get32 bytes)))"),
    "vector": ("Read exactly the declared vector dimension.", "parse u (slots s d)", "parse u (slots s (suc d))"),
    "truncated_header": ("A short header leaves the frame untouched.", "(ltb available 4) 2", "(ltb available 4) 3"),
    "truncated_payload": ("A short cell leaves the frame untouched.", "(4 + bits) 0) 4", "(4 + bits) 4) 4"),
    "null_response": ("A negative [bytes] length consumes one null header.", "(4 + bits) 0) 4", "(4 + bits) 0) 0"),
    "typed_failure": ("A typed failure keeps the completed split.", "(cond valid 0 4)", "(cond valid 0 0)"),
    "typed_success": ("A typed success leaves the exact remainder.", "(4 + bits) 0) 4", "(5 + bits) 0) 4"),
    "short_element": ("A truncated vector element retains its consumed prefix.", "(header_size + width) header_size",
                      "(header_size + width) 0"),
    "reject_before_write": ("Early rejection preserves the destination.", "reserved partial)) before", "reserved partial)) end"),
    "unfinished": ("A failed compound write keeps the poison and partial payload.", "append reserved partial",
                   "append reserved end"),
    "incompatible": ("An incompatible type fails before decoding.", "within 0 7) 3) 2) 1", "within 0 7) 3) 2) 0"),
    "nonnull": ("A strict codec rejects null.", "within 0 7) 3) 2) 1", "within 0 7) 3) 0) 1"),
    "bad_width": ("A fixed-width mismatch is an error.", "within 0 7) 3", "within 0 7) 0"),
    "time_range": ("Reject out-of-day time bits.", "within 0 7", "within 0 0"),
    "decimal_length": ("Reject a short scale.", "(ltb n 4) 5", "(ltb n 4) 0"),
    "decimal_digits": ("Separate empty decimal and absent digits.", "(eqb n 4) 6", "(eqb n 4) 0"),
    "canonical_bool": ("Boolean normalization is idempotent.", "(eqb b 0) 0 1", "(eqb b 0) 1 0"),
    "adapter": ("Lift a canonical observation through a frame.", "ys))).0),", "ys))).1),"),
    "duration_order": ("Read three signed VInts in field order.", "((f xs).0, ((f (f xs).1).0,",
                       "((f (f xs).1).0, ((f xs).0,"),
}

SOURCE_CHANGES = {
    "udt_lookup": ("serialize/value", "values.remove(name)", "values.remove(\"other\")"),
    "udt_absent": ("deserialize/value", "None => Ok(None),", "None => Ok(Some(None)),"),
    "vector_rest": ("deserialize/value", "self.remaining -= bulk;", "self.remaining -= 1;"),
    "vector_copy": ("deserialize/value", "self.element_type, Some(raw)", "self.element_type, None"),
    "nested_stride": ("frame/response/result", "size * usize::from(*dimensions)", "size + usize::from(*dimensions)"),
    "counter_empty": ("frame/response/result", "ColumnType::Native(NativeType::Counter)\n            |",
                      "ColumnType::Native(NativeType::Int)\n            |"),
    "native_return": ("deserialize/value", "CqlValue::Int(i)", "CqlValue::Int(0)"),
    "date_order": ("deserialize/value", "let days = u32::from_be_bytes(*arr);\n    let days_since_epoch",
                   "let days = u32::from_le_bytes(*arr);\n    let days_since_epoch"),
    "map_pair": ("deserialize/value", "let raw_v_result = self.raw_iter.next();",
                 "let raw_v_result = self.raw_iter.clone().next();"),
    "map_return": ("deserialize/value", "Ok((k, v))", "Ok((v, k))"),
    "leap_second": ("value", "value.nanosecond() >= 1_000_000_000", "value.nanosecond() > 1_000_000_000"),
    "epoch_bias": ("value", "(1 << 31) + value.signed_duration_since", "(1 << 30) + value.signed_duration_since"),
    "millis": ("value", "value.unix_timestamp() * 1000", "value.unix_timestamp() * 1001"),
    "fields": ("value", "h as i64 * 3600", "h as i64 * 3601"),
    "fixed_width": ("deserialize/value", "ensure_exact_length::<Self, 16>", "ensure_exact_length::<Self, 15>"),
    "numeric_order": ("deserialize/value", "u128::from_be_bytes(*arr)", "u128::from_le_bytes(*arr)"),
    "stale_cursor": ("deserialize/value", "Some(self.slice.read_cql_bytes())",
                     "Some(self.slice.clone().read_cql_bytes())"),
    "ipv6": ("deserialize/value", "<[u8; 16]>::try_from(val)", "<[u8; 15]>::try_from(val)"),
    "varint": ("deserialize/value", "let val = ensure_not_empty::<Self>(typ, val)?;", "let val = val;"),
    "collection_error": ("deserialize/value", "collected.push(item?);", "collected.push(item.unwrap());"),
    "utf8": ("deserialize/value", "std::str::from_utf8(val)", "std::str::from_utf8(&[])"),
    "network_order": ("serialize/value", "typ, Int);\n        writer.set_value(me.to_be_bytes()",
                      "typ, Int);\n        writer.set_value(me.to_le_bytes()"),
    "native_type": ("serialize/value", "exact_type_check!(typ, SmallInt);", "exact_type_check!(typ, Timeuuid);"),
    "decode_order": ("deserialize/value", "<$t>::from_be_bytes(*arr)", "<$t>::from_le_bytes(*arr)"),
    "boolean": ("deserialize/value", "arr[0] != 0x00", "arr[0] == 0x00"),
    "ascii": ("deserialize/value", "!s.is_ascii()", "s.is_ascii()"),
    "time": ("deserialize/value", "0..=86399999999999", "0..=86400000000000"),
    "decimal": ("deserialize/value", "EmptyDecimalUnscaledValue", "ExpectedNonNull"),
    "duration": ("serialize/value", "me.months as i64", "me.days as i64"),
    "null": ("serialize/writers", "(-1i32).to_be_bytes()", "(-2i32).to_be_bytes()"),
    "unset": ("serialize/writers", "(-2i32).to_be_bytes()", "(-1i32).to_be_bytes()"),
    "poison": ("serialize/writers", "(-3i32).to_be_bytes()", "(-1i32).to_be_bytes()"),
    "partial_size": ("serialize/writers", "self.starting_pos - 4", "self.starting_pos - 3"),
    "overread": ("deserialize/frame_slice", "self.frame_subslice = slice;", "self.frame_subslice = &slice[1..];"),
    "negative": ("frame/types", "if len < 0 {\n        return Ok(None);", "if len < -1 {\n        return Ok(None);"),
    "count": ("serialize/value", "&element_count.to_be_bytes()", "&element_count.to_le_bytes()"),
    "map_order": ("serialize/value", "K::serialize(k, ktyp,", "V::serialize(v, vtyp,"),
    "udt": ("serialize/value", "field_values.take(fname)", 'field_values.take("x")'),
    "tuple": ("deserialize/value", "<$Ti>::deserialize($idf, cql_bytes)", "<$Ti>::deserialize($idf, None)"),
    "vector_size": ("serialize/value", "len != dimensions as usize", "len == dimensions as usize"),
    "vector_prefix": ("serialize/value", "builder.make_sub_writer_with_vint_size()", "builder.make_sub_writer()"),
    "vector_stride": ("frame/response/result", "NativeType::Int => Some(4)", "NativeType::Int => Some(8)"),
    "special_empty": ("serialize/value", "if !typ.supports_special_empty_value()", "if typ.supports_special_empty_value()"),
}


def reject(check, name):
    try:
        check()
    except ValueError as error:
        require(str(error).startswith("CQL correspondence failure"), str(error))
        return str(error)
    raise RuntimeError(f"accepted altered source for {name}")


def source_controls(files, profile, inventory):
    outcomes = {}
    for name, (file, before, after) in SOURCE_CHANGES.items():
        changed = files[file].replace(before.encode(), after.encode(), 1)
        require(changed != files[file], f"absent control {name}")
        mutant = {**files, file: changed}
        outcomes[name] = reject(lambda: (operations(mutant), compiler(profile, mutant)), name)
    rows = dict(profile["definitions"])
    key = next(k for k, row in rows.items() if row["name"].endswith("(T15,) as serialize::value::SerializeValue>::serialize"))
    del rows[key]
    outcomes["missing_generated"] = reject(lambda: compiler({**profile, "definitions": rows}, files), key)

    # Alter a callee in a real rustc receipt without changing the Rust.
    altered = copy.deepcopy(inventory)
    writer, = [row for row in altered["profiles"][0]["definitions"]
               if "CellWriter::" in row["qualified_name"] and row["qualified_name"].endswith("::set_value")]
    block, = [b for b in writer["source_receipt"]["effects"]["blocks"] if b.get("callee", "").endswith("::to_be_bytes")]
    block["callee"] = block["callee"].replace("to_be_bytes", "to_le_bytes")
    outcomes["changed_mir"] = reject(lambda: mir(altered), "changed_mir")
    # Keep the names and the path shapes intact. A stale operand, promoted
    # closure reference or generated tuple field still has to fail.
    receipts = {r["source_receipt"]["def_path"]: r["source_receipt"] for r in
                inventory["profiles"][0]["definitions"]}

    def reader(rust):
        return copy.deepcopy(receipts[f"<{rust} as deserialize::value::DeserializeValue<'frame, 'metadata>>::deserialize"])

    numeric = reader("i32")
    child, = numeric["effects"]["closures"]
    width, = [b for b in child["effects"]["blocks"] if b.get("callee", "").endswith("::ensure_exact_length")]
    width["constants"] = ["3"]
    outcomes["mir_width"] = reject(lambda: native_method(numeric, "deserialize", "i32", "Int", None), "width")
    numeric = reader("i32")
    numeric["effects"]["closures"][0]["def_path"] += "_wrong"
    outcomes["mir_closure"] = reject(lambda: native_method(numeric, "deserialize", "i32", "Int", None), "closure")
    blob = copy.deepcopy(receipts["<&[u8] as serialize::value::SerializeValue>::serialize"])
    write, = [b for b in blob["effects"]["blocks"] if b.get("callee", "").endswith("::set_value")]
    write["args"][1] = "byte-string"
    outcomes["mir_blob"] = reject(lambda: native_method(blob, "serialize", "&[u8]", "Blob", None), "payload")
    pair = reader("(T0, T1)")
    fields = [b for b in pair["effects"]["blocks"] if b.get("callee", "").endswith("::deserialize")]
    require(len(fields) == 2, "tuple arity")
    fields[1]["args"][1] = {"copy": [2]}
    outcomes["mir_tuple"] = reject(lambda: tuple_method(pair, "deserialize", "(T0, T1)"), "tuple field")
    return outcomes


def bind_methods(base, selected, default, revision):
    if selected["id"] == "dev" and not selected["features"]:
        inventory = default
    else:
        inventory = inventory_rust(ROOT / "Cargo.toml", package="scylla-cql-core",
                                   profile=selected["id"], features=selected["features"],
                                   target_dir=ROOT / "build/check-target")
        path = base / "codec" / (inventory["profiles"][0]["id"] + ".json")
        path.write_text(json.dumps(inventory) + "\n")
    require(inventory["source_revision"] == revision and inventory["source_dirty"] is False, "stale method MIR")
    selected["mir"] = methods(inventory, selected)
    for receipt in selected["mir"].values():
        require(receipt["laws"] and set(receipt["laws"]) <= CLAIMS.keys(), receipt["method"])


def correspondence(base, full):
    files = sources()
    operations(files)
    revision = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    require(not subprocess.check_output(["git", "status", "--porcelain"], cwd=ROOT), "dirty driver")
    inventory = json.loads((base / "inventory/scylla-cql-core/inventory.json").read_text())
    require(inventory["source_revision"] == revision and inventory["source_dirty"] is False, "stale MIR")
    report = {"revision": revision, "dev_default_mir": mir(inventory), "profiles": {},
              "source_correspondence": "all built-in value methods, normal MIR paths and selected helper guards",
              "arbitrary_rust_refinement": "unproved", "whole_driver": "unproved"}
    for name in (("public", "public-all") if full else ("public",)):
        coverage = json.loads((base / name / "coverage.json").read_text())
        validate_coverage(coverage)
        require(coverage["source_revision"] == revision and coverage["source_dirty"] is False, "stale coverage")
        for profile in coverage["profiles"]:
            core, = [inv for inv in profile["invocations"].values() if inv["crate_name"] == "scylla_cql_core"]
            for path, contents in files.items():
                key = "<workspace>/scylla-cql-core/src/" + path + ".rs"
                require(core["inputs"].get(key) == hashlib.sha256(contents).hexdigest(), f"stale compiler input {key}")
        rows = [compiler(profile, files) for profile in coverage["profiles"]]
        require([row["id"] for row in rows] == ["dev", "release"], f"missing profile {name}")
        for row in rows:
            require(("full-serialization" in row["features"]) == (name == "public-all"), name)
            bind_methods(base, row, inventory, revision)
        report["profiles"][name] = {"fingerprint": coverage["fingerprint"], "profiles": rows}
        if name == "public":
            report["source_controls"] = source_controls(files, coverage["profiles"][0], inventory)
        else:
            # Crate display paths collide for num-bigint 0.3 and 0.4.
            # Losing one method from one version must still be visible.
            profile = coverage["profiles"][0]
            definitions = dict(profile["definitions"])
            target = next(k for k, method in rows[0]["methods"].items()
                          if method["role"] == ("serialize", "num_bigint::BigInt", "num-bigint-03"))
            del definitions[target]
            report["source_controls"]["missing_feature"] = reject(
                lambda: compiler({**profile, "definitions": definitions}, files), target)
    report["limits"] = {
        "unproved": ["arbitrary MIR refinement", "all typed error and message variants",
                     "library conversions and UTF-8 correctness", "downstream implementations"],
        "unsupported": ["exhaustion and process failure", "executable preservation in this suite"],
    }
    return report


def prove(output):
    tools = ProofTools(Path("/opt/rattle/rattle"), Path("/usr/local/bin/antt"), Path("/usr/local/bin/antt-core"),
                       Path("/usr/local/bin/bazel"), timeout=120)
    lock = Path(cpp_contracts.__file__).resolve().parents[1] / "environment/toolchain.lock.json"
    code = MODEL.read_text()
    require(set(re.findall(r"^pub (\w+) :", code, re.M)) == set(CLAIMS), "untracked theorem")
    claims = [ModelClaim(name, law, PREMISES, {}) for name, (law, _, _) in CLAIMS.items()]
    context = [output / "source.json", Path(__file__), HERE / "codec_sources.py", HERE / "codec_paths.py",
               HERE / "codec_methods.py",
               *(CORE / (name + ".rs") for name in FILES)]
    report = verify_safety_model(MODEL, claims, lock, output / "positive", tools, context=context)
    if not report["passed"]:
        raise RuntimeError("CQL model failed kernel replay")
    # The positive and negative caches are disjoint. Keep each failed
    # module and its named diagnostic, independent of the positive receipts.
    negative = output / "negative"
    cache = negative / "cache"
    cache.mkdir(parents=True)
    controls = {}
    project = (output / "positive/antt-project.json").read_bytes()
    for name, (_, before, after) in CLAIMS.items():
        require(code.count(before) == 1, f"ambiguous mutation {name}")
        root = negative / name
        (root / "src").mkdir(parents=True)
        (root / "src/Lib.antt").write_text(code.replace(before, after))
        (root / "antt-project.json").write_bytes(project)
        log = root / "antt.log"
        failed = invoke([tools.antt, "check", "src"], root, log, timeout=tools.timeout,
                        environment={"ANTT_CACHE_DIR": str(cache)})
        error = rf"(TypeMismatch|BoundaryMismatch|NoProofFound|TacticRefused): in `{name}`:"
        if failed["status"] != "unproved" or not failed["exit_code"] or not re.search(error, log.read_text()):
            raise RuntimeError(f"expected proof rejection at {name}, see {log}")
        controls[name] = failed
    return controls


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("base", type=Path, help="directory with compiler inventories and public coverage")
    parser.add_argument("--full", action="store_true", help="check all feature adapters as well")
    args = parser.parse_args()
    base = args.base.resolve()
    output = base / "codec"
    output.mkdir()
    start = time.monotonic()
    source = correspondence(base, args.full)
    (output / "source.json").write_text(json.dumps(source, indent=2) + "\n")
    print("CQL source checks passed for", list(source["profiles"]), flush=True)
    negative = prove(output)
    summary = {"source": "value method paths checked", "model": "conditional", "whole_driver": "unproved",
               "negative": negative, "seconds": time.monotonic() - start,
               "max_self_kib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
               "max_child_kib": resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss}
    (output / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(f"Both kernels accepted {len(CLAIMS)} CQL theorems. All named mutations rejected.")


if __name__ == "__main__":
    main()
