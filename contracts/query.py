"""Connect ordinary rust-dev statement paths to the query safety model."""

from hashlib import sha256
import json
from pathlib import Path
import re

from cpp_contracts.rust_frontend.effects import at, result
from cpp_contracts.shared.schema import canonical_digest
from cpp_contracts.verification.temporal import ModelClaim, verify_safety_model

from async_paths import RESULT, require
from prepared_evidence import A, B, BATCH, C, EXEC, ROOT, effects, ref, select
from query_paths import (
    CONVERT, FILTER, MAP, accessors, attempt, batch_inputs, builders, classify, convert, entered, errors,
    map_rows, results, submit,
)
from query_wire import BATCH_WRITE, PARAMS, batch, envelope, parameters, serializer, statement
from test_query import alter_claims, controls


HERE = Path(__file__).resolve().parent
PREMISES = {
    "target": "Prepared IDs name the requested text with compatible marker and result metadata on each target.",
    "codec": "Finite, stable iterators and serializers bind under that metadata. Primitive field codecs preserve bytes.",
    "peer": "Complete frames use negotiated features and match the outstanding generation. A decoded result "
            "means exactly what the peer reported, with valid column and paging descriptions.",
    "runner": "Use the selected attempt, retry decision and resolved options of the live runner. A dropped "
              "future exposes no Result. Effects after a lost reply or cancellation remain unknown.",
    "execution": "Normal Rust control flow, sufficient resources and the library and extraction contracts.",
}

# Change one conclusion or hypothesis of each positive statement.
CLAIMS = {
    "option_precedence": ("Attempt consistency, serial phase, tracing and timestamp precedence.",
                          "choose (present t) g ≡ present t", "choose (present t) g ≡ g"),
    "query": ("No values selects QUERY with the admitted text and paging options.", "wire 7 q", "wire 7 0"),
    "implicit_prepare": ("Values select PREPARE then EXECUTE with the corresponding ID and bound row.",
                         "execute d id vs", "execute d id absent"),
    "execution": ("Prepared and bound calls emit the chosen ID, row, flags, metadata ID, page and tablet byte.",
                  "wire 10 id", "wire 10 0"),
    "batch_order": ("Reading the entire serialized sequence recovers each resolved entry paired with its own row.",
                    "≡ expected f xs", "≡ empty"),
    "lengths": ("The iterator loop completes exactly for equal statement and row counts.",
                "eqb (count ss) (rows vs)", "eqb (count ss) (count ss)"),
    "count_range": ("Every admitted count round trips through a big-endian CQL short.",
                    "n ≤ 65535", "n ≤ 65536"),
    "too_many": ("Every excessive batch count fails before execution.", "65535 < n", "65535 ≤ n"),
    "batch_options": ("Successful BATCH preserves kind, count, order, both levels, timestamp, trace and hint.",
                      "batch 13 (kind k)", "batch 13 0"),
    "mismatch_rejected": ("A different number of value lists cannot produce a message.",
                          "vs) ≡ false", "vs) ≡ true"),
    "admitted_batch": ("Decoding a whole admitted batch recovers its kind, count and each ordered pair.",
                       "kind k, rows (values xs)", "kind k, 0"),
    "result_codes": ("All five result kind codes agree with the typed parser.", "rowsCode ≡ 2", "rowsCode ≡ 1"),
    "selected": ("Earlier retries and discarded speculative siblings cannot replace the winner.",
                 "finish manual (winner xs)", "finish manual dropped"),
    "rows_result": ("Rows preserve coordinator, metadata, bytes, continuation, trace and warnings.",
                    "table m r p", "table r m p"),
    "page_guard": ("A continuation on an unpaged success is an error.", "finish false", "finish true"),
    "void_result": ("VOID preserves response extensions and coordinator without fabricating rows.",
                    "success c t noRows w", "success c t noRows 0"),
    "side_effects": ("Postprocessing can fail after SET_KEYSPACE or SCHEMA_CHANGE.", "schema (present e)", "schema absent"),
    "server_error": ("A terminal database error preserves the typed error and reason.",
                     "last (server code reason)", "success c t noRows w"),
    "malformed_result": ("Parser failures and unexpected result kinds are distinct from empty success.",
                         "last (invalid e)", "success c t noRows w"),
    "policy": ("A local failure is preserved. Ignoring a write returns an explicit empty result.",
               "success c absent noRows 0", "local e"),
    "cancelled": ("A dropped call exposes no result, including after a sibling reply.",
                  "≡ noResult", "≡ last disconnected"),
    "lost_prefix": ("Remote application of an unresolved request remains unobservable after any winning decision.",
                    "finish manual (winner xs)", "noResult"),
    "ambiguous": ("Lost replies yield the same disconnect whether or not the peer applied the write.",
                  "≡ last disconnected", "≡ last (server 0 0)"),
}


def ordinary(inventories):
    units = select(inventories)
    expected = dict(line.split("\t") for line in (HERE / "query_sources.tsv").read_text().splitlines())
    for inv in inventories:
        profile, = [p for p in inv["profiles"] if p["status"] == "extracted"]
        package = profile["configuration"]["package"]
        require(profile["id"] == "rust-dev" and profile["configuration"]["features"] ==
                (["default"] if package == "scylla" else []), "wrong feature selection")
        for u in profile["definitions"]:
            name = u["source_receipt"]["def_path"]
            if name not in expected:
                continue
            start, end = (u["source"][k] for k in ("begin", "end"))
            require(start["file"] == end["file"] and start["file"].startswith(package + "/src/"), "invalid source")
            data = (ROOT / start["file"]).read_bytes().replace(b"\r\n", b"\n")
            digest = sha256(data[start["offset"]:end["offset"]]).hexdigest()
            require(digest == expected.pop(name) == u["freshness"]["source_fingerprint"], "review changed " + name)
            units[name] = u["source_receipt"]
    require(not expected, "missing query definitions")
    for u in units.values():
        for graph in (u.get("effects"), *u.get("coroutines", [])):
            for block in (graph or {}).get("blocks", []):
                key = block.get("callee")
                if block.get("crate") == "scylla" and key in units:
                    require(block["def_hash"] == units[key]["def_hash"], "different definition of " + key)
    return units


def codes(units):
    """Trait constants have no standalone MIR definition. Read their associated
    values separately, then check the independent numeric protocol specification."""
    folder = ROOT / "scylla-cql/src/frame/request"
    enum = (folder / "mod.rs").read_text().split("pub enum RequestOpcode {")[1].split("}")[0]
    values = {}
    for name in ("Query", "Prepare", "Execute", "Batch"):
        module = (folder / (name.lower() + ".rs")).read_text()
        variant, = re.findall(r"const OPCODE: RequestOpcode = RequestOpcode::(\w+);", module)
        opcode, = re.findall(rf"^    {variant} = (0x[0-9A-F]+),$", enum, re.M)
        values[name.lower() + "Op"] = int(opcode, 16)
    graph = units["frame::response::result::Result::deserialize"]["effects"]
    tags = {}
    for e in effects(graph, 11):
        if e[-1][1][:3] != ("construct", RESULT, "Ok"):
            continue
        require(e[4][:2] == ("branch", at(result(2), "Continue", 0)) and e[4][2][0] == "i32",
                "wrong result code source")
        value = e[-1][1][3]
        if value[2] == "Rows":
            require(e[5][2:] == ("frame::response::result::DeserializedMetadataAndRawRows::deserialize",
                    A, B, ref(C, "*")) and value[3] == at(result(6), "Continue", 0), "wrong metadata argument")
        tags[value[2].lower() + "Code"] = e[4][2][1]
    require(len(tags) == 5, "missing result code")
    return values | tags


def table(source):
    facts = source["codes"] | {"textTag": source["entries"]["Query"], "idTag": source["entries"]["Prepared"]}
    rows = [f"abbrev {key} : ℕ\n{key} = {value}" for key, value in sorted(facts.items())]
    rows.append("abbrev kindTag : Kind → ℕ")
    rows.extend(f"kindTag {key.lower()} = {value}" for key, value in source["kinds"].items())
    return "\n".join(rows)


def inspect(inventories):
    units = ordinary(inventories)
    return dict(revision=inventories[0]["source_revision"], bodies={k: canonical_digest(v) for k, v in units.items()},
                codes=codes(units), entries=statement(units), kinds=batch(units[BATCH_WRITE]["effects"]),
                params=parameters(units[PARAMS]["effects"]), inputs=entered(units), callback=attempt(units),
                rebuilt=batch_inputs(units), frames=builders(units), submit=submit(units), results=results(units),
                serializers={name: envelope(units[serializer(name)]["effects"], name)
                             for name in ("Query", "Execute", "Batch")},
                responses=classify(units[FILTER]["effects"]), convert=convert(units[CONVERT]["effects"]),
                rows=map_rows(units[MAP]["effects"]), accessors=accessors(units), errors=errors(units),
                mutations=controls(units))


def verify_query(inventories, completion, prepared, attempts, lock, output, tools):
    source = inspect(inventories)
    revision = source["revision"]
    require(completion["passed"] and completion["source_revision"] == revision and
            completion["source_correspondence"] == "checked" and completion["outcome"] == "conditional" and
            completion["claims"].keys() == {"outer", "inner", "cold", "direct", "agreement", "cancel"},
            "missing public completion transfer")
    require(prepared["passed"] and prepared["source_revision"] == revision and attempts["passed"] and
            attempts["binding"]["source_revision"] == revision, "unverified execution dependency")
    prepared_source = json.loads((output.parent / "prepared/source.json").read_text())
    require(canonical_digest(prepared_source) == prepared["source"] and
            all(source["bodies"][name] == digest for name, digest in prepared_source["bodies"].items()) and
            source["bodies"][BATCH] == attempts["binding"]["sources"]["batch"] and
            source["bodies"][EXEC] == attempts["binding"]["sources"]["execute_raw_with_consistency"],
            "different preparation or attempt sources")
    source["dependencies"] = {name: canonical_digest(data) for name, data in
                              (("completion", completion), ("prepared", prepared), ("attempts", attempts))}
    output.mkdir()
    receipt = output / "source.json"
    receipt.write_text(json.dumps(source, indent=2, sort_keys=True) + "\n")
    template = HERE / "Query.antt"
    code = template.read_text().replace("-- MIR TABLE", table(source))
    require(set(re.findall(r"^pub (\w+) :", code, re.M)) == CLAIMS.keys() | {"wrong_id"}, "untracked query claim")
    model = output / "Query.antt"
    model.write_text(code)
    claims = [ModelClaim(name, law, PREMISES, {"target": "wrong_id"} if name == "batch_order" else {})
              for name, (law, _, _) in CLAIMS.items()]
    context = [template, receipt, *(HERE / f for f in ("query.py", "query_paths.py", "query_wire.py",
               "query_sources.tsv", "prepared_evidence.py", "async_paths.py", "test_query.py"))]
    report = verify_safety_model(model, claims, lock, output / "model", tools, context=context)
    require(report["passed"], "query kernel replay failed")
    negative = alter_claims(code, CLAIMS, output, tools)
    return dict(passed=True, source_revision=revision, source=canonical_digest(source), outcome="conditional",
                source_correspondence="checked", temporal="separate completion transfers", full_rust_refinement="unproved",
                model=canonical_digest(report), claims=len(CLAIMS), rejected_claims=negative,
                mutations=source["mutations"], dependencies=source["dependencies"])
