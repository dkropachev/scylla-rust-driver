"""Checked transfer laws for tuple constructors, wire values and enum projections."""

import json
from pathlib import Path
from tempfile import TemporaryDirectory

from cpp_contracts.rust_frontend.structured import CONSTRUCTORS, transfer_claim
from cpp_contracts.shared.schema import canonical_digest
from cpp_contracts.verification.structured import theorem_name, verify_structured
from cpp_contracts.verification.transfer import certificate_digest

from async_paths import require
from connection_setup import LOCK, TOOLS

NODE = "scylla::cluster::node::NodeAddr"
CQL = "scylla_cql_core::value::CqlValue"
TIME = "scylla_cql_core::value::CqlTimestamp"
RESPONSE = "scylla_cql::frame::response::Response"
OPCODES = {
    "startup::Startup<'_>": 1, "options::Options": 5, "query::Query<'_>": 7, "prepare::Prepare<'_>": 9,
    "execute::Execute<'_>": 10, "register::Register": 11, "batch::Batch<'_, Statement, Values>": 13,
    "auth_response::AuthResponse": 15,
}
PAYLOADS = {
    "ascii": "Ascii", "bigint": "BigInt", "blob": "Blob", "boolean": "Boolean", "counter": "Counter",
    "cql_date": "Date", "cql_duration": "Duration", "cql_time": "Time", "cql_timestamp": "Timestamp",
    "double": "Double", "float": "Float", "inet": "Inet", "int": "Int", "list": "List", "map": "Map",
    "set": "Set", "smallint": "SmallInt", "text": "Text", "timeuuid": "Timeuuid", "tinyint": "TinyInt",
    "udt": "UserDefinedType", "uuid": "Uuid", "vector": "Vector",
}
BORROWED = {"ascii", "blob", "list", "map", "set", "text", "udt", "vector"}
LAWS = {
    NODE + "::into_inner": dict(kind="unwrap", input=NODE),
    RESPONSE + "::into_non_error_response": dict(kind="separate", input=RESPONSE, error="Error",
                                                success="frame::response::NonErrorResponse"),
    **{CQL + "::as_" + method: dict(kind="project", input=CQL, variant=variant, borrow=method in BORROWED,
                                    field="fields" if method == "udt" else "0")
       for method, variant in PAYLOADS.items()},
    **{TIME + "::" + name: dict(kind="field", type="value::CqlTimestamp", variant="CqlTimestamp",
                                field="i64", bits=bits) for name, bits in (("MIN", 1 << 63), ("MAX", (1 << 63) - 1))},
    **{f"scylla_cql::<frame::request::{owner} as frame::request::SerializableRequest>::OPCODE":
       dict(kind="discriminant", type="frame::request::RequestOpcode",
            variant=owner.split("::")[1].split("<")[0], bits=bits) for owner, bits in OPCODES.items()},
    "scylla::client::caching_session::DEFAULT_MAX_CAPACITY": dict(kind="integer", type="usize", bits=128),
    **{"scylla_cql::frame::flag::" + flag: dict(kind="integer", type="u8", bits=bits)
       for flag, bits in (("COMPRESSION", 1), ("TRACING", 2), ("CUSTOM_PAYLOAD", 4), ("WARNING", 8))},
}


def prove(profile, specs, output, validate=False, *, tools=TOOLS):
    """Replay from the current profile. Never reuse an earlier kernel verdict."""
    root = output / ("structured-" + profile["id"])
    if validate:
        retained = json.loads((root / "report.json").read_text())
        with TemporaryDirectory() as work:
            fresh = Path(work) / root.name
            result = verify_structured(profile, LAWS, LOCK, fresh, tools)
            require(certificate_digest(root, retained, "structured") ==
                    certificate_digest(fresh, result, "structured"), "different structured certificate")
    else:
        retained = verify_structured(profile, LAWS, LOCK, root, tools)
    digest = certificate_digest(root, retained, "structured")
    plan = json.loads((root / "spec.json").read_text())
    require(canonical_digest(plan) == retained["binding"]["plan"] and plan["profile"] == specs["profile"]
            and plan["claims"].keys() == retained["claims"].keys(), "wrong structured transfer plan")
    evidence = {}
    for key, claim in plan["claims"].items():
        row = profile["definitions"][key]
        spec = specs["roots"].get(key)
        require(claim["definition"] == canonical_digest(row) and
                (spec is None or (spec["name"] == claim["name"] and spec["unit"] == claim["unit"])),
                "different transfer definition " + key)
        evidence[key] = [dict(property="structured-transfer", outcome="conditional", law=claim["law"],
                              profile=profile["id"], definition=claim["definition"],
                              operation=canonical_digest(spec) if spec else None,
                              assumptions=retained["assumptions"], theorem=retained["claims"][key],
                              receipt=root.name + "/report.json", digest=digest)]
    return evidence


def remaining(key, row, profile, invocations, spec, fact):
    """Classify the obligations exposed after the typed transfer check."""
    claim = transfer_claim(key, row, fact["law"])
    require(fact["definition"] == canonical_digest(row) and fact["profile"] == profile and
            fact["operation"] == (canonical_digest(spec) if spec else None) and
            fact["outcome"] == "conditional" and fact["theorem"] == theorem_name(profile, invocations, key, claim)
            and fact["assumptions"] and fact["digest"], "invalid structured claim " + key)
    if row["kind"] in CONSTRUCTORS:
        require(fact["law"] == {"kind": "constructor"} and not row["uses"], "unexpected constructor dependency")
        if spec:
            expected = (f"Construct {row['name']} with exactly the supplied fields in declaration order. "
                        "Projecting them recovers the moved arguments.")
            require(spec["law"] == "constructor" and spec["success"] == expected and not spec["effects"]
                    and not spec["errors"] and spec["mode"] == "synchronous" and spec["progress_if"] == ["local"],
                    "changed constructor promise " + key)
            return None, "conditional", "Constructor source law checked. Emitted instances remain separate."
    else:
        require(fact["law"] == LAWS[row["name"]], "different structured law " + key)
        if fact["law"]["kind"] == "project":
            return "borrow", "unproved", "Field and variant checked. Borrow validity remains a premise."
        if row["uses"]:
            return "constant", "unproved", "Field bits checked. Constant provider verification remains open."
    return "law", "unproved", "Typed transfer checked. The enclosing operation law remains open."
