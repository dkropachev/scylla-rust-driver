"""Bind public names and generated trait methods to compiler-selected providers."""

from collections import defaultdict
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from cpp_contracts.shared.schema import canonical_digest
from cpp_contracts.verification.origins import verify_origins
from cpp_contracts.verification.transfer import certificate_digest

from async_paths import require
from connection_setup import HERE, LOCK, TOOLS

DESERIALIZE = 'Macro(Derive, "DeserializeRow")'
PROVIDERS = {DESERIALIZE: "scylla_macros::deserialize_row_derive"}
ROW = "scylla_cql_core::serialize::row::"
DEFAULTS = {
    "scylla_cql_core::frame::types::Consistency": ("LocalQuorum", "Use LocalQuorum."),
    "scylla::routing::partitioner::PartitionerName": ("Murmur3", "Select Murmur3."),
    "scylla::network::connection::stream_slots::SlotState": ("Free", None),
}


def generated_laws():
    laws = {}
    for enum, (variant, _) in DEFAULTS.items():
        crate, path = enum.split("::", 1)
        laws[f"{crate}::<{path} as std::default::Default>::default"] = dict(
            kind="variant", enum=enum, variant=variant, macro='Macro(Derive, "Default")')
    for arity in range(17):
        args = ", ".join(f"T{n}" for n in range(16 - arity, 16))
        receivers = ["()", "[u8; 0]"] if not arity else ["(" + args + (",)" if arity == 1 else ")")]
        generator = "impl_tuple" if arity else "impl_serialize_row_for_unit"
        for receiver in receivers:
            laws[f"scylla_cql_core::<{receiver} as serialize::row::SerializeRow>::is_empty"] = dict(
                kind="empty", arity=arity, macro=f'Macro(Bang, "{generator}")',
                chain=[ROW + generator] + ([ROW + "impl_tuples"] * (17 - arity) if arity else []))
    return laws


def aliases(profile):
    """Promises are independent of the consumer's preferred rustc display paths."""
    names = {}
    for line in (HERE / "public_aliases.tsv").read_text().splitlines():
        module, provider, kind, members = line.split("\t")
        for member in members.split():
            alias, _, target = member.partition("=")
            key = module + "::" + alias
            require(key not in names, "overlapping public alias " + key)
            names[key] = (provider + "::" + (target or alias), kind)
    unit, = [u for u in profile["invocations"].values() if u["crate_name"] == "scylla"]
    if "openssl-010" in unit["features"]:
        names["TypeNS:scylla::client::session::OpenSsl010Config"] = (
            "scylla::network::tls::openssl::OpenSsl010Config", "Struct")
    return names


def check_law(law, spec):
    if law["kind"] == "empty":
        expected, family = "True exactly when this row supplies no values.", "SerializeRow"
    else:
        _, expected = DEFAULTS[law["enum"]]
        family = law["enum"].split("::")[-1]
    if expected is None:
        require(spec is None, "private slot now requires a public contract")
        return
    require(spec and spec["success"] == expected and spec["law"] == family and spec["mode"] == "synchronous"
            and spec["progress_if"] == ["local"] and not spec["effects"] and not spec["errors"],
            "different generated operation promise " + family)


def prove(profile, specs, output, validate, *, tools=TOOLS):
    """Replay the entire alias and expansion inventory, including private definitions."""
    from test_provider_bindings import controls

    root = output / ("origins-" + profile["id"])
    public = specs["roots"]
    promises, laws = aliases(profile), generated_laws()

    def verify(destination):
        return verify_origins(profile, promises, laws, LOCK, destination, tools, contracts=public, providers=PROVIDERS)

    if validate:
        report = json.loads((root / "report.json").read_text())
        with TemporaryDirectory() as directory:
            fresh = Path(directory) / root.name
            require(certificate_digest(root, report, "origins") ==
                    certificate_digest(fresh, verify(fresh), "origins"), "different provider certificate")
    else:
        report = verify(root)
    digest = certificate_digest(root, report, "origins")
    plan = json.loads((root / "spec.json").read_text())
    require(report["binding"]["plan"] == canonical_digest(plan) and profile["id"] == plan["profile"] == specs["profile"]
            and report["claims"].keys() == plan["methods"].keys() | plan["aliases"].keys(),
            "incomplete provider certificate")
    receipt = dict(profile=profile["id"], digest=digest, receipt=root.name + "/report.json")
    indexed = defaultdict(list)
    for name, binding in plan["aliases"].items():
        key = binding["target"]
        require(binding["contract"] == canonical_digest(public[key]) and binding["binding"] in public[key]["exports"],
                "unbound alias " + name)
        indexed[key].append(dict(alias=name, provider=binding["path"], theorem=report["claims"][name],
                                 unit=binding["unit"], definition=binding["provider"]))
    for key, method in plan["methods"].items():
        check_law(method["law"], public.get(key))

    summary = dict(**receipt, aliases=len(plan["aliases"]), methods=len(plan["methods"]),
                   expanded=len(plan["expansions"]), sites=len(plan["sites"]), providers=len(plan["macros"]),
                   assumptions=report["assumptions"], claims=report["theorem"],
                   generator_correctness=report["generator_correctness"], emitted_instances=report["emitted_instances"],
                   rejected=controls(profile, promises, laws, public, plan))
    return (plan, indexed, public, receipt, report), summary


def attach(row, evidence):
    plan, indexed, public, receipt, report = evidence
    boundary = row["category"] == "boundary"
    key = row["owner"] if boundary else row["id"]
    if boundary and row["kind"] == "expansion":
        frames = [site for site in plan["expansions"][key]["stack"]
                  if plan["sites"][site]["kind"] == row["name"] and
                  plan["sites"][site]["macro"] not in plan["macros"]]
        require(frames and row["blocker"] == "macro", "missing external expansion " + key)
        row["origin"] = dict(**receipt, sites=frames, provider_law="unproved")
        return
    if boundary and row["kind"] != "reexport":
        return
    if key in indexed:
        row["reexports"] = dict(**receipt, bindings=indexed[key])
    if row["blocker"] == "export":
        require(key in indexed and public[key]["mode"] == "alias" and
                public[key]["identity"] == "Same target type, trait or module with no runtime action.",
                "unproved alias " + key)
        row.update(unit=indexed[key][0]["unit"], previous_blocker="export", blocker=None, outcome="conditional",
                   reason="Rustc resolves this name to the promised declaration. No runtime action.")
        row["claims"] = [dict(property="public identity", outcome="conditional", **receipt,
                              assumptions=report["assumptions"], target=key)]
        return
    if key in plan["macros"]:
        row["provider"] = dict(**receipt, **plan["macros"][key], generator_correctness="unproved")
    if key not in plan["expansions"]:
        return
    expansion = plan["expansions"][key]
    deps = {plan["sites"][site]["macro"] for site in expansion["stack"]} & plan["macros"].keys()
    require(deps <= set(row["dependencies"]), "missing macro provider dependency " + key)
    row["origin"] = dict(**receipt, owner=expansion["owner"], definition=expansion["definition"],
                         contract=expansion["contract"], providers=sorted(deps))
    if key in plan["methods"]:
        require(not row["claims"] and row["blocker"], "overlapping generated claim " + key)
        row["claims"] = [dict(property="generated return", outcome="conditional", **receipt,
                              law=plan["methods"][key]["law"], theorem=report["claims"][key],
                              assumptions=report["assumptions"])]
        row.update(previous_blocker=row["blocker"], blocker=None, outcome="conditional",
                   reason="Source return checked. Provider and emitted code obligations remain separate.")
