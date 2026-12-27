"""Pure call requirements and provider equations for the ordinary driver builds."""

from collections import defaultdict
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from cpp_contracts.rust_frontend.external import external_index
from cpp_contracts.shared.schema import canonical_digest
from cpp_contracts.verification.external import verify_external
from cpp_contracts.verification.transfer import certificate_digest

from async_paths import require
from connection_setup import LOCK, TOOLS

CORE = dict(crate="core", features=None, crate_hash="f9658ec9cf0ed4b3f364c27057e12ba0",
            package_id="""sysroot:rustc 1.100.0-nightly (f7d782a3b 2026-08-19)
binary: rustc
commit-hash: f7d782a3be46d6bb4b9792fe69a61db389ba1769
commit-date: 2026-08-19
host: x86_64-unknown-linux-gnu
release: 1.100.0-nightly
LLVM version: 23.1.0""",
            files={"libcore-14b0ed2240a5ee9c.rmeta":
                   "27b018ff70fd139e36648d03d9c7614736edf26ff9295421bc92183756ef6458"})
TRACING = dict(crate="tracing_core", features=["std"],
               package_id="registry+https://github.com/rust-lang/crates.io-index#tracing-core@0.1.37",
               rust_sources="79f4570a5096b5d84b36276c0035ebfdcde64398142bbfa41eba48e741a04054")
SITE = "tracing::callsite::DefaultCallsite"
META = "&tracing::Metadata<'_>"
COUNT = "std::num::NonZero<u16>"
PTR = "*mut " + SITE
NEXT = "AtomicPtr<" + SITE + ">"
CONSTRUCTOR = SITE + "::new"
LENGTH = "core::slice::<impl [T]>::len"
GET = "std::num::NonZero::<T>::get"
WRAP = "core::num::<impl u64>::wrapping_add"


def value(output, op, *args):
    return dict(type=output, op=op, args=list(args))


def call(name, *args):
    return dict(call=name, args=list(args))


def pure(name, scope, inputs, result, expression, **identity):
    return dict(name=name, scope=scope, inputs=inputs, result=result, expression=expression,
                writes=[], errors=[], panic=False, unwind=False, progress="finite", **identity)


# Trusted source equations. Registration and any later atomic access are separate.
ASSUMPTIONS = {
    "null": pure("core::ptr::null_mut::<DefaultCallsite>", CORE, [], PTR, value(PTR, "null")),
    "byte": pure("AtomicU8::new", CORE, ["u8"], "AtomicU8", value("AtomicU8", "fresh", 0)),
    "pointer": pure("AtomicPtr::<DefaultCallsite>::new", CORE, [PTR], NEXT, value(NEXT, "fresh", 0)),
    "callsite": pure(CONSTRUCTOR, TRACING, [META], SITE,
                     value(SITE, "fields", call("byte", value("u8", "255")), 0,
                           call("pointer", call("null")), call("byte", value("u8", "0"))),
                     # The same tracing sources have distinct rustc target and type
                     # identities in dev with debug info, CI dev without it, and release.
                     targets={"b8736307db422037-997f83f958e4064": "198645996503235780424249318643876997339",
                              "fe5e1e84c46623e7-56b0baed5b87656a": "63834245047956353510349505394371027759",
                              "250ad35ae6bd9073-d64c616f7078ab6": "201091271623613083880399607656750544016"},
                     signature="fn(&'static tracing::Metadata<'static>) -> " + SITE, substitution="[]"),
    "get": pure(GET, CORE, [COUNT], "u16", value("u16", "positive", 0),
                targets={"6e81f41a5368a522-db38fa1c8f823e38": "198861315547167192177989783373425423106"},
                signature="fn(std::num::NonZero<u16>) -> u16", substitution="[u16]"),
    "len": pure(LENGTH, CORE, ["&[u8]"], "usize", value("usize", "extent", 0),
                targets={"6e81f41a5368a522-97a86e629424c5ac": "317124860672916129202854141815950800615"},
                signature="for<'a> fn(&'a [u8]) -> usize", substitution="[u8]"),
    "wrap": pure(WRAP, CORE, ["u64", "u64"], "u64", value("u64", "add-mod-2^64", 0, 1),
                 targets={"6e81f41a5368a522-b4c12119340661d8": "213392730225611110838768519925407763979"},
                 signature="fn(u64, u64) -> u64", substitution="[]"),
}

# What the caller needs, independently of the provider's call tree.
REQUIREMENTS = {
    (CONSTRUCTOR, "[]"): dict(summary="callsite", premises=["byte", "callsite", "null", "pointer"],
                                 result=value(
        SITE, "fields", value("AtomicU8", "fresh", value("u8", "255")), dict(type=META, arg=0),
        value(NEXT, "fresh", value(PTR, "null")), value("AtomicU8", "fresh", value("u8", "0")))),
    (GET, "[u16]"): dict(summary="get", premises=["get"], result=value("u16", "positive", dict(type=COUNT, arg=0))),
    (LENGTH, "[u8]"): dict(summary="len", premises=["len"], result=value("usize", "extent", dict(type="&[u8]", arg=0))),
    (WRAP, "[]"): dict(summary="wrap", premises=["wrap"], result=value("u64", "add-mod-2^64", dict(type="u64", arg=0),
                                                     dict(type="u64", arg=1))),
}


def prove(profile, output, validate, *, tools=TOOLS):
    """Rebuild provider obligations and replay even when validating retained evidence."""
    root = output / ("external-" + profile["id"])
    if validate:
        retained = json.loads((root / "report.json").read_text())
        with TemporaryDirectory() as work:
            fresh = Path(work) / root.name
            result = verify_external(profile, REQUIREMENTS, ASSUMPTIONS, LOCK, fresh, tools)
            require(certificate_digest(root, retained, "external") ==
                    certificate_digest(fresh, result, "external"), "different external certificate")
    else:
        retained = verify_external(profile, REQUIREMENTS, ASSUMPTIONS, LOCK, root, tools)
    digest = certificate_digest(root, retained, "external")
    plan = json.loads((root / "spec.json").read_text())
    require(canonical_digest(plan) == retained["binding"]["plan"] and plan["profile"] == profile["id"]
            and plan["claims"].keys() == retained["claims"].keys(), "wrong external plan")

    groups, uses = external_index(profile)
    # Preserve the dictionary once. Both the emitted instance and its
    # boundary link here, even if no caller has a public witness.
    group_file = root / "groups.json"
    if not validate:
        group_file.write_text(json.dumps(groups, sort_keys=True, separators=(",", ":")) + "\n")
    require(json.loads(group_file.read_text()) == groups, "different external groups")
    entries, credited, selected = {}, set(), set()
    by_owner = defaultdict(list)
    for key, occurrences in uses.items():
        owner, kind, name = key
        facts = []
        for use in occurrences:
            position = use["position"]
            if position is None or position < 0:
                continue
            site = f"{owner}:{position}"
            if site not in plan["claims"]:
                continue
            claim = plan["claims"][site]
            provider = claim["premises"][claim["summary"]]
            require(claim["site"]["name"] == name and provider["artifact"] == groups[use["group"]]["artifact"],
                    "wrong provider binding " + site)
            if kind == "call":
                selected.add(site)
            facts.append(dict(property="external-call", profile=profile["id"], site=site,
                              outcome="conditional", theorem=retained["claims"][site],
                              assumptions=sorted(claim["premises"]), digest=digest,
                              receipt=root.name + "/report.json"))
        if len(facts) == len(occurrences):
            credited.add(key)
        entries[key] = dict(external=occurrences, claims=facts)
        if kind == "function":
            entries[owner] = occurrences
        elif kind == "call":
            by_owner[owner].extend(occurrences)
    require(selected == plan["claims"].keys(), "missing external call consumer")
    return (entries, by_owner), dict(certificate=digest, assumptions=plan["assumptions"], groups=len(groups),
                         group_digest=canonical_digest(groups), uses=len(uses), checked_boundaries=len(credited),
                         sites=len(selected), open_boundaries=len(uses) - len(credited),
                         emitted_instances="unproved", providers="assumed", linkage="unproved"), plan


def attach(row, evidence):
    if row["blocker"] != "external":
        return
    entries, by_owner = evidence
    if row["category"] == "boundary":
        binding = entries.pop((row["owner"], row["kind"], row["name"]))
        row.update(binding)
        if len(binding["claims"]) == len(binding["external"]):
            row.update(previous_blocker="external", blocker=None, outcome="conditional",
                       reason="All direct uses checked under the listed provider assumptions.")
    elif row["category"] == "instance":
        row["external"] = entries.pop(row["id"])
    else:
        # Delegation checked by loan evidence still requires a provider law.
        # Link a marker through the actual methods that justify it.
        methods = row["claims"][0]["methods"] if row["category"] == "impl" else [row["id"]]
        require(methods and all(by_owner[k] for k in methods), "missing delegated external call")
        row["external_methods"] = {k: by_owner[k] for k in methods}
