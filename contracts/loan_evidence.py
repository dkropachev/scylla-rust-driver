"""Bind Rust loan prefixes and independent marker obligations in each compiler profile."""

from collections import Counter
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from cpp_contracts.rust_frontend.loans import check_delegate, check_prefix, copy_implementations
from cpp_contracts.shared.schema import canonical_digest
from cpp_contracts.verification.loans import verify_loans
from cpp_contracts.verification.transfer import certificate_digest

from async_paths import require
from connection_setup import LOCK, TOOLS

METADATA = "scylla::cluster::metadata::update::PartialMetadataChanges::"
PEERS = METADATA + "merge_peers"
SCHEMA = METADATA + "merge_schema_update"
ROUTES = METADATA + "merge_client_routes_update"
REQUEST = "scylla_cql::frame::SerializedRequest::get_data"
CART = "frame::response::result::self_borrowed_metadata::BytesWrapper"
DEREF = f"scylla_cql::<{CART} as std::ops::Deref>::deref"
CLONE = f"scylla_cql::<{CART} as std::clone::Clone>::clone"
TRIVIAL = "std::clone::TrivialClone"
STABLE = "stable_deref_trait::StableDeref"
CLONEABLE = "yoke::CloneableCart"
YOKEABLE = "yoke::Yokeable"
BYTES = ("bytes 1.12.2 Deref does not panic and preserves the initialized view, address and provenance "
         "through moves and shared operations. Clone retains an owning share of exactly that view.")
DROPS = "The old field's destructor returns normally without affecting sibling fields or the pending value."


def named(profile):
    selected = (PEERS, SCHEMA, ROUTES, REQUEST, CLONE, DEREF)
    rows = [(r["name"], k) for k, r in profile["definitions"].items() if r["name"] in selected]
    require(len(rows) == len(selected) and dict(rows).keys() == set(selected), "missing loan adapter")
    return dict(rows)


def metadata(key, row):
    plan = check_prefix(key, row)
    moved, write = plan["accesses"]
    require(plan["stop"] == "normal return after drop" and plan["result"] == "unit"
            and (moved["action"], moved["argument"]) == ("move", 2)
            and write["argument"] == 1 and write["action"] == "write" and write.get("replaces")
            and write["fields"] == [".peers"] and write["value"] == {"Some": {"argument": 2}}
            and write["mode"] == "unique" and not row["boundaries"]["calls"],
            "wrong metadata replacement")
    # Linux x86-64, locked profiles. Rust reorders the second declared
    # field before both maps. Check all three independently of the path.
    fields = row["loans"]["arguments"][0]["layout"]["fields"]
    require([(f["field"], f["offset"], f["size"]) for f in fields] ==
            [(".client_routes_updates", 24, 48), (".peers", 0, 24), (".schema", 72, 48)],
            "different metadata layout")


def adapter(key, row):
    name = row["name"]
    if name == REQUEST:
        provider = ("alloc", "<std::vec::Vec<T, A> as std::ops::Index<I>>::index")
        binding = check_delegate(key, row, ".data", provider, full=True)
        require(binding["argument"]["type"] == "std::vec::Vec<u8>", "wrong serialized buffer type")
        return binding
    require(name in {CLONE, DEREF}, "unexpected buffer method")
    provider = ("bytes", "<bytes::Bytes as " + ("std::clone::Clone>::clone" if name == CLONE
                                                 else "std::ops::Deref>::deref"))
    binding = check_delegate(key, row, ".inner", provider, clone=name == CLONE)
    require(binding["argument"]["type"] == "bytes::Bytes", "wrong wrapper type")
    return binding


def providers(profile, unit):
    imports = profile["invocations"][unit]["imports"]
    pinned = {}
    for crate, version in (("bytes", "1.12.2"), ("stable_deref_trait", "1.2.1"), ("yoke", "0.8.4")):
        packages = {a["package_id"] for a in profile["artifacts"] if a["crate"] == crate}
        expected = "registry+https://github.com/rust-lang/crates.io-index#" + crate + "@" + version
        selected = [v for k, v in imports.items() if k.endswith(":" + crate)]
        require(packages == {expected} and len(selected) == 1, "unexpected provider " + crate)
        pinned[expected] = selected[0]
    return pinned


def markers(profile, names):
    """Match methods by emitting unit and nominal ADT, even without a direct caller."""
    rows = profile["definitions"]
    copies = copy_implementations(profile)
    wrapper = rows[names[DEREF]]
    unit, adt = wrapper["unit"], wrapper["loans"]["arguments"][0]["layout"]["adt"]
    require(adt and rows[names[CLONE]]["unit"] == unit and rows[names[CLONE]]["loans"]["result_adt"] == adt,
            "different buffer wrapper")
    links = {}
    required = Counter({STABLE: 1, CLONEABLE: 1, YOKEABLE: 1})
    tracked = Counter()
    for impl in profile["unsafe_impls"]:
        key = "impl:" + impl["id"]
        name = impl["name"]
        if name == TRIVIAL:
            method = copies.pop((impl["unit"], impl["self_adt"]), None)
            require(method and impl["crate"] == "core", "missing copy-only Clone")
            links[key] = [method]
        elif name in required:
            tracked[name] += 1
            require(impl["unit"] == unit and impl["crate"] == name.split("::")[0], "different marker owner")
            if name != YOKEABLE:
                require(impl["self_adt"] == adt and impl["type"] == CART, "wrong marker type")
                links[key] = [names[DEREF]] if name == STABLE else [names[DEREF], names[CLONE]]
            else:
                require(impl["type"] == CART.removesuffix("BytesWrapper") + "ResultMetadataWrapper<'static>",
                        "wrong lifetime-erasing wrapper")
    require(tracked == required and not copies, "missing or duplicate unsafe implementation")
    return links


def prove(profile, selected, output, validate=False, *, tools=TOOLS):
    rows = profile["definitions"]
    names = named(profile)
    links = markers(profile, names)
    pins = providers(profile, rows[names[DEREF]]["unit"])
    metadata(names[PEERS], rows[names[PEERS]])
    for name, field in ((ROUTES, ".client_routes_updates"), (SCHEMA, ".schema")):
        key = names[name]
        event, = check_prefix(key, rows[key])["accesses"]
        require(event["fields"] == [field] and event["action"] == "mut", "wrong merge input")
    delegates = {names[name]: adapter(names[name], rows[names[name]]) for name in (REQUEST, DEREF, CLONE)}
    keys = set(selected) | set(names.values()) | {k for methods in links.values() for k in methods}
    root = output / ("loans-" + profile["id"])
    if validate:
        report = json.loads((root / "report.json").read_text())
        with TemporaryDirectory() as work:
            fresh = Path(work) / root.name
            proof = verify_loans(profile, keys, LOCK, fresh, tools)
            require(certificate_digest(root, report, "loans") == certificate_digest(fresh, proof, "loans"),
                    "changed loan certificate")
    else:
        report = verify_loans(profile, keys, LOCK, root, tools)
    plan = json.loads((root / "spec.json").read_text())
    digest = certificate_digest(root, report, "loans")
    require(canonical_digest(plan) == report["binding"]["plan"]
            and plan["claims"].keys() == report["claims"].keys()
            and plan["claims"].keys() | plan["open_sites"].keys() == keys,
            "incomplete loan evidence")
    common = dict(profile=profile["id"], invocations=plan["invocations"], digest=digest,
                  receipt=root.name + "/report.json", theorem=report["theorem"], outcome="conditional")
    evidence = {}
    for key, claim in plan["claims"].items():
        require(claim == check_prefix(key, rows[key]), "different loan path")
        fact = dict(common, property="loan-access", definition=claim["definition"], stop=claim["stop"],
                    steps=claim["steps"], accesses=claim["accesses"], geometry=report["claims"][key],
                    assumptions=list(report["assumptions"]))
        fact["rules"] = ["loans.access", "loans.separate"]
        if any(e["action"] == "write" for e in claim["accesses"]):
            fact["rules"].append("loans.frame")
        if key in delegates:
            fact["rules"].append("loans.cart" if key == names[CLONE] else "loans.buffer")
            fact["delegation"] = delegates[key]
            fact["assumptions"].append("The pinned alloc Vec RangeFull index returns its exact live initialized slice."
                                       if key == names[REQUEST] else BYTES)
        if any(e.get("replaces") for e in claim["accesses"]):
            fact["assumptions"].append(DROPS)
        evidence[key] = [fact]
    for impl in profile["unsafe_impls"]:
        key = "impl:" + impl["id"]
        if key in links:
            methods = links[key]
            require(all(k in evidence for k in methods), "marker without checked implementation")
            extras = (dict(rules=["loans.copied"]) if impl["name"] == TRIVIAL
                      else dict(rules=["loans.cart", "loans.buffer"], providers=pins))
            evidence[key] = [dict(common, property="loan-marker", definition=canonical_digest(impl),
                                  methods=methods, assumptions=evidence[methods[0]][0]["assumptions"], **extras)]
    return evidence, dict(certificate=digest, checked_accesses=len(plan["claims"]), selected=len(keys),
                          no_prefix=len(plan["open_sites"]), stops=Counter(v["stop"] for v in plan["claims"].values()),
                          implementations=len(links), open_implementations=len(profile["unsafe_impls"]) - len(links))


def validate_join(profile, claims, invocations):
    """Reject substituted owners, methods and paths before changing any ledger row."""
    accesses = {key: fact for key, facts in claims.items() for fact in facts
                if fact.get("property") == "loan-access"}
    impls = {"impl:" + i["id"]: i for i in profile["unsafe_impls"]}
    if not accesses and not claims.keys() & impls.keys():
        return
    links = markers(profile, named(profile))
    require(claims.keys() & impls.keys() == links.keys(), "missing marker proof")
    for key in accesses.keys() | links.keys():
        facts = [f for f in claims[key] if f.get("property") in {"loan-marker", "loan-access"}]
        require(len(facts) == 1, "duplicate or missing loan claim")
        fact, = facts
        raw = impls[key] if key in impls else profile["definitions"][key]
        require(fact["profile"] == profile["id"] and fact["invocations"] == invocations
                and fact["definition"] == canonical_digest(raw) and fact["outcome"] == "conditional"
                and fact["assumptions"] and fact["theorem"].startswith("loans.checked_") and fact["digest"],
                "invalid loan identity " + key)
        if key in links:
            require(len(claims[key]) == 1 and fact["property"] == "loan-marker" and links[key] == fact["methods"]
                    and all(accesses[k]["digest"] == fact["digest"] for k in links[key]),
                    "wrong marker binding")
        else:
            plan = check_prefix(key, raw)
            require(fact["geometry"] and all(fact[k] == plan[k] for k in ("steps", "stop", "accesses")),
                    "different access proof " + key)
            if "delegation" in fact:
                require(fact["delegation"] == adapter(key, raw), "different delegated path")


def remaining(row, cause, fact):
    if "delegation" in fact:
        return "external", "Normal buffer path checked. The provider contract remains a premise."
    if row["name"] == PEERS:
        return "drop", "Peer replacement preserves the two other fields on normal return. Check the old drop."
    if cause in ("place", "borrow") and fact["stop"] == "return" and not row["uses"]:
        return "law", "Argument accesses checked through return. Full functional law remains open."
    return cause, "Only the recorded accesses are checked. " + (row["lowering_error"] or "Other obligations remain.")
