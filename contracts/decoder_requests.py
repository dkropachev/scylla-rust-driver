"""Decoder requests and receipt checks shared by the proof jobs and the standalone CI gate."""

import hashlib
import json
from pathlib import Path
import tomllib


ROOT = Path(__file__).resolve().parents[1]
PACKAGES = ["scylla", "scylla-cql", "scylla-cql-core", "scylla-macros"]
EXTENSIONS = ["scylla-cql/unstable-python-rs", "scylla-cql-core/unstable-python-rs"] + [
    "scylla/unstable-" + flag for flag in (
        "client-routes", "cpp-rs", "csharp-rs", "host-listener", "nodejs-rs",
        "python-rs", "reconnect-policy", "strong-consistency", "testing",
    )
]
DEFAULTS = ((False, ("scylla/default",)), (True, ()), (True, ("scylla/default",)))
SINGLE = ("scylla/openssl-010", "scylla/rustls-023", "scylla/metrics", "scylla/chrono-04")
PROFILES = ("dev", "release")
# The standalone gate cannot import the pinned verifier's exits module.
# Keep its library assumptions and theorem assignments explicit here.
EXIT_PREMISES = [
    "Pinned rustc and typed MIR lowering, including panic and overflow configuration.",
    "Pinned core arithmetic, Option, Result, panic and drop semantics.",
    "Global allocator reports failure or returns valid storage. Box failure terminates.",
    "Byte containers have exclusive ownership and non-panicking deallocation.",
]
WITNESSES = {
    "scylla_cql_core::frame::types::vint_flags": [8],
    "scylla_cql_core::frame::types::zig_zag_decode": [2**63],
}


def selected(space):
    # Reconstruct the expected axes from this checkout even when the gate
    # has no verifier installed. The worker also checks Cargo's actual graph.
    flags = set()
    for package in PACKAGES:
        cargo = tomllib.loads((ROOT / package / "Cargo.toml").read_text())
        flags.update(package + "/" + feature for feature in cargo.get("features", {}))
    axes = sorted(flags.difference(EXTENSIONS))
    if (space["axes"] != axes or space["requests"] != 1 << (len(axes) + 1)
            or not set(EXTENSIONS) <= flags or not set(SINGLE) <= set(axes)):
        raise ValueError("different stable Cargo domain for decoder requests")
    singles = [(True, (flag,)) for flag in SINGLE]
    return [*DEFAULTS, *singles, (True, tuple(axes))]


def requests(space):
    return [dict(defaults=defaults, features=list(features)) for defaults, features in selected(space)]


def request_key(request):
    # The verifier names each evidence directory by this canonical JSON digest.
    return hashlib.sha256(json.dumps(request, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def validate_matrix(matrix):
    """Require an independently checked member per request and profile before grouping."""
    if matrix["equivalent_default_decoders"] is not True:
        raise ValueError("clean and incremental decoder checks disagree")
    space = matrix["space"]
    expected = requests(space)
    if matrix["unexamined_requests"] != space["requests"] - len(expected):
        raise ValueError("incorrect unexamined decoder requests")
    members = {request_key(r): i for i, r in enumerate(expected)}
    for profile in PROFILES:
        if matrix["default"][profile].keys() != WITNESSES.keys():
            raise ValueError(f"changed {profile} default decoder laws")
    pending = {(p, key) for p in PROFILES for key in members}
    classes, manifests = {}, set()
    for row in matrix["builds"]:
        profile, key = row["profile"], request_key(row["request"])
        if (profile, key) not in pending:
            raise ValueError("unknown or duplicate decoder requests")
        pending.remove((profile, key))
        if (row["receipt"] != f"features/{key}/{profile}/report.json"
                or not row["manifest"] or row["manifest"] in manifests
                or row["outcome"] != "conditional" or not row["premises"]
                or row["claims"].keys() != WITNESSES.keys()):
            raise ValueError(f"missing or changed {profile} feature certificate")
        manifests.add(row["manifest"])
        for index, (name, witness) in enumerate(WITNESSES.items()):
            proof = row["claims"][name]
            replay = matrix["default"][profile][name]
            if (proof["mode"] != "safe" or proof["witness"] != witness
                    or proof["theorem"] != f"exits.allExits{index}" or row["premises"] != EXIT_PREMISES
                    or replay["status"] != "checked" or replay["source_correspondence"] != "replayed"
                    or replay["model_validity"] != "checked" or replay["premises"] != row["premises"]
                    or any(replay[k] != proof[k] for k in ("mode", "witness", "theorem"))):
                raise ValueError(f"changed {profile} decoder law or premises")
        # Only the three spelling variants may share a class, within one
        # profile. A single class shared across TLS providers is a regression.
        index = members[key]
        group = (profile, 0 if index < len(DEFAULTS) else index)
        if not row["class_id"] or classes.setdefault(group, row["class_id"]) != row["class_id"]:
            raise ValueError(f"conflicting {profile} default decoder classes")
    if pending:
        profile, key = min(pending)
        raise ValueError(f"missing feature certificate for {profile} {key}")
    if (len(set(classes.values())) != len(classes)
            or matrix["checked_classes"] != {p: len(expected) - len(DEFAULTS) + 1 for p in PROFILES}):
        raise ValueError("incorrect decoder class grouping")
