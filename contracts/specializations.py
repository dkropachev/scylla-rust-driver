"""Attach typed copy and adapter proofs to the exact operations in a profile."""

from collections import Counter
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from cpp_contracts.shared.schema import canonical_digest
from cpp_contracts.verification.specialization import verify_specializations
from cpp_contracts.verification.transfer import certificate_digest

from async_paths import require
from connection_setup import LOCK, TOOLS
from test_specializations import controls


def prove(profile, output, validate=False, *, tools=TOOLS):
    folder = output / ("specializations-" + profile["id"])
    if validate:
        retained = json.loads((folder / "report.json").read_text())
        with TemporaryDirectory() as work:
            fresh = Path(work) / folder.name
            result = verify_specializations(profile, LOCK, fresh, tools)
            require(certificate_digest(folder, retained, "specialization") ==
                    certificate_digest(fresh, result, "specialization"), "changed specialization certificate")
    else:
        retained = verify_specializations(profile, LOCK, folder, tools)
    plan = json.loads((folder / "spec.json").read_text())
    require(canonical_digest(plan) == retained["binding"]["plan"] and plan["profile"] == profile["id"],
            "different specialization plan")
    summary = dict(profile=profile["id"], receipt=folder.name + "/report.json",
                   plan=folder.name + "/spec.json", digest=certificate_digest(folder, retained, "specialization"),
                   theorem=retained["theorem"], assumptions=retained["assumptions"],
                   checked_copies=sum("rule" in c for c in plan["copies"].values()),
                   copies=len(plan["copies"]), shims=len(plan["shims"]),
                   forwarded=sum("rule" in s for s in plan["shims"].values()),
                   open_shim_kinds=Counter(s["kind"] for s in plan["shims"].values() if "open" in s),
                   rejected=controls(profile, plan))
    return plan, summary


def attach(row, plan, summary):
    """Keep the dependency path and the first open obligation for each identity."""
    cause = row["blocker"]
    if cause not in {"generic", "instance", "shim"}:
        return
    # A shim for an external declaration also produces a boundary row.
    # The adapter and boundary refer to one copy, counted once in spec.json.
    key = row.get("owner", row["id"])
    section = {"generic": "generics", "instance": "copies", "shim": "shims"}[cause]
    require(key in plan[section], "missing specialization entry " + key)
    claim = plan[section][key]
    row["specialization"] = dict(profile=plan["profile"], section=section, key=key,
                                 path=summary["plan"], entry=canonical_digest(claim))
    if cause == "generic":
        row["reason"] = ("Compiler bounds recorded. A law for every admitted substitution remains open."
                         if claim["copies"] else
                         "No emitted copy. Downstream substitutions and the generic body remain open.")
        return
    if "open" in claim:
        row["reason"] = claim["open"]
        return
    row["claims"] = [*row["claims"], dict(
        property="typed-specialization" if cause == "instance" else "shim-forwarding",
        outcome="conditional", profile=plan["profile"], source=claim["source"],
        theorem=summary["theorem"], receipt=summary["receipt"], digest=summary["digest"],
        assumptions=summary["assumptions"])]
    row["outcome"] = "unproved"
    if cause == "instance":
        row["reason"] = "Definition, predicates and signature checked. Specialized behavior remains open."
    else:
        row["reason"] = ("Forwarding and cleanup checked. Target and destructor contracts remain open."
                         if claim["emitted"] else
                         "Forwarding checked. Target lacks a separate emitted copy in this unit.")
