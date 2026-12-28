"""Keep compiler correspondences, conditional safety and temporal claims distinct."""

import json
import re

from cpp_contracts.shared.schema import canonical_digest
from cpp_contracts.verification.temporal import (
    ModelClaim, ProgressClaim, verify_progress_model, verify_safety_model,
)

from async_paths import require
from cancellation_refinement import _inspect as inspect_cancellation
from request_evidence import wire_binding
from keyspace_evidence import ORDERED
from prepared_evidence import (
    BATCH, EXEC, HERE, MATCH, PARAMS, PUBLISH, binding, cache, comparison, decoding,
    dispatch, members, metadata, prepare, publication, recovery, select,
)
from test_prepared import controls


def safety(name, conclusion, **conditions):
    return ModelClaim(name, conclusion, {k: v[0] for k, v in conditions.items()},
                      {k: v[1] for k, v in conditions.items()})


QUERY = ("Exact text equality and successful preparation before publication.", "wrong_text")
EPOCH = ("Fresh epoch per worker switch. Stable keyspace during the preparation and lookup.", "stale_epoch")
TARGET = ("Successful targets agree on immutable ID and marker layout. Incompatible changes invalidate the ID.",
          "wrong_target")
CODEC = ("Each accepted cell round trips through the type-directed CQL codec.", "corrupt_cell")
ORDER = ("Pair each resolved value with the corresponding marker, including duplicate names.", "swapped")
TYPES = ("Reject wrong arity, missing markers and incompatible cells.", "ignored_type")
RETRY = ("Match the reported ID, require credit and compare the returned ID and complete bind layout.", "refusals")
CLAIMS = (
    safety("exclusive", "A granted driver USE excludes every live PREPARE and other USE on one connection.",
           admission=("A fair semaphore grants one of 32769 permits per PREPARE and all permits per USE. "
                      "Unsent cancellation returns only locally held access.", "shared_use"),
           retirement=("A submitted request owns access until its generation receives a matching reply or "
                       "the connection retires. Replies follow completed peer operations.", "early_release")),
    safety("valid", "Every live entry in an arbitrary publication and eviction history has its key's descriptor.",
           query=QUERY, target=TARGET),
    safety("agreement", "A hit retained past eviction agrees with preparation for the selected target.",
           query=QUERY, epoch=EPOCH, target=TARGET,
           owner=("Shared immutable fields remain live for the handle.", "borrowed")),
    safety("capacity", "Every prefix of publications respects the maximum entry count.",
           lock=("One writer, positive capacity and exact cardinalities.", "unlocked")),
    safety("binding", "Every accepted row preserves arity and marker order under the matching decoder.",
           order=ORDER, cell=CODEC, types=TYPES),
    safety("gates", "Accept the empty row only for the empty layout and reject the incompatible example.",
           types=TYPES),
    safety("named", "Removing consumed map names leaves only supplied names absent from the marker list.",
           names=("Exact name lookup and set removal for each marker.", "extra")),
    safety("negotiate", "No columns forces a full response. Omit the ID only on unextended connections.",
           negotiation=("Use the target connection's negotiated mode and a single snapshot.", "skipped_empty")),
    safety("columns", "The decoder uses the actual response layout even after another handle refreshes.",
           version=("Equal version identifiers imply equal result layouts.", "reused_version"),
           legacy=("Unversioned suppression requires stable columns.", "stale_result"),
           snapshot=("Decode against the request snapshot or overriding full columns.", "reread")),
    safety("reloaded", "Unversioned reprepare replaces even empty columns. Empty versioned refresh preserves columns.",
           version=("A versioned peer corrects an outdated version.", "reused_version"),
           legacy=("Discard stale unversioned columns after recovery.", "stale_result")),
    safety("authorized", "A resend agrees on both IDs and layout, has credit and is the first recovery.", retry=RETRY),
    safety("rebound", "Reusing the serialized bytes under the admitted new layout preserves the old marker meanings.",
           retry=RETRY, order=ORDER, cell=CODEC, types=TYPES),
    safety("member", "A batch recovery selects only an ID matching the server error.",
           member=("Iterate the original batch and skip unprepared text.", "wrong_member")),
)
PROGRESS = (
    ProgressClaim("credits", "Launch and reprepare costs conserve the shared budget, including failed prepares.",
                  {"credit": "Each attempt and each recovery debits the same request before proceeding."},
                  {"credit": "free_retry"}),
    ProgressClaim("finishes", "A live recovery loop with finite remaining resends eventually exits.",
                  {"finite": "One EXECUTE replay, or finite recoverable BATCH replies or credit.",
                   "service": "Live polls, notifications, callbacks, and each individual request resolve."},
                  {"finite": "unbounded", "service": "silent"}),
)


def verify_prepared(inventories, attempts, limits, lock, output, tools):
    units = select(inventories)
    revision = inventories[0]["source_revision"]
    dependencies = {}
    for name, evidence, roles in (("attempts", attempts, ("execute_raw_with_consistency", "batch")),
                                  ("limits", limits, ("execute_raw_with_consistency", "wire_batch"))):
        require(evidence["passed"] and evidence["binding"]["source_revision"] == revision
                and evidence["source_correspondence"] == "checked" and
                all(evidence["binding"]["sources"][role] == canonical_digest(units[method])
                    for role, method in zip(roles, (EXEC, BATCH), strict=True)), "different retry evidence")
        dependencies[name] = canonical_digest(evidence)
    # Join the exact ordered send to the slot, reader and drop checks. This
    # projection assumes the semaphore and matching-frame contracts. It does
    # not establish which binding a peer chose or when a caller publishes it.
    _, stream_units, _, _, ordering = inspect_cancellation(inventories[0])
    for role, name in ORDERED.items():
        require(stream_units[role]["source_receipt"] == units[name], "different ordered request source")
    _, header = wire_binding(inventories[0], inventories[1], stream_units["ordered_slots"])
    source = dict(revision=revision, dependencies=dependencies, ordering=dict(ordering, header=header),
                  bodies={k: canonical_digest(v) for k, v in units.items()},
                  cache=cache(units), publication=publication(units[PUBLISH]["effects"]),
                  preparation=prepare(units), rows=binding(units), matches=comparison(units[MATCH]["effects"]),
                  metadata=metadata(units[PARAMS]), decoding=decoding(units), recovery=recovery(units),
                  batch_member=members(units[BATCH]["coroutines"][0]),
                  execute=dispatch(units, EXEC), batch=dispatch(units, BATCH), mutations=controls(units))
    output.mkdir(parents=True, exist_ok=False)
    receipt = output / "source.json"
    receipt.write_text(json.dumps(source, indent=2, sort_keys=True) + "\n")
    context = [receipt, *(HERE / p for p in ("prepared.py", "prepared_evidence.py", "test_prepared.py",
                                              "prepared_sources.tsv", "async_paths.py", "keyspace_evidence.py",
                                              "cancellation_refinement.py", "request_evidence.py", "ownership.py",
                                              "slot_layout.py", "slot_loops.py", "synchronization.py", "progress_plan.py"))]
    reports = {}
    for package, model, claims, verify in (("safety", "Prepared", CLAIMS, verify_safety_model),
                                           ("progress", "Reprepare", PROGRESS, verify_progress_model)):
        path = HERE / (model + ".antt")
        names = {c.theorem for c in claims} | {n for c in claims for n in c.countermodels.values()}
        require(names == set(re.findall(r"^pub (\w+) :", path.read_text(), re.M)), "untracked preparation theorem")
        reports[package] = verify(path, claims, lock, output / package, tools, context=context)
    passed = all(r["passed"] for r in reports.values())
    return dict(passed=passed, source_revision=revision, source=canonical_digest(source),
                source_correspondence="checked normal paths", full_rust_refinement="unproved",
                mutations=len(source["mutations"]), models={k: canonical_digest(v) for k, v in reports.items()},
                claims=sum((v["claims"] for v in reports.values()), []))
