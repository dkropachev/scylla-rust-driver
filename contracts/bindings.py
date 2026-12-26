"""Tie each protocol theorem to the ordinary compiled bodies used to assess it."""

from cpp_contracts.rust_frontend.inventory import internal_call_sites
from cpp_contracts.shared.schema import canonical_digest

from ownership import DROP, POLL, STREAM
from synchronization import MODULE

ROUTER = "network::connection::RouterHandle::"
SPEC = "policies::speculative_execution::"
SLOTS = MODULE + "StreamSlots::"
ALLOCATE = SLOTS + "allocate"
RELEASE = SLOTS + "release"
COMPLETE = SLOTS + "complete"
SHUTDOWN = SLOTS + "fail_all"
ABORT = "network::connection::RouterGuard as std::ops::Drop>::drop"

HANDOFF = ((ROUTER + "send_request", ROUTER + "submit"), (ROUTER + "submit", SLOTS + "submit"),
           (SLOTS + "submit", ALLOCATE))
CLAIM = tuple((ALLOCATE, MODULE + helper) for helper in
              ("claim_bit", "won_claim", "stream_mask", "stream_id", "StreamSlots::slot"))
CLOSE = ((ABORT, SHUTDOWN), (SLOTS + "slot", SLOTS + "locate"))
DELIVER = ((COMPLETE, SLOTS + "locate"), (COMPLETE, RELEASE),
           (COMPLETE, MODULE + "OrphanageTracker::remove"))
CLEAR = ((RELEASE, MODULE + "clear_bit"), (RELEASE, MODULE + "stream_mask"))
POLLING = ((MODULE + POLL, MODULE + STREAM + "poll_response"),
           (MODULE + POLL, MODULE + STREAM + "release"), (MODULE + STREAM + "release", RELEASE),
           (MODULE + STREAM + "poll_response", SLOTS + "slot"))
CANCEL = tuple((MODULE + DROP, MODULE + target) for target in
               ("needs_orphan_tracking", "OrphanageTracker::insert", "StreamSlots::slot", "StreamSlots::release"))
LAUNCH = ((SPEC + "execute", SPEC + "reserve_retry"), (SPEC + "execute", SPEC + "can_be_ignored"))

# Each entry specifies the required compiler edges, concrete observations
# and remaining refinement obligations. None of the latter are axioms.
PROTOCOLS = {
    "capacity": (HANDOFF, ("request_paths", "live_awaits", "ownership_paths"),
                 "Tokio permit queue, service order, notification and closure semantics"),
    "response": (HANDOFF + CLAIM + CLOSE + DELIVER, ("request_paths", "live_awaits", "slot_loops", "slot_layout", "completion_paths",
                                                   "stream_order", "ownership_paths", "stream_model", "shutdown_publication"),
                 "transport matching and failure detection, slot identity and visibility"),
    "shutdown": (CLAIM + CLOSE, ("slot_loops", "slot_layout", "stream_order", "stream_model", "shutdown_publication"),
                 "OnceLock publication, cross-location visibility and mutex handoff"),
    "repoll": (POLLING + DELIVER + CLOSE, ("request_paths", "live_awaits", "ownership_paths", "completion_paths",
                                         "stream_order", "slot_loops", "slot_layout", "stream_model"),
               "runtime wake delivery, task identity and executor scheduling"),
    "cancellation": (CANCEL + DELIVER + CLEAR, ("ownership_paths", "completion_paths", "slot_loops", "slot_layout",
                                              "request_paths", "stream_order", "stream_model"),
                     "unwinding, final connection destruction and protocol generation matching"),
    "speculation": (LAUNCH, ("launch_order", "live_awaits"),
                    "select closure, fused timers, attempt accounting and saved values across polls"),
}


def bind_claims(progress, inventory, summary):
    profile, = [p for p in inventory["profiles"] if p["status"] == "extracted"]
    if (inventory["source_dirty"] is not False or summary["source_revision"] != inventory["source_revision"]
            or {c["theorem"] for c in progress["claims"]} != PROTOCOLS.keys()):
        raise ValueError("progress models require the selected ordinary revision and every protocol")
    cases = {row["target_id"]: row for suite in summary["suites"].values() for row in suite
             if row["role"] == "production"}

    def resolve(suffix):
        unit, = [u for u in profile["definitions"] if u["qualified_name"].endswith(suffix)]
        return unit

    records = []
    for claim in progress["claims"]:
        name = claim["theorem"]
        required, observations, gap = PROTOCOLS[name]
        definitions = {suffix: resolve(suffix) for pair in required for suffix in pair}
        edges = []
        for src, dst in required:
            caller, callee = definitions[src], definitions[dst]
            edges.append({"from": caller["target_id"], "to": callee["target_id"],
                          "sites": internal_call_sites(caller, callee)})
        checks = {key: {"digest": canonical_digest(summary[key]), "passed": summary[key]["passed"]}
                  for key in observations}
        bodies = {}
        for u in definitions.values():
            target = u["target_id"]
            body = {k: u[k] for k in ("qualified_name", "source", "unit_fingerprint", "annotation")}
            body["def_hash"] = u["source_receipt"]["def_hash"]
            if u["annotation"] == "ready":
                case = cases.get(target)
                body["contract"] = case
                body["passed"] = bool(case and case["passed"] and case["ordinary_build_match"]
                                      and case["function"] == u["qualified_name"])
            bodies[target] = body
        binding = {
            "profile": profile["id"], "inputs": profile["input_fingerprint"],
            "driver": summary["source_revision"], "verifier": summary["verifier_revision"],
            "model": progress["fingerprint"], "claim": canonical_digest(claim),
            "kernels": {t: progress["kernels"][t]["log_sha256"]
                        for t in (name, *claim["countermodels"].values()) if t in progress["kernels"]},
            "definitions": bodies, "edges": edges, "observations": checks, "remaining": gap,
        }
        passed = (progress["passed"] and all(e["sites"] for e in edges)
                  and all(c["passed"] for c in checks.values()) and all(b.get("passed", True) for b in bodies.values()))
        records.append(dict(claim, source_binding=binding, binding_fingerprint=canonical_digest(binding),
                            binding_status="checked" if passed else "unproved"))
    return records
