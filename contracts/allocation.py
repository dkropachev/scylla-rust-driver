"""Check the finite bitmap search separately from queue and response progress."""

from pathlib import Path

from cpp_contracts.shared.schema import canonical_digest
from cpp_contracts.verification.temporal import ProgressClaim, verify_progress_model
from request_evidence import ROOT, inspect_request

RULE = "On a lost RMW the next local word is the bitwise union of both observations."
SERVICE = "The live task continues taking steps and each enabled scan operation finishes."
CLAIMS = (
    ProgressClaim("advances", "Each lost claim strictly advances the first clear bit.",
                  {"retry": RULE}, {"retry": "alternating"}),
    ProgressClaim("scan_bound", "Every scan prefix has at most 33,280 transitions.",
                  {"retry": RULE, "layout": "512 words of 64 bits in increasing order."},
                  {"retry": "alternating"}),
    ProgressClaim("scan", "The search reaches a successful claim or the end of the bitmap.",
                  {"retry": RULE, "service": SERVICE},
                  {"retry": "alternating", "service": "no_service"}),
)


def verify_scan(driver, layout, lock, output, tools):
    here = Path(__file__).parent
    stream = ROOT / "scylla/src/network/connection/stream_slots.rs"
    model = verify_progress_model(
        here / "Allocation.antt", CLAIMS, lock, output, tools,
        context=(stream, here / "slot_loops.py", here / "request_evidence.py", Path(__file__)),
    )
    # inspect_request binds both retry operands, iterator progression, the
    # mask and win predicate, actual Acquire RMW, permit drop and publication.
    binding = {}
    if layout["passed"] and layout["words"] == 512 and layout["checked_ids"] == 32768:
        facts = inspect_request(driver)
        binding = {"checks": facts["checks"], "source_revision": driver["source_revision"],
                   "layout": canonical_digest(layout)}
    return {"passed": bool(binding) and model["passed"], "model": canonical_digest(model),
            "claims": model["claims"], "binding": binding,
            "source_correspondence": "checked" if binding else "unsupported"}
