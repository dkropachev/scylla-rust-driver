"""Check snapshot safety, plan exhaustion and production paths independently."""

from cpp_contracts.shared.schema import canonical_digest
from cpp_contracts.verification.temporal import (
    ModelClaim, ProgressClaim, verify_progress_model, verify_safety_model,
)

from placement_evidence import HERE, inspect_placement
from test_placement import controls


def safety(theorem, conclusion, premise, negative):
    return ModelClaim(theorem, conclusion, {"input": premise}, {"input": negative})


KEY = "Successful non-null binding, ascending distinct bind indices, sequence 1 then 0, each length below 65536."
VECTOR = "The encoded (-17_i32, [129_u8; 8]) key, a full block and two signed-tail positions."
RING = "Finite sorted endpoints. The lower bound is the first endpoint at or above the biased query."
SNAPSHOT = "The two-DC ring in Placement.antt, LWT, RF two per DC, connected hosts, local preference and fixed rotation."
NTS = "Finite DC-filtered ring, stable host IDs and racks, remaining RF and repeat allowance from metadata."
POLICY = "Accurate snapshot eligibility, replica membership and connectivity labels. Connected implies enabled."
FINITE = "One pick, one fallback, at most R candidates per replica group and N per node group. No iterator replenishment."
SERVICE = "Continued demand. Each finite iterator step, allocation, lock, observation and RNG call returns normally."
SAFETY = (
    safety("ordered", "A reordered two-component bind produces components in key order.", KEY, "reverse_order"),
    safety("offset", "The nth offset advances to the bind index.", "Indices never precede the cursor.", "bad_offset"),
    safety("width", "Two unsigned bytes represent each accepted component length.", KEY, "too_wide"),
    safety("partition", "Derive the Murmur3 word and big-endian CDC token.", VECTOR, "reverse_order"),
    safety("min_token", "Normalize MIN except for incomplete CDC words.", "Use Token::new on complete words.", "no_normalization"),
    safety("hint", "The seven-shard hint is three with one ignored bit.", VECTOR, "wrong_hint"),
    safety("rotation", "Both pieces of the lap are in bounds.", RING, "skip_endpoint"),
    safety("inverse", "Every original index has a preimage.", RING, "skip_endpoint"),
    safety("wrap", "An insertion past the end wraps to the first host.", RING, "skip_endpoint"),
    safety("equal_endpoint", "A tie starts at the first equal endpoint.", RING, "skip_endpoint"),
    safety("selection", "Every selected host is eligible and fresh. Rack repeats spend budget.", NTS, "excess_repeat"),
    safety("capacity", "A valid selection never exceeds the remaining RF.", NTS, "excess_repeat"),
    safety("zero_factor", "A zero-factor DC contributes no primary or fallback replica.", SNAPSHOT.replace("RF two per DC", "RF zero in eu"), "excess_repeat"),
    safety("placement", "Compute the ordered owners and local plan from the encoded key.", SNAPSHOT, "reverse_order"),
    safety("eligible", "Only allowed, bucket-eligible candidates survive filtering.", POLICY, "bypass_locality"),
    safety("disabled", "No bucket admits a disabled host.", POLICY, "unchecked"),
    safety("no_targets", "Rejecting every candidate produces no targets.", SNAPSHOT, "unchecked"),
)
PROGRESS = (
    ProgressClaim("buckets", "All groups fit within 2 + 3R + 5N.", {"finite": FINITE}, {"finite": "replenished"}),
    ProgressClaim("finite", "Every prefix yields at most 2 + 3R + 5N targets.", {"finite": FINITE}, {"finite": "replenished"}),
    ProgressClaim("exhaust", "Continued consumption eventually observes None.",
                  {"finite": FINITE, "service": SERVICE}, {"finite": "replenished", "service": "stalled"}),
)


def verify_placement(driver, lock, output, tools):
    context = [HERE / name for name in ("placement.py", "placement_evidence.py", "placement_sources.tsv", "test_placement.py")]
    placement = verify_safety_model(HERE / "Placement.antt", SAFETY, lock, output / "safety", tools, context=context)
    progress = verify_progress_model(HERE / "PlanProgress.antt", PROGRESS, lock, output / "progress", tools, context=context)
    binding = inspect_placement(driver)
    negatives = controls(driver)
    return dict(passed=placement["passed"] and progress["passed"] and bool(negatives),
                safety=canonical_digest(placement), progress=canonical_digest(progress),
                claims=placement["claims"] + progress["claims"], binding=binding, negatives=negatives)
