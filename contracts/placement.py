"""Check snapshot safety, plan exhaustion and production paths independently."""

from cpp_contracts.shared.schema import canonical_digest
from cpp_contracts.verification.temporal import (
    ModelClaim, ProgressClaim, verify_progress_model, verify_safety_model,
)

from placement_evidence import HERE, inspect_placement
from test_placement import controls


def safety(theorem, conclusion, premise, negative):
    return ModelClaim(theorem, conclusion, {"input": premise}, {"input": negative})


KEY = "Successful non-null binding, ascending distinct bind indices, a permutation of sequence slots, each length below 65536."
FEED = ("Successful feeds preserve byte order, consume complete 16-byte prefixes and finalize once "
        "on the short remainder. The total length fits usize.")
PAIRS = "Stable host identity, explicit hints before unknown shards, set insertion with exact pair equality."
VECTOR = "The encoded (-17_i32, [129_u8; 8]) key, a full block and two signed-tail positions."
RING = "Finite sorted endpoints. The lower bound is the first endpoint at or above the biased query."
SNAPSHOT = "The two-DC ring in Placement.antt, LWT, RF two per DC, connected hosts, local preference and fixed rotation."
NTS = "Finite DC-filtered ring, stable host IDs and racks, remaining RF and repeat allowance from metadata."
POLICY = "Accurate snapshot eligibility, replica membership and connectivity labels. Connected implies enabled."
FINITE = "One pick, one fallback, at most R candidates per replica group and N per node group. No iterator replenishment."
SERVICE = "Continued demand. Each finite iterator step, allocation, lock, observation and RNG call returns normally."
SAFETY = (
    safety("ordered", "A reordered two-component bind produces components in key order.", KEY, "reverse_order"),
    safety("recover", "Writes to other slots preserve each indexed component.", KEY, "reverse_order"),
    safety("framing", "Length, payload and zero callbacks reconstruct the composite bytes.", KEY, "reverse_order"),
    safety("streaming", "Every complete stream has the whole-input Murmur3 word.", FEED, "dropped_block"),
    safety("key_token", "Hashing the scattered component stream gives the composite token.", KEY + " " + FEED, "reverse_order"),
    safety("tails", "Check all tail lengths after five or six complete blocks.",
           "Nine reverse-bound components with a 0..15-byte final value.", "dropped_block"),
    safety("cdc_prefix", "Every suffix preserves the CDC token.", "Eight valid prefix bytes.", "short_prefix"),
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
    safety("capacity", "A valid selection never exceeds the remaining RF.", NTS, "excess_factor"),
    safety("zero_factor", "A zero-factor DC contributes no primary or fallback replica.", SNAPSHOT.replace("RF two per DC", "RF zero in eu"), "invalid_primary"),
    safety("placement", "Compute the ordered owners and local plan from the encoded key.", SNAPSHOT, "reverse_order"),
    safety("rotations", "Each rotation keeps the ordered local owners first.",
           SNAPSHOT.replace("fixed rotation", "any local rotation"), "bypass_locality"),
    safety("reserved", "Recording a replica permanently reserves its exact pair and host marker.", PAIRS, "mixed_pair"),
    safety("distinct_hint", "Recording one explicit shard leaves other hints unchanged.", PAIRS, "host_only"),
    safety("suppress", "Every possible repeat of the first resolved target is filtered.",
           "Stable host identity and retained first resolved shard.", "mixed_pair"),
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
