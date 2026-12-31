# Require a distinct, successful compilation and expanded MIR proof for
# every supported derive and probe. Extra probes must also pass.
def required:
  ["DeserializeRow", "DeserializeValue", "SerializeRow", "SerializeValue"][] as $derive |
  ["hygiene_shadow", "strict_lints", "raw_idents", "lifetimes_and_cow",
   "self_and_generics", "attr_combinations"][] as $probe |
  [$derive, $probe];

[.outcomes[] | [.derive_name, .probe]] as $seen |
.expanded_mir_requested == true and .overall_passed == true and
.failed_probes == 0 and .passed_probes == .total_probes and
.total_probes == ($seen | length) and
.total_probes == ($seen | unique | length) and
([required] - $seen | length) == 0 and
all(.outcomes[];
    .passed == true and
    (.expanded_mir |
     .target_count > 0 and .target_count == (.verdicts | length) and
     .target_count == (.proved_count + .conditional_count) and
     .violated_count == 0 and .unproved_count == 0 and
     .unsupported_count == 0 and .tool_error_count == 0 and
     all(.verdicts[];
         (.proof_status == "proved" or .proof_status == "conditional") and
         .antt_receipt.dual_kernel.terminal_passed == true and
         .antt_receipt.allow_axioms_used == false and
         .antt_receipt.allow_holes_used == false and
         .progress.outcome != "violated" and .progress.discharged_by_safety == false and
         all(.active_boundaries[]; .boundary_id != "mir-exits-unwind-cleanup-only" and
                                   .boundary_id != "public-api-unwind-cleanup-only"))))
