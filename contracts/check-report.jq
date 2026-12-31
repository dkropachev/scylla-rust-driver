# Validate and summarize a sealed source report in a single pass.
if length == 1 then .[0] else error("Expected exactly one verification report") end |
if .unproved_count == 0 and .unsupported_count == 0 and
   .violated_count == 0 and .tool_error_count == 0 and
   (.verdicts | type == "array" and length > 0) and
   .target_count == (.verdicts | length) and
   .target_count == (.proved_count + .conditional_count) and
   all(.verdicts[]; (.proof_status == "proved" or .proof_status == "conditional") and
                    .antt_receipt.dual_kernel.terminal_passed == true and
                    .antt_receipt.allow_axioms_used == false and
                    .antt_receipt.allow_holes_used == false and
                    ($ARGS.named.deps == true or
                     all(.active_boundaries[]; .boundary_id != "mir-exits-unwind-cleanup-only" and
                                                .boundary_id != "public-api-unwind-cleanup-only")) and
                    .progress.outcome != "violated" and
                    .progress.discharged_by_safety == false)
then
  {suite, profile, overall_status, target_count, proved_count, conditional_count,
   unsupported_count, unproved_count, violated_count, tool_error_count, receipt_sha256}
else
  error("Invalid verification counts or progress evidence for \(.suite) (\(.profile))")
end
