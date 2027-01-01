# Every theorem must appear in a successful kernel run for this target.
def checked_receipts:
  (.conjunct_receipts // []) as $extra |
  ([.antt_receipt] + $extra) as $checks |
  ($extra | type == "array") and
  all($checks[]; .verdict == "passed" and .dual_kernel.terminal_passed == true and
                 .allow_axioms_used == false and .allow_holes_used == false and
                 (.dual_kernel.shown_theorems | type == "array" and length > 0)) and
  (.theorem_names | type == "array" and length > 0) and
  ((.theorem_names - [$checks[].dual_kernel.shown_theorems[]]) | length == 0);
