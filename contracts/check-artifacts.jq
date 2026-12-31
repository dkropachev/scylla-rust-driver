# The certificate covers aggregate counts. An eligible function still
# needs a correspondence proof before it can earn executable credit.
.kind == "rust-m2-artifact-accounting-receipt" and
.schema_version == 1 and .package == $pkg and
([.profiles[].profile] | sort) == ["rust-dev", "rust-release"] and
all(.profiles[];
    .total_mir_functions > 0 and .llvm_ir_files > 0 and .rlib_object_members > 0 and
    .executable_unproved_341 == .total_mir_functions and
    .candidate_ceiling == ([(.eligible_acyclic_leaves + .eligible_acyclic_unwind_leaves +
                              .eligible_bounded_loops + .eligible_coroutine_frames),
                            ([.x86_decoded_functions, .llvm_defined_functions] | max)] | min)) and
.total_candidate_ceiling == ([.profiles[].candidate_ceiling] | add) and
.total_unproved_341 == ([.profiles[].total_mir_functions] | add) and
.antt_receipt.dual_kernel.terminal_passed == true and
(.antt_receipt.dual_kernel.shown_theorems | index("rust_m2_cert.rust_m2_executable_accounting_ok") != null)
