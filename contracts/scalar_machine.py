"""Live locations for the selected production LLVM values in release ELF functions.

These offsets are relative to each function symbol in its rustc codegen
unit. Each record names the LLVM input and the CPU locations on entry and
exit. Instructions are decoded and checked against LLVM by the verifier.
"""


def _bias(symbol, value, low, start, *, mask="rcx", constants=()):
    return dict(symbol=symbol, input=value, ranges=[(start, start+(3 if constants else 13))],
                constants=[(p, p+10) for p in constants], low=low, out=low, clobbers=[mask, low])


def _choose(symbol, first, last):
    return [_bias(symbol, "%_72", "r14", first), _bias(symbol, "%_122", "r12", 0x6CC),
            _bias(symbol, "%_171", "r13", last)]


def _floor(value, ranges, low, out, clobbers, *, private=(), frame=(), constants=()):
    return dict(symbol="20DriverConfigReporter6report", input=value, ranges=ranges,
                low=low, high="rdx", out=out, clobbers=clobbers, private=list(private),
                frame_stores=list(frame), constants=list(constants))


def release_sites(helpers):
    return {
        helpers["token-bias"]: [
            _bias("19with_computed_shard", "%token", "r14", 0x26),
            *_choose("10ReplicaSet6chooseNtNtC", 0x5D7, 0x766),
            *_choose("10ReplicaSet6chooseNtNtNt", 0x5E3, 0x75F),
            # The two iterator specializations share machine tails.
            # A hoisted mask must survive in the callee-saved register.
            _bias("18ReplicaSetIterator", "%_9", "rbx", 0x4CC, mask="r12", constants=[0x14]),
            _bias("18ReplicaSetIterator", "%_27", "rbx", 0x4CC, mask="r12", constants=[0x14, 0xF2]),
            _bias("18ReplicaSetIterator", "%_42", "rbx", 0x52E, mask="r15", constants=[0x510]),
            _bias("26ReplicasOrderedNTSIterator", "%_17", "rbx", 0x6C7),
            _bias("26ReplicasOrderedNTSIterator", "%_55", "rbx", 0x6C7),
        ],
        helpers["timeout-floor"]: [
            _floor("%_24.i", [(0x351, 0x36E)], "r10", "rdx", ["rax", "rdx"]),
            # The final OR is delayed past unrelated report construction.
            # Its inputs must survive in rbx and the spill at rsp+232.
            _floor("%_14.i", [(0x53B, 0x55F), (0xCC9, 0xCD4)], "rcx", "r15",
                   ["rax", "rbx", "rdx", "rsi", "r15"], private=[232]),
            _floor("%_33.i40", [(0x6B0, 0x6D8)], "r8", "rax", ["rax", "r8", "r9", "rdx"], frame=[(240, 1)]),
            _floor("%_27.i.i", [(0x12D, 0x153)], "rdi", "rsi", ["rax", "rcx", "rdi", "rdx", "rsi"], frame=[(32, 0)]),
            # Both reconnection limits use the same one constant in rcx.
            _floor("%_34.i.i", [(0x174, 0x18C)], "rdi", "rdx", ["rcx", "rax", "rdi", "rdx"],
                   constants=[(0x133, 0x138)]),
        ],
    }
