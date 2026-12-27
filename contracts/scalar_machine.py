"""Live locations for the selected production LLVM values in release ELF functions.

These offsets are relative to each function symbol in its rustc codegen
unit. Each record names the LLVM input and the CPU locations on entry and
exit. Instructions are decoded and checked against LLVM by the verifier.
"""


def _bias(symbol, value, low, start, *, mask="rcx", constants=(), copy=None):
    site = dict(symbol=symbol, input=value, ranges=[(start, start+(3 if constants else 13))],
                constants=[(p, p+10) for p in constants], low=low, out=low, clobbers=[mask, low])
    if copy:
        source, offset = copy
        site["copy"] = (offset, offset+3)
        site["clobbers"].append(source)
    return site


def _choose(symbol):
    # The plain path copies the mask before loading the token. The
    # chained path has two alternate producers of the mask in r15.
    return [_bias(symbol, "%_72", "rbx", 0xCC, mask="r12", constants=[0x49], copy=("rdx", 0xB0)),
            _bias(symbol, "%_122", "r14", 0x6DC),
            _bias(symbol, "%_171", "r12", 0x7CE, mask="r15", constants=[0x63C, 0x79A])]


def _floor(value, ranges, low, out, clobbers, *, private=(), frame=(), constants=()):
    return dict(symbol="20DriverConfigReporter6report", input=value, ranges=ranges,
                low=low, high="rdx", out=out, clobbers=clobbers, private=list(private),
                frame_stores=list(frame), constants=list(constants))


def release_sites(helpers):
    return {
        helpers["token-bias"]: [
            _bias("19with_computed_shard", "%token", "r14", 0x26),
            *_choose("10ReplicaSet6chooseNtNtC"),
            *_choose("10ReplicaSet6chooseNtNtNt"),
            # The two iterator specializations share machine tails.
            _bias("18ReplicaSetIterator", "%_9", "r14", 0x576, mask="r15", constants=[0x14], copy=("rsi", 0x55E)),
            _bias("18ReplicaSetIterator", "%_27", "r14", 0x5CF),
            _bias("18ReplicaSetIterator", "%_42", "r14", 0x5CF),
            _bias("26ReplicasOrderedNTSIterator", "%_17", "rbx", 0x768),
            _bias("26ReplicasOrderedNTSIterator", "%_55", "rbx", 0x768),
        ],
        helpers["timeout-floor"]: [
            _floor("%_24.i", [(0x351, 0x36E)], "r10", "rdx", ["rax", "rdx"]),
            # The final OR is delayed past unrelated report construction.
            # The floor and saturation mask must survive in separate spills.
            _floor("%_14.i", [(0x53B, 0x564), (0xCCC, 0xCD9)], "rcx", "r15",
                   ["rax", "rdx", "rsi", "r15"], private=[48, 256]),
            _floor("%_33.i40", [(0x6AD, 0x6D5)], "r8", "rax", ["rax", "r8", "r9", "rdx"], frame=[(264, 1)]),
            _floor("%_27.i.i", [(0x12D, 0x153)], "rdi", "rsi", ["rax", "rcx", "rdi", "rdx", "rsi"], frame=[(40, 0)]),
            # Both reconnection limits use the same one constant in rcx.
            _floor("%_34.i.i", [(0x174, 0x18C)], "rdi", "rdx", ["rcx", "rax", "rdi", "rdx"],
                   constants=[(0x133, 0x138)]),
        ],
    }
