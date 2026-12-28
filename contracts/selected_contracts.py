"""The required contracts for both the proof worker and the standalone CI gate."""

OUTCOMES = ("proved", "conditional", "violated", "unsupported", "unproved", "tool-error")

PROJECTS = {
    "rust-async-transfer": "fallthrough nested/transfer reader/turn/transfer retirement/lifetime".split(),
    "rust-dispatch": ["extensions/dispatch"],
    "rust-source-object": ["source-object/dev", "source-object/release"],
    "safety-model": """
        attempts/model codec/positive extensions/positive frames/positive interference/stream/proof
        metadata/safety paging/model placement/safety pool/safety ports prepared/safety public/model query/model
        reader/ReadDispatch readers session/model setup/safety writer/safety
    """.split(),
    "temporal-model": """
        allocation execution-limits/model metadata/progress observers/model paging/progress placement/progress
        poll-work pool/progress prepared/progress progress reader/ReadChunks retirement/age retry/model
        session/progress setup/temporal writer/progress
    """.split(),
}


def projects(full):
    required = {name: kind for kind, names in PROJECTS.items() for name in names}
    if full:
        required["public-all/model"] = "safety-model"
    return required
