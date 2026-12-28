"""Cross-subsystem claims and the mutations that must refute them."""

SAFETY = {
    "replacement": (
        "A policy-eligible retry uses a first-live checkout. Old-owner removal and retirement preserve its member and slot.",
        "The placement rule applies to the candidate. Use current probes, a distinct replacement and stable Arc identities.",
        "tables next)", "tables lost)"),
    "resume": (
        "The resumed EXECUTE carries the target's prepared ID, original bound bytes, size, last retry level and latest continuation.",
        "Uniform compatible preparations in this epoch. Opaque tokens interpreted for the same operation. "
        "The attempt and page histories are for this dispatch. The plan maps each position to its actual target.",
        "sent 10", "sent 7"),
    "teardown": (
        "Draining a final failed page exposes exactly the delivered prefix plus the unread suffix at racing cancellation.",
        "The same final error is accepted on both paths. The channel hands off at most one buffered and one unpublished page.",
        "failure e", "failure (suc e)"),
}
TEMPORAL = {
    "drain": (
        "After admission closes, disposing the remaining guards through completion, failure or pager cancellation permits a tracked join.",
        "A finite guard count after last tentative admission. Each active request settles or drops. Workers run, abort or finish. "
        "Cleanup and outstanding blocking jobs terminate. Untracked pager tasks are outside the join.",
        "Leads closed joined", "Leads closed (guard (suc zero))"),
}

DEPENDENCIES = {"attempts", "completion", "limits", "paging", "placement", "pool", "prepared", "query", "session"}
REJECTIONS = {"hidden_branch", "mismatched_summaries", "private_helper"}
SCALAR_REJECTIONS = {
    "arguments", "error_only", "missing_expansion", "payload", "public", "scaling",
    "without_source-port", "without_token-bias", "without_token-scale",
}
