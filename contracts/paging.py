"""Bind the automatic Session pager to query inputs, FIFO safety and conditional progress."""

import json
from pathlib import Path

from cpp_contracts.shared.schema import canonical_digest
from cpp_contracts.verification.temporal import (
    ModelClaim, ProgressClaim, verify_progress_model, verify_safety_model,
)

from async_paths import require
from paging_evidence import EXTRA, HERE, _sources, inspect_paging
from query_paths import QUERY, EXEC
from test_paging import controls, reject_models
from test_query import alter_claims

PREMISES = {
    "operation": "One operation with stable statement meaning, bindings and page size. Tokens are opaque. "
                 "Requests record logical pages. Retries use the current token until a winner is selected.",
    "rows": "Each valid ROWS reply supplies its observations in byte order. Counts, metadata and cell extents "
            "match. Decoding succeeds for the promised typed values. Row-local errors occupy one position.",
    "channel": "One producer and one consumer, linearized mutex operations, normal moves, drops and wakes. "
               "Do not destroy the worker independently while a live pager is being drained.",
    "execution": "Normal Rust control flow under the compiler projection, runner, codec and library contracts.",
}
SERVICE = ("Continuous demand. Each logical fetch resolves, or reaches a serviced timeout or local failure. "
           "Ready workers and consumers run, registered wakes are delivered, locks and synchronous calls finish.")
FINITE = ("The actual prefix ending in a last page, explicit policy stop or failure has finitely many pages and "
          "rows. Each unseen page has one resolve, publish and receive transfer. Policy stop closes directly.")
DROP = ("The consumer drops its receiver and abort handle. Tokio services abort or a racing completion. "
        "Polls yield or finish and the reached Rust destructors terminate normally, including orphan registration.")

# Re-elaborate a false version of each safety conclusion separately.
LAWS = {
    "continuation": ("Each logical fetch has the original operation and preceding server token.",
                     "k ≡ latest h", "k ≡ done", "stale"),
    "pending": ("A pending page uses the same operation and latest token.",
                "fetch (expected op h) op", "fetch (expected op h) (suc op)", "stale"),
    "ordered": ("The complete received sequence equals the emitted prefix followed by all unread stages.",
                "append d (suffix c s w)", "append d (suffix c vacant w)", "duplicated"),
    "exhausted": ("At normal exhaustion every observation is delivered exactly once, in order.",
                  "stream h ≡ d", "stream h ≡ empty", "skipped"),
    "failed": ("The final page error follows all earlier observations exactly once.",
               "put (failure e) empty", "empty", "swallowed"),
    "cancelled": ("Dropping the stream discards only the unread suffix, including a racing reply.",
                  "append d unread", "d", "after_drop"),
    "cursor": ("A row consumes one count, each column advances by its framed extent and pages begin at zero.",
               "used + suc rest", "used + rest", "two_rows"),
}
PROGRESS = (
    ProgressClaim("decreases", "Each productive transfer spends one unit of the finite traversal rank.",
                  {"finite": FINITE}, {"finite": "repeats"}),
    ProgressClaim("drains", "Continuous polling of a finite served chain eventually observes EOF.",
                  {"finite": FINITE, "service": SERVICE}, {"finite": "repeats", "service": "stalled"}),
    ProgressClaim("cleanup", "Dropping a pager eventually releases the worker request guard without a peer reply.",
                  {"drop": DROP}, {"drop": "detached"}),
)


def bindings(source):
    for key in ("first", "later"):
        require(source[key]["branches"] == ["HasMorePages", "NoMorePages"]
                and source[key]["store"] in ("keep", "replace"), "missing token transfer")
    return f"""abbrev initial : Reply → State
initial r = save {source["first"]["store"]} done r
abbrev update : State → Reply → State
update old r = save {source["later"]["store"]} old r
abbrev debit : ℕ
debit = {source["cursor"]["debit"]}
abbrev origin : ℕ
origin = {source["cursor"]["origin"]}"""


def replay(source, lock, output, tools):
    output.mkdir()
    receipt = output / "source.json"
    receipt.write_text(json.dumps(source, indent=2, sort_keys=True) + "\n")
    template = HERE / "Paging.antt"
    code = template.read_text().replace("-- MIR BINDINGS", bindings(source))
    model = output / "Paging.antt"
    model.write_text(code)
    context = [template, receipt, EXTRA, Path(__file__), *(HERE / name for name in
               ("paging_evidence.py", "page_consistency.py", "test_paging.py", "test_query.py", "async_paths.py"))]
    premise = {"stale": "operation", "after_drop": "channel", "duplicated": "channel"}
    laws = [ModelClaim(name, text, PREMISES, {premise.get(counter, "rows"): counter})
            for name, (text, _, _, counter) in LAWS.items()]
    safety = verify_safety_model(model, laws, lock, output / "model", tools, context=context)
    require(safety["passed"], "pager safety failed")
    negative = alter_claims(code, {k: v[:3] for k, v in LAWS.items()}, output, tools)
    progress = verify_progress_model(HERE / "PageProgress.antt", PROGRESS, lock, output / "progress", tools,
                                     context=context)
    require(progress["passed"], "pager progress failed")
    return dict(model=canonical_digest(safety), progress=canonical_digest(progress), rejected_claims=negative,
                rejected_models=reject_models(output, source, bindings, tools))


def verify_paging(driver, cql, attempts, query, lock, output, tools):
    source = inspect_paging(driver, cql)
    revision = source["source_revision"]
    query_source = json.loads((output.parent / "query/source.json").read_text())
    require(query["passed"] and query["source_correspondence"] == "checked" and query["source_revision"] == revision
            and canonical_digest(query_source) == query["source"] and attempts["passed"]
            and query["dependencies"]["attempts"] == canonical_digest(attempts), "unverified page query")
    for name, role in ((QUERY, "query_raw_with_consistency"), (EXEC, "execute_raw_with_consistency")):
        require(query_source["bodies"][name] == source["sources"][role], "different wire operation")
    for role, digest in attempts["binding"]["pages"]["sources"].items():
        require(source["sources"][role] == digest, "different paging executor")
    source["dependencies"] = dict(query=canonical_digest(query), attempts=canonical_digest(attempts))
    source["mutations"] = controls(_sources(driver, cql))
    result = replay(source, lock, output, tools)
    return dict(passed=True, source_revision=revision, source=canonical_digest(source), outcome="conditional",
                source_correspondence="checked", full_rust_refinement="unproved", claims=len(LAWS) + len(PROGRESS),
                mutations=source["mutations"], dependencies=source["dependencies"], **result)
