"""Check metadata publication and schema agreement independently of the progress premises."""

import argparse
from hashlib import sha256
import json
from pathlib import Path
import re
import subprocess

from cpp_contracts.rust_frontend.refinement import rust_source
from cpp_contracts.shared.schema import canonical_digest
from cpp_contracts.verification.check import invoke
from cpp_contracts.verification.finite import check_invariant, check_leads_to
from cpp_contracts.verification.temporal import ModelClaim, ProgressClaim, verify_progress_model, verify_safety_model

from async_paths import require
from connection_setup import HERE, LOCK, ROOT, TOOLS
from frame_sources import span
from metadata_paths import (APPLY, CHECK, CLUSTER, COUNTS, FETCH, MARK, PARTIAL, PLAN, PUBLISH, RETRY,
                            SESSION, STATE, STORE, TAKEOVER, WAIT, WORKER, capture, inspect, mutations, worker)

PIN = "One ArcSwap writer, atomic loads and retained immutable topology, schema and locator projections."
SCHEMA = "Peer sets are complete per topology fetch. An unresolvable keyspace reuses its last usable entry."
FRESH = "A completed current fetch marks the same candidate before its result is adopted."
REPLY = "A merge retains all response channels. Only the cluster worker can send success."
VOTES = "Distinct host ids, faithful UUID equality, nonempty working pools and complete ordered join results."
TIMER = "One exclusive failure slot, normal timeout cancellation and unchanged transient error classification."
SAFETY = (
    ("coherent", "A held view has every ring owner in its node map and uses its own schema for placement.", PIN, "mixed"),
    ("retention", "Failed fetches retain state. Invalid keyspace data falls back. An explicit drop removes it.", SCHEMA, "discarded"),
    ("delayed", "An invalidated relocation cannot roll back the view. A pending request forces a new full fetch.", FRESH, "rollback"),
    ("publication", "Every waiter in a merged batch follows the publication.", REPLY, "early"),
    ("participants", "Agreement returns the first UUID, every reported UUID matches and a required host reported.", VOTES, "ignored"),
    ("stable", "A uniform nonempty round satisfying the required-host gate accepts its version.", VOTES, "missing_host"),
    ("timeout_rule", "A timeout selects the last failure or Timeout. Success and fatal errors end retries.", TIMER, "lost_error"),
    ("observed", "The compiler decision classes and their representative traces conform to the model.",
     "Rust iterator, Arc and Result semantics and the reviewed capture boundaries.", "ignored"),
)
PROGRESS = (
    ProgressClaim("converge", "Agreement is reached after any finite number of unsuccessful rounds.",
                  {"round": "Each joined round settles. No fatal errors. The deadline does not win.",
                   "service": "The task is live and each delay, wake and retry receives service.",
                   "stability": "After finitely many rounds all participating hosts return one version, including the required host."},
                  {"round": "stalled", "service": "stalled", "stability": "disagreement"}),
    ProgressClaim("settle", "A live bounded wait eventually returns, possibly with an error.",
                  {"clock": "Time progresses to the configured deadline unless the inner future settles earlier.",
                   "poll": "A ready deadline gets service and synchronous work and child polls terminate."},
                  {"clock": "stalled", "poll": "unscheduled"}),
    ProgressClaim("refresh", "A successful live refresh eventually receives acknowledgment.",
                  {"peer": "A fresh complete fetch eventually succeeds, possibly on a replacement control connection.",
                   "service": "Workers and channels remain live, accepted work receives service and pool initialization settles.",
                   "consumer": "The requester remains live and observes the sent response."},
                  {"peer": "disconnected", "service": "blocked", "consumer": "stalled"}),
)


def source(inv, revision):
    profile, = [p for p in inv["profiles"] if p["status"] == "extracted"]
    require(inv["source_revision"] == revision and inv["source_dirty"] is False and profile["id"] == "rust-dev"
            and profile["configuration"]["package"] == "scylla" and profile["configuration"]["features"] == ["default"],
            "wrong metadata inventory")
    reviewed = dict(line.split("\t") for line in (HERE / "metadata_sources.tsv").read_text().splitlines())
    require(len(reviewed) == 57 and COUNTS.keys() <= reviewed.keys(), "incomplete metadata review set")
    query = """const SCHEMA_VERSION_QUERY_STR: &str = "SELECT schema_version FROM system.local WHERE key='local'";"""
    require((ROOT / "scylla/src/client/session.rs").read_text().count(query) == 1, "wrong schema query")
    bindings, receipts, dependencies = {}, {}, []
    for unit in profile["definitions"]:
        receipt = unit["source_receipt"]
        name = receipt["def_path"]
        if name not in reviewed:
            continue
        require(name not in bindings and unit["qualified_name"] == "scylla::" + name, "ambiguous metadata method")
        binding = rust_source(inv, unit)
        require(sha256(span(unit["source"])).hexdigest() == binding["source_sha256"] == reviewed[name],
                "review changed metadata method " + name)
        bindings[name] = binding
        receipts[name] = receipt
        for dep in unit["dependencies"]:
            called = dep["qualified_name"].removeprefix("scylla::")
            if called in reviewed:
                require(dep["kind"] == "internal", "external metadata dependency")
                dependencies.append((name, called, dep["target_id"]))
    require(bindings.keys() == reviewed.keys(), "unresolved metadata methods")
    edges = set()
    for name, called, target in dependencies:
        require(target == bindings[called]["target_id"], "wrong metadata dependency")
        edges.add((name, called))
    for name, receipt in receipts.items():
        for graph in [receipt.get("effects"), *receipt["coroutines"]]:
            if not graph:
                continue
            for body in [graph, *(c.get("effects") for c in graph["closures"])]:
                for block in (body or {}).get("blocks", ()):
                    called = block.get("callee")
                    if called in bindings:
                        require(block["def_hash"] == bindings[called]["def_hash"], "wrong target in " + name)
                        edges.add((name, called))
    for caller, callees in (
        (FETCH + "work_on_cc", (MARK, PUBLISH, TAKEOVER, FETCH + "handle_server_event")),
        (FETCH + "handle_server_event", (PLAN + "note_topology",)),
        (WORKER + "work", (APPLY, STORE, STATE + "with_updated_tablets")),
        (APPLY, (STORE, PARTIAL)), (CLUSTER + "new", (WORKER + "work", STATE + "new")),
        (SESSION + "handle_auto_await_schema_agreement", (WAIT, SESSION + "do_refresh_metadata")),
        (WAIT, (RETRY, CHECK)), (CHECK, (SESSION + "read_node_schema_version",)),
    ):
        require(all((caller, target) in edges for target in callees), "missing call from " + caller)
    graphs, paths, report = capture(receipts)
    observations = inspect(graphs, paths)
    return dict(revision=revision, bindings=bindings, edges=sorted(edges), paths=report,
                worker_outcomes=worker(receipts), decisions=observations, rejected=mutations(graphs, paths),
                span_and_edges_only=sorted(reviewed.keys() - COUNTS.keys() - {FETCH + "work_on_cc"}),
                source_correspondence="selected normal MIR paths, saved poll links, call identities and reviewed spans",
                unproved=["whole Rust refinement", "library implementation", "server stability", "executable semantics"])


def cases(decisions):
    # The path checker verifies the gates and operand origins. Use two
    # distinct UUIDs to instantiate equality, including a dissenting peer.
    rows = {f"relocate-{old}-{pending}": f"takeover {str(old).lower()} {str(pending).lower()} ≡ {decision}"
            for old, pending, decision in decisions["takeover"]}
    for outcome in decisions["agreement"][CHECK]:
        if outcome.endswith("-compared"):
            flag = "true" if outcome.startswith("required") else "false"
            rows[outcome] = f"agreement {flag} (report {flag} 1 (broken (report false 1 end))) ≡ usable 1"
            rows[outcome + "-split"] = f"agreement {flag} (report {flag} 1 (report false 2 end)) ≡ missing"
        elif outcome == "absent":
            rows[outcome] = "agreement true (report false 1 end) ≡ missing"
        elif outcome.endswith("-failed"):
            rows[outcome] = "agreement true (report true 1 (hard end)) ≡ missing"
    for outcome in decisions["agreement"][WAIT]:
        if outcome in ("noAttempt", "splitVote"):
            rows[outcome] = f"expire {outcome} ≡ timeout"
        if outcome == "transient":
            rows[outcome] = "expire (transient 3) ≡ error 3"
    rows.update({
        "snapshot": "valid 1 (load (replace (initial old missing) new untouched)) ≡ true",
        "partial": "key (patch (initial old (usable 1)) invalid) ≡ usable 1",
        "publication": "inOrder false (swap (sendAll 2)) ≡ true",
    })
    return rows


def materialize(rows):
    return ((HERE / "Metadata.antt").read_text() + "\npub observed :\n  " +
            " ×\n  ".join(f"({case})" for case in rows.values()) +
            "\nobserved = (" + ", ".join(["refl"] * len(rows)) + ")\n")


def bad_traces(root, rows):
    altered = {
        "snapshot": "valid 1 (view new old missing missing) ≡ true",
        "partial": "key (patch (initial old (usable 1)) invalid) ≡ missing",
        "publication": "inOrder false (reply (swap finish)) ≡ true",
        "relocate-True-True": "takeover true true ≡ publish",
        "optional-compared-split": "agreement false (report false 1 (report false 2 end)) ≡ usable 1",
        "absent": "agreement true (report false 1 end) ≡ usable 1",
        "splitVote": "expire splitVote ≡ success 1",
        "transient": "expire (transient 3) ≡ timeout",
    }
    require(altered.keys() <= rows.keys(), "unexercised negative case")
    failures = {}
    cache = root / "negative/cache"
    cache.mkdir(parents=True)
    for name, mutation in altered.items():
        work = root / "negative" / name
        (work / "src").mkdir(parents=True)
        (work / "src/Lib.antt").write_text(materialize({**rows, name: mutation}))
        (work / "antt-project.json").write_bytes((root / "safety/antt-project.json").read_bytes())
        log = work / "antt.log"
        result = invoke([TOOLS.antt, "check", "src"], work, log, timeout=TOOLS.timeout,
                        environment={"ANTT_CACHE_DIR": str(cache)})
        require(result["status"] == "unproved" and result["exit_code"] and
                re.search(r"(TypeMismatch|BoundaryMismatch): in `observed`:", log.read_text()),
                "unexpected rejection for " + name)
        failures[name] = dict(positive=rows[name], mutation=mutation, result=result)
    return failures


def omitted_premises():
    """Retain infinite countertraces for the progress assumptions, one omission at a time."""
    scenarios = {
        "converge": {
            "checking": [("pending-reply", "checking"), ("split", "interval"), ("uniform", "success")],
            "interval": [("no-wake", "interval"), ("wake", "retry")],
            "retry": [("split", "retry"), ("uniform", "success")],
        },
        "settle": {
            "active": [("frozen-clock", "active"), ("deadline", "due")],
            "due": [("not-polled", "due"), ("poll", "success")],
        },
        "refresh": {
            "request": [("unreachable", "request"), ("fetched", "queued")],
            "queued": [("no-worker", "queued"), ("store", "published")],
            "published": [("no-receiver", "published"), ("reply", "success")],
        },
    }
    examples = {}
    for claim, blocked in zip(PROGRESS, (
        {"round": "pending-reply", "service": "no-wake", "stability": "split"},
        {"clock": "frozen-clock", "poll": "not-polled"},
        {"peer": "unreachable", "service": "no-worker", "consumer": "no-receiver"},
    ), strict=True):
        require(blocked.keys() == claim.premises.keys(), "unexercised progress premise")
        graph = scenarios[claim.theorem]
        start = next(iter(graph))
        graph["success"] = [("done", "success")]
        closure = check_invariant(start, graph.__getitem__, lambda s: None, limit=len(graph))
        # A retry self-loop abbreviates another complete split round
        # followed by a serviced interval. No real-time bound is assumed.
        justice = {name: (lambda s, e, t, stop=stop: e != stop) for name, stop in blocked.items()}

        def check(fairness):
            return check_leads_to(closure, lambda s: s == start, lambda s: s == "success", fairness)

        require(check(justice)["status"] == "checked", "invalid progress fixture")
        for name, event in blocked.items():
            witness = check({k: f for k, f in justice.items() if k != name})
            require(witness["status"] == "violated" and event in {e for _, e, _ in witness["cycle"]},
                    "missing progress countertrace for " + name)
            examples[claim.theorem + "/" + name] = witness
    return examples


def prove(base, data):
    root = base / "metadata"
    root.mkdir()
    (root / "source.json").write_text(json.dumps(data, indent=2) + "\n")
    context = [root / "source.json", Path(__file__), *[HERE / name for name in (
        "Metadata.antt", "metadata_paths.py", "metadata_sources.tsv", "async_paths.py", "setup_paths.py",
        "connection_setup.py", "frame_sources.py")]]
    rows = cases(data["decisions"])
    model = root / "Metadata.antt"
    model.write_text(materialize(rows))
    safety = tuple(ModelClaim(name, law, {"driver": premise}, {"driver": control})
                   for name, law, premise, control in SAFETY)
    verdicts = {}
    for name, file, claims, verify in (
        ("safety", model, safety, verify_safety_model),
        ("progress", HERE / "MetadataProgress.antt", PROGRESS, verify_progress_model),
    ):
        wanted = {c.theorem for c in claims} | {n for c in claims for n in c.countermodels.values()}
        require(set(re.findall(r"^pub (\w+) :", file.read_text(), re.M)) == wanted, "untracked metadata theorem")
        report = verify(file, claims, LOCK, root / name, TOOLS, context=context)
        require(report["passed"] and report["kernels"].keys() == wanted, "failed metadata " + name)
        verdicts[name] = canonical_digest(report)
        print(f"Metadata {name}: both kernels accepted {len(claims)} theorems and {len(wanted)-len(claims)} controls",
              flush=True)
    rejected = bad_traces(root, rows)
    summary = dict(revision=data["revision"], source=canonical_digest(data), **verdicts,
                   checked_rows=rows, rejected=rejected, omissions=omitted_premises(), source_correspondence=data["source_correspondence"],
                   unproved=data["unproved"])
    (root / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(f"Metadata: {len(data['paths'])} path groups, {len(data['rejected'])} source controls, "
          f"{len(rejected)} rejected traces")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("base", type=Path, help="check.py output with the ordinary scylla inventory")
    base = parser.parse_args().base.resolve()

    def head():
        require(not subprocess.check_output(["git", "status", "--porcelain"], cwd=ROOT), "dirty metadata checkout")
        return subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()

    revision = head()
    data = source(json.loads((base / "inventory/scylla/inventory.json").read_text()), revision)
    prove(base, data)
    require(head() == revision, "metadata checkout changed during replay")


if __name__ == "__main__":
    main()
