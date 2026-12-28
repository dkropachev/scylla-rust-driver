"""Reconcile each rustc definition, emitted copy and boundary with its public context."""

from collections import Counter, deque
from hashlib import sha256
import json

from cpp_contracts.rust_frontend.coverage import DependencyGraph
from cpp_contracts.shared.schema import canonical_digest

from async_paths import require
from structured_values import remaining
import loan_evidence
import specializations
import callback_targets
import provider_bindings
import external_calls
import exit_evidence
from test_external_calls import controls as external_controls


# The first obstacle reported by lowering is a work selector. Fixing that
# obstacle may uncover another one. Never infer total correctness from it.
CAUSES = {
    "closure": "Prove captured environments and nested closure bodies.",
    "async": "Lower async constructors, coroutine state changes and drops.",
    "construct": "Check compiler-generated tuple and variant constructors.",
    "constant": "Check constant evaluation, associated constants and static initializers.",
    "macro": "Check expansion provenance and macro providers.",
    "dispatch": "Close trait target sets and bind declarations to implementations.",
    "indirect": "Resolve indirect function pointer calls and check each possible target.",
    "generic": "Prove generic functions for all admitted substitutions.",
    "unsafe": "Verify unsafe blocks, unsafe functions and unsafe trait implementations.",
    "borrow": "Model references and reborrows in MIR values.",
    "place": "Check field, slice and index projections and writes.",
    "enum": "Track active variants, discriminants and payloads.",
    "value": "Translate the remaining aggregate and non-scalar MIR values.",
    "signature": "Support non-scalar parameter and return shapes.",
    "control": "Preserve non-scalar control flow and exit conditions.",
    "drop": "Verify destructor calls and generated drop glue.",
    "panic": "Discharge assertion failure and panic paths.",
    "callee": "Compose lowered calls with checked callee contracts.",
    "external": "Bind external callable dependencies to verified provider contracts.",
    "instance": "Prove the emitted specialization corresponds to the source definition.",
    "shim": "Check compiler-generated call shims.",
    "law": "Connect a lowered definition to its full functional specification and proof.",
    "export": "Check reexport identity and obligations for the referenced dependency.",
}

ISSUES = {
    cause: f"https://github.com/dkropachev/cpp-contracts/issues/{issue}"
    for issue, names in (
        (262, "construct constant signature enum value control"),
        (263, "borrow place unsafe"),
        (264, "generic instance shim"),
        (265, "closure dispatch indirect"),
        (266, "macro export"),
        (267, "external"),
        (268, "async drop panic"),
        (269, "law callee"),
    )
    for cause in names.split()
}
require(ISSUES.keys() == CAUSES.keys(), "every open class needs a tracking issue")

BOUNDARIES = {
    "indirect-call": "indirect", "trait-dispatch": "dispatch", "declaration": "dispatch",
    "function-item": "external", "call": "external", "function": "external",
    "shim": "shim", "drop": "drop", "drop-glue": "drop", "assert": "panic",
    "constant": "constant", "static": "constant", "expansion": "macro", "reexport": "export",
}


def obstacle(row):
    kind, error = row["kind"], row["lowering_error"]
    require(kind in {"Closure", "SyntheticCoroutineBody", "Fn", "AssocFn", "AnonConst"}
            or kind.startswith(("Ctor(", "Static ", "Const ", "AssocConst ", "Macro(")),
            "unexpected definition kind " + kind)
    if kind == "Closure":
        return "closure"
    if kind == "SyntheticCoroutineBody" or row.get("async"):
        return "async"
    if kind.startswith("Ctor("):
        return "construct"
    if kind.startswith(("Static ", "Const ", "AssocConst ", "AnonConst")):
        return "constant"
    if kind.startswith("Macro("):
        return "macro"
    if row["stage"] == "declaration":
        return "dispatch"
    if not error:
        return "law"
    for prefix, cause in (
        ("generic functions", "generic"), ("unsafe ", "unsafe"),
        (("unsupported MIR rvalue `&", "unmodelled shared reborrow"), "borrow"),
        (("unsupported place projection", "projected input", "assignment to projected",
          "field update", "array parameter"), "place"),
        (("enum ", "payload access", "discriminant"), "enum"),
        ("unsupported MIR rvalue", "value"), ("unsupported constant", "constant"),
        ("function boundary", "signature"), ("unsupported MIR terminator", "control"),
        ("destruction of", "drop"), (("function call", "calls/dependencies"), "callee"),
    ):
        if error.startswith(prefix):
            return cause
    raise ValueError(f"unclassified operation {row['name']}: {error}")


def witnesses(graph):
    """A single shortest witness. Keep all other edges, including cycles."""
    pending = deque(sorted(graph.roots))
    parent = dict.fromkeys(pending)
    while pending:
        caller = pending.popleft()
        for child in sorted(graph.edges.get(caller, ())):
            if child not in parent:
                parent[child] = caller
                pending.append(child)
    return parent


def check_graph(profile):
    require(sum(u["definitions"] for u in profile["counts"].values()) == len(profile["definitions"]),
            "definition count differs from compiler output")
    graph = DependencyGraph(profile)
    parent = witnesses(graph)
    require(sum(len(graph.boundaries.get(k, ())) for k in parent) == profile["reachable_boundaries"],
            "missing open boundary")
    return graph, parent


def complete_sources(definitions, roots, claims):
    """Only promote a caller after each local callee has the exact proof used at the call site."""
    candidates = {}
    for key, facts in claims.items():
        for fact in facts:
            if "covers" not in fact:
                continue
            raw = definitions[key]
            calls = raw["boundaries"]["calls"]
            local = {c["target"] for c in calls if c["target"] in definitions}
            require(key not in candidates and obstacle(raw) in {"law", "callee"}
                    and fact["definition"] == canonical_digest(raw)
                    and fact["covers"] == canonical_digest(roots.get(key, fact["operation"]))
                    and fact["source_contract"] == "checked" and fact["source_outcome"] == "conditional"
                    and fact["calls"] == calls and fact["callees"].keys() == local
                    and all(c["name"] in fact["assumptions"] for c in calls if c["target"] not in local),
                    "invalid whole-operation source claim " + key)
            candidates[key] = fact
    checked = {}
    while True:
        before = len(checked)
        for key, fact in candidates.items():
            if key not in checked and all(
                target in checked and checked[target]["digest"] == callee["digest"]
                for target, callee in fact["callees"].items()
            ):
                checked[key] = fact
        if len(checked) == before:
            return checked


def operations(profile, specs, claims):
    require(profile["id"] == specs["profile"], "different compiler profile")
    graph, parent = check_graph(profile)
    definitions = profile["definitions"]
    instances = profile["instances"]
    roots = specs["roots"]
    require(graph.roots == roots.keys() and len(parent) == profile["reachable_nodes"],
            "public specifications or reachable identities differ")
    markers = {"impl:" + i["id"] for i in profile["unsafe_impls"]}
    require(claims.keys() <= definitions.keys() | markers, "proof without a definition")
    # Missing reachability cannot exclude a constructor, access or marker.
    for key in claims.keys() - parent.keys() - markers:
        require(all(f["property"] == "loan-access" or (f["property"] == "structured-transfer"
                    and definitions[key]["kind"].startswith("Ctor(")) for f in claims[key]),
                "proof without a reachable definition")
    invocations = canonical_digest(profile["invocations"])
    loan_evidence.validate_join(profile, claims, invocations)
    checked = complete_sources(definitions, roots, claims)
    aliases = graph.roots - definitions.keys()
    nodes = definitions.keys() | instances.keys() | aliases
    require(parent.keys() <= nodes and len(nodes) == len(definitions) + len(instances) + len(aliases),
            "ambiguous compiler identity")
    for key in sorted(nodes):
        if key in definitions:
            raw = definitions[key]
            category, kind, name, unit = "definition", raw["kind"], raw["name"], raw["unit"]
            cause = obstacle(raw)
            reason = raw["lowering_error"] or (
                "No checked functional contract on this definition." if not raw["annotation"] else
                "No annotation proof bound for this build." if key not in claims else
                "Scalar contract checked. Its implication of the full operation law remains open.")
            extra = dict(source=raw["source"], stage=raw["stage"], expansion=raw["expansion"],
                         annotation=raw["annotation"])
        elif key in instances:
            raw = instances[key]
            category, kind, name, unit = "instance", raw["kind"], raw["name"], raw["unit"]
            cause = ("instance" if raw["definition"] in definitions and kind == "function"
                     else BOUNDARIES[kind])
            reason = CAUSES[cause]
            extra = dict(definition=raw["definition"], substitution=raw["args"])
        else:
            exports = roots[key]["exports"]
            require(roots[key]["mode"] == "alias" and exports, "unexpected unbound callable")
            category, kind, name, unit = "alias", exports[0]["kind"], exports[0]["name"], None
            cause, reason, extra = "export", roots[key]["identity"], {}
        edges = sorted(graph.edges.get(key, ()))
        require(all(target in nodes for target in edges), "missing compiler dependency")
        reached = key in parent
        for kind_of_use, detail in sorted(graph.boundaries.get(key, ())):
            obligation = "boundary:" + canonical_digest([key, kind_of_use, detail])
            edges.append(obligation)
            blocker = BOUNDARIES[kind_of_use]
            yield dict(id=obligation, category="boundary", kind=kind_of_use, unit=unit, name=detail,
                       owner=key, public=False, reachable=reached, dependencies=[], claims=[],
                       outcome="unsupported", blocker=blocker, reason=CAUSES[blocker])
        facts = claims.get(key, [])
        outcome = "unproved" if cause == "law" else "unsupported"
        transfers = [fact for fact in facts if fact.get("property") == "structured-transfer"]
        if transfers:
            require(len(transfers) == 1 and not any("covers" in fact for fact in facts),
                    "unexpected overlapping structured proof")
            extra["previous_blocker"] = cause
            cause, outcome, reason = remaining(key, raw, profile["id"], invocations, roots.get(key), transfers[0])
        elif key in checked:
            cause = None
            reason = "Full source law checked under the listed premises. Boundary and instance obligations remain separate."
            outcome = checked[key]["source_outcome"]
        elif any("covers" in fact for fact in facts):
            cause, outcome = "callee", "unproved"
            reason = "Missing complete source law for a callee used by this proof."
        loans = [f for f in facts if f.get("property") == "loan-access"]
        if loans and not transfers and key not in checked:
            prior = cause
            cause, reason = loan_evidence.remaining(raw, cause, loans[0])
            if cause != prior:
                extra["previous_blocker"] = prior
                outcome = "unproved"
        specification = (canonical_digest(roots[key]) if key in roots else
                         checked[key]["covers"] if key in checked else None)
        yield dict(id=key, category=category, kind=kind, unit=unit, name=name, public=key in roots,
                   reachable=reached, predecessor=parent.get(key), dependencies=edges,
                   specification=specification,
                   claims=facts, outcome=outcome,
                   blocker=cause, reason=reason, **extra)

    # These are additional obligations outside the callable graph. There
    # is no negative reachability evidence for an impl, even without calls.
    for impl in profile["unsafe_impls"]:
        identity = "impl:" + impl["id"]
        facts = claims.get(identity, [])
        cause, outcome, reason = "unsafe", "unsupported", CAUSES["unsafe"]
        if facts and impl["name"] == loan_evidence.TRIVIAL:
            cause, outcome = None, "conditional"
            reason = "The matching Clone body returns an exact copy of its receiver."
        elif facts:
            cause, outcome = "external", "unproved"
            reason = "Wrapper delegation checked. Stable storage and ownership depend on the Bytes provider."
        yield dict(id=identity, category="impl", kind="unsafe", unit=impl["unit"],
                   name=impl["type"] + " as " + impl["name"], source=impl["source"], public=False,
                   reachable=None, dependencies=[], claims=facts, outcome=outcome,
                   blocker=cause, reason=reason, **({"previous_blocker": "unsafe"} if facts else {}))


def reconcile(profile, specs, claims, output, validate):
    """Compare contents, including identities and edges, before counts or digests."""
    plan, adapters = specializations.prove(profile, output, validate)
    callbacks, target_report = callback_targets.check_callbacks(profile, output, validate)
    providers, origin_report = provider_bindings.prove(profile, specs, output, validate)
    external, external_report, external_plan = external_calls.prove(profile, output, validate)
    external_report["rejected"] = external_controls(profile, external_plan)
    exits, exit_report = exit_evidence.prove(profile, output, validate)
    listing = profile["id"] + ".jsonl"
    counts, reached, blocked, outcomes = (Counter() for _ in range(4))
    digest = sha256()
    public = complete = known_edges = expanded = indirect = 0
    seen = set()
    with (output / listing).open("rb" if validate else "xb") as stream:
        for row in operations(profile, specs, claims):
            specializations.attach(row, plan, adapters)
            key = row["id"]
            require(key not in seen, f"duplicate obligation {key}")
            seen.add(key)
            callback_targets.attach(row, callbacks, target_report)
            provider_bindings.attach(row, providers)
            external_calls.attach(row, external)
            exit_evidence.attach(row, profile, exits, exit_report)
            counts[row["category"]] += 1
            outcomes[row["outcome"]] += 1
            public += row["public"]
            known_edges += len(row["dependencies"])
            expanded += bool(row.get("expansion"))
            indirect += row["kind"] == "indirect-call"
            if row["reachable"]:
                reached[row["category"]] += 1
            # Open dispatch can hide reachability. Keep even definitions
            # without a witness on the work list until exclusion is proved.
            if row["blocker"] is None:
                complete += row["public"]
            else:
                blocked[row["blocker"]] += 1
            row["issue"] = ISSUES[row["blocker"]] if row["blocker"] else None
            encoded = (json.dumps(row, sort_keys=True, separators=(",", ":")) + "\n").encode()
            if validate:
                require(stream.readline() == encoded, f"missing or changed obligation {listing} {key}")
            else:
                stream.write(encoded)
            digest.update(encoded)
        if validate:
            require(not stream.read(1), "extra obligation in " + listing)
    require(all(exit_report["obligations"][cause] == blocked[cause] for cause in ("async", "drop", "panic")),
            "unmatched cleanup obligations")
    require(not external[0], "unmatched external call or instance")
    require(not callbacks, "unmatched compiler callback obligations")
    totals = sum((Counter(unit) for unit in profile["counts"].values()), Counter())
    require(public == len(profile["roots"]) == totals["public"] + counts["alias"]
            and counts["definition"] == totals["definitions"] and counts["instance"] == totals["instances"]
            and reached["definition"] == totals["reachable"] and expanded == totals["expanded"]
            and reached["boundary"] == profile["reachable_boundaries"]
            and known_edges == profile["edges"] + counts["boundary"]
            and counts["impl"] == len(profile["unsafe_impls"]),
            "operation counts do not reconcile to rustc")
    return dict(id=profile["id"], roots=public, complete_public_source_laws=complete, definitions=counts["definition"],
                reachable_definitions=reached["definition"], expanded=expanded, aliases=counts["alias"],
                instances=counts["instance"], reachable_instances=reached["instance"],
                boundaries=counts["boundary"], reachable_boundaries=reached["boundary"],
                indirect=indirect, unsafe_impls=counts["impl"], outcomes=outcomes, blockers=blocked,
                specializations=adapters, origins=origin_report, external=external_report,
                callbacks=target_report, exits=exit_report, listing=listing, sha256=digest.hexdigest())
