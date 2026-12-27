"""Invalidate exactly the consumers of broken production provider assumptions."""

from collections import defaultdict
from copy import deepcopy

from cpp_contracts.rust_frontend.coverage import DependencyGraph
from cpp_contracts.rust_frontend.external import RustExtractionError, check_site

from async_paths import require
from external_calls import ASSUMPTIONS, REQUIREMENTS


def _stale(profile, summaries, claims, reason):
    stale = set()
    for key, claim in claims.items():
        owner, index = key.split(":")
        call = claim["site"]
        requirement = REQUIREMENTS[call["name"], call["external"]["identity"]["substitution"]]
        try:
            fresh = check_site(profile, owner, int(index), requirement, summaries)
        except RustExtractionError as error:
            require(reason in str(error), "unrelated provider rejection " + str(error))
            stale.add(key)
        else:
            if fresh != claim:
                require(reason == "different artifact", "unexpected call change " + key)
                stale.add(key)
    return stale


def controls(profile, plan):
    claims = plan["claims"]
    graph = DependencyGraph(profile)
    callers = defaultdict(set)
    for owner, edges in graph.edges.items():
        for target in edges:
            callers[target].add(owner)

    def lost(premise, reason, *, summaries=ASSUMPTIONS, candidate=profile):
        actual = _stale(candidate, summaries, claims, reason)
        expected = {k for k, c in claims.items() if premise in c["premises"]}
        require(actual and actual == expected, "incorrect external consumer set " + premise)
        affected = {k.split(":")[0] for k in actual}
        pending = list(affected)
        while pending:
            more = callers[pending.pop()] - affected
            affected.update(more)
            pending.extend(more)
        roots = graph.roots & affected
        if premise == "wrap":
            names = {profile["definitions"][k]["name"] for k in roots if k in profile["definitions"]}
            prefix = "scylla::routing::sharding::Sharder::"
            require(prefix + "shard_of" in names and prefix + "shard_of_source_port" not in names,
                    "incorrect propagation of provider progress to shard callers")
        return dict(reason=reason, sites=sorted(actual), public_consumers=sorted(roots))

    providers = deepcopy(profile["providers"])
    for imports in providers.values():
        for provider in imports.values():
            if provider["crate"] == "tracing_core":
                provider["rust_sources"] = "0" * 64
    replaced = lost("callsite", "missing or substituted provider", candidate=dict(profile, providers=providers))
    providers = deepcopy(profile["providers"])
    for imports in providers.values():
        for provider in imports.values():
            if provider["crate"] == "tracing_core":
                provider["files"] = dict.fromkeys(provider["files"], "0" * 64)
    artifact = lost("callsite", "different artifact", candidate=dict(profile, providers=providers))
    weaker = dict(ASSUMPTIONS, wrap=dict(ASSUMPTIONS["wrap"], progress="may block"))
    progress = lost("wrap", "insufficient external guarantee", summaries=weaker)
    omitted = {k: v for k, v in ASSUMPTIONS.items() if k != "null"}
    transitive = lost("null", "missing or recursive external premise null", summaries=omitted)
    require(transitive["sites"] == replaced["sites"] == artifact["sites"],
            "callsite lost its dependency on null pointer construction")
    return dict(replaced=replaced, artifact=artifact, progress=progress, transitive=transitive)
