"""The required contracts for both the proof worker and the standalone CI gate."""

from collections import Counter
import json
import re

import handoff_plan as handoff
import progress_plan as progress
from scalars import SUITES, case_role, targets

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


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def validate_projects(rows, full):
    expected = projects(full)
    require(rows.keys() == expected.keys(), "missing or extra proof project")
    for name, kind in expected.items():
        row = rows[name]
        require(row["kind"] == kind and row["receipt"] == name + "/report.json"
                and row["claims"] and row["fingerprint"], f"incomplete proof project {name}")


def validate_scalars(scalar, full):
    pending = {name: (function, witness) for suite in SUITES for _, name, function, witness in targets(suite)}
    counts = Counter()
    ids, bindings = set(), set()
    for row in scalar["cases"]:
        name = row["name"]
        require(name in pending, f"duplicate scalar or unknown case {name}")
        function, witness = pending.pop(name)
        role = case_role(function, witness)
        expected = "violated" if witness is not None else "proved" if full else "unproved"
        require(row["outcome"] == expected and row["passed"] is True, f"unexpected {row['outcome']} for {name}")
        # JSON equality distinguishes e.g. a boolean false from an integer zero.
        require(row["role"] == role and row["function"] == function
                and json.dumps(row["witness"]) == json.dumps(witness) and row["assumptions"] == []
                and row["ordinary_build_match"] is (True if role == "production" else None)
                and row["mir"] == ("checked" if full else "unproved")
                and row["source_contract"] == ("unproved" if witness is not None else "checked"),
                f"changed scalar contract or witness for {name}")
        target, binding = row["target_id"], row["binding"]
        directory = function.split("::", 1)[0].replace("_", "-") + ("/verification" if full else "")
        require(re.fullmatch("rustc:[a-f0-9]{64}", target) and target not in ids
                and re.fullmatch("[a-f0-9]{64}", binding) and binding not in bindings
                and row["receipt"] == f"{directory}/{binding}/result.json", f"invalid scalar receipt for {name}")
        ids.add(target)
        bindings.add(binding)
        counts[expected] += 1
    require(not pending, f"missing scalar cases {sorted(pending)}")
    require(scalar["outcomes"] == {s: counts[s] for s in OUTCOMES}
            and all(type(n) is int for n in scalar["outcomes"].values()), "incomplete scalar outcomes")
    require(scalar["trusted"].keys() == {"scylla", "scylla-cql-core"} and all(scalar["trusted"].values()),
            "missing scalar trusted components")


def validate_cycle(name, witness, services):
    cycle = witness["cycle"]
    require(witness["status"] == "violated" and witness["justice"] == sorted(services)
            and isinstance(cycle, list) and cycle and all(
                isinstance(edge, list) and len(edge) == 3 and all(isinstance(s, str) and s for s in edge)
                for edge in cycle)
            and all(a[2] == b[0] for a, b in zip(cycle, cycle[1:] + cycle[:1])),
            f"invalid progress control cycle for {name}")


def validate_omissions(name, omitted, services):
    require(omitted.keys() == services, f"incomplete progress controls for {name}")
    for service, witness in omitted.items():
        validate_cycle(f"{name}/{service}", witness, services - {service})


def validate_progress(rows, controls):
    expected = {"async/" + k: path for k, path in progress.ASYNC_PROJECTS.items()}
    expected.update({"completion/" + mode: "completion/" + mode for mode in progress.MODES})
    require(rows.keys() == expected.keys(), "missing or extra conditional progress claim")
    asynchronous = progress.async_premises()
    for key, project in expected.items():
        group, name = key.split("/")
        row = rows[key]
        if group == "async":
            premises = asynchronous[name]
            fairness = progress.ASYNC_FAIRNESS[name]
            require(row["lemmas"] == sorted(progress.SUPPORT[name]), f"missing conditional lemma for {key}")
        else:
            premises = progress.completion_premises(name)
            fairness = progress.COMPLETION_FAIRNESS[name]
            require(row["entries"] == sorted(progress.COMPLETION_ENTRIES[name]), f"changed conditional entries for {key}")
        require(row["outcome"] == "conditional" and row["premises"] == premises
                and row["project"] == project and row["theorem"] == "transfer.conclusion0",
                f"changed conditional claim or premises for {key}")
        validate_omissions(key, row["omitted"], fairness)

    require(controls.keys() == {"async", "completion", "untimed"}
            and isinstance(controls["async"], list) and sorted(controls["async"]) == sorted(progress.ASYNC_REJECTIONS),
            "missing or duplicate async control")
    completion = controls["completion"]
    require(completion.keys() == progress.COMPLETION_REJECTIONS | {"stall-" + m for m in progress.MODES}
            and all(isinstance(completion[k], str) and completion[k] for k in progress.COMPLETION_REJECTIONS),
            "incomplete completion controls")
    for mode in progress.MODES:
        validate_cycle("stall-" + mode, completion["stall-" + mode], progress.COMPLETION_FAIRNESS[mode])
    untimed = controls["untimed"]
    require(untimed["premises"] == progress.untimed_premises(), "changed untimed control premises")
    validate_omissions("untimed", untimed["omitted"], progress.UNTIMED_FAIRNESS)


def validate_handoff(row):
    properties = row["properties"]
    require(properties.keys() == handoff.SAFETY.keys() | handoff.TEMPORAL.keys()
            and row["source"] and row["source_correspondence"] == "selected normal MIR, suspension and destruction paths"
            and row["full_rust_refinement"] == "unproved", "incomplete handoff selection")
    receipts = {}
    for project, laws in (("handoff", handoff.SAFETY), ("progress", handoff.TEMPORAL)):
        for name, (conclusion, premises, _, _) in laws.items():
            prop = properties[name]
            require(prop["project"] == project and prop["outcome"] == "conditional"
                    and prop["conclusion"] == conclusion and prop["premises"] == premises
                    and prop["receipt"] and prop["receipt"] == receipts.setdefault(project, prop["receipt"]),
                    f"changed conditional handoff law {name}")
    require(receipts["progress"] != receipts["handoff"], "reused safety receipt for progress handoff")
    for key, names in (("dependencies", handoff.DEPENDENCIES), ("rejected", handoff.REJECTIONS),
                       ("rejected_scalars", handoff.SCALAR_REJECTIONS)):
        require(row[key].keys() == names, f"incomplete handoff {key}")
        for name, evidence in row[key].items():
            if name.startswith("without_"):
                require(isinstance(evidence, list) and evidence and all(isinstance(v, str) and v for v in evidence),
                        f"missing handoff operations for {name}")
            else:
                require(isinstance(evidence, str) and evidence, f"missing handoff evidence for {name}")
