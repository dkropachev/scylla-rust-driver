"""Join the compiler's per-state destruction paths to #183 without retiring open laws."""

from collections import Counter, defaultdict
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from cpp_contracts.shared.schema import canonical_digest
from cpp_contracts.verification.cleanup import verify_cleanup
from cpp_contracts.verification.transfer import certificate_digest

from async_paths import require
from connection_setup import HERE, LOCK, TOOLS
from handoff_proof import verify
from paging_evidence import _channel, _events
from setup_paths import inspect as setup_paths


CHANNEL = {
    key: "scylla::" + path for key, _, path in
    (line.split("\t") for line in (HERE / "paging_sources.tsv").read_text().splitlines())
    if key in {"slot", "register", "send", "recv", "close", "finish", "abort", "own"}
}
DIAL = "scylla::network::connection::Connection::new"
SPAWN = "scylla::utils::background_tasks::BackgroundTasks::spawn"
WAKE = {
    "replacement": ("Closing a blocked slot invokes the most recent peer waker.",
                    "Exclusive lock, live waiter, faithful clone and replacement, no intervening takeover.",
                    "wake current", "wake old"),
    "prior_close": ("A poll observing closure does not install another waker.",
                    "The peer observes the closed flag under the same lock.",
                    "≡ closed", "≡ waiting task"),
    "taken": ("The registered waker is taken once before invocation.",
              "Normal mutex, waker and destructor operations. Unlock precedes invocation.",
              "closed, silent", "closed, wake task"),
}


def _find(profile, name):
    (key, row), = [(k, r) for k, r in profile["definitions"].items() if r["name"] == name]
    return key, row


def channel(profile):
    units, compiler = {}, {}
    for role, name in CHANNEL.items():
        key, row = _find(profile, name)
        compiler[key] = canonical_digest(row)
        units[role] = dict(def_path=name.removeprefix("scylla::"), effects=row["cleanup_effects"],
                           coroutines=row.get("frames", []))
    register, _ = _find(profile, CHANNEL["register"])
    send, = units["send"]["coroutines"]
    callback, = send["closures"]
    for unit in (units["recv"], callback):
        calls = [b["def_hash"] for b in unit["effects"]["blocks"]
                 if b.get("callee") == units["register"]["def_path"]]
        require(calls == [register], "different waiter registration target")
    return units, compiler


def check_channel(units):
    cases = _channel(units)
    branches = _events(units["register"])
    require(sorted((e[0][2], e[2][2]) for e in branches) ==
            [("None", "std::clone::Clone::clone"), ("Some", "std::clone::Clone::clone_from")],
            "missing initial or replacement registration")
    return cases


def registration(profile):
    # The ordinary caller owns an abort guard only *after* spawn returns.
    # A panic in Registry::push has a different obligation from caller drop.
    key, row = _find(profile, SPAWN)
    sites = [c for c in row["boundaries"]["calls"] if c["body"] == 1]
    calls = {c["name"]: c["block"] for c in sites}
    track = calls["tokio_util::task::TaskTracker::spawn"]
    push = calls["scylla::utils::background_tasks::Registry::push"]
    guard = calls["tokio_util::task::AbortOnDropHandle::<T>::new"]
    require(all(sum(c["name"] == name for c in sites) == 1 for name, block in calls.items()
                if block in {track, push, guard}), "ambiguous registration")
    graph = row["boundaries"]["exit_flow"][0]
    path = [track]
    while path[-1] != guard:
        current = graph[path[-1]]
        require(current["kind"] == "call" and current["normal"] not in path, "changed registration path")
        path.append(current["normal"])
    require(push in path, "registration no longer precedes abort guard")
    unwind = graph[push]["unwind"]
    require(type(unwind) is int and graph[unwind]["cleanup"], "missing registration unwind")
    cleanup = set()
    todo = [unwind]
    while todo:
        pc = todo.pop()
        if pc in cleanup:
            continue
        require(graph[pc]["cleanup"], "registration unwind leaves cleanup")
        cleanup.add(pc)
        todo.extend(graph[pc]["successors"])
    handles = [pc for pc in sorted(cleanup) if graph[pc].get("type") == "tokio::task::JoinHandle<()>"]
    require(handles, "changed registration cleanup")
    return dict(id=key, definition=canonical_digest(row), path=path, registration=push, unwind=unwind,
                cleanup=sorted(cleanup), join_handle_drops=handles,
                open="Prove that registry insertion cannot unwind or account for the task before guard construction.")


def _selected(profile, plan):
    selected = {}
    for name, expected in ((DIAL, 2), (CHANNEL["send"], 1)):
        key, row = _find(profile, name)
        frame, = row["frames"]
        identity = frame["def_hash"]
        entry = plan["frames"][identity]
        require([e["target"] for e in row["uses"] if e["kind"] == "nested-body"] == [identity]
                and entry["owner"] == key and "claim" in entry and len(entry["claim"]["awaits"]) == expected,
                "missing setup or pager suspension " + name)
        selected[name] = identity
    for ty, fields in (("client::pager::PageReceiver", [0, 1]), ("utils::background_tasks::TaskHandle", [0])):
        key, = [k for k, r in profile["instances"].items() if r["kind"] == "drop-glue" and r["args"] == f"[{ty}]"]
        require(plan["glue"][key]["claim"]["owned"] == fields, "missing receiver or task destructor " + ty)
        selected[ty] = key
    return selected


def prove(profile, output, validate, *, tools=TOOLS):
    from test_exit_evidence import controls

    root = output / ("cleanup-" + profile["id"])
    if validate:
        retained = json.loads((root / "report.json").read_text())
        with TemporaryDirectory() as work:
            fresh = Path(work) / root.name
            result = verify_cleanup(profile, LOCK, fresh, tools)
            require(certificate_digest(root, retained, "cleanup") ==
                    certificate_digest(fresh, result, "cleanup"), "different cleanup certificate")
    else:
        retained = verify_cleanup(profile, LOCK, root, tools)
    digest = certificate_digest(root, retained, "cleanup")
    plan = json.loads((root / "spec.json").read_text())
    require(canonical_digest(plan) == retained["binding"]["plan"] and plan["profile"] == profile["id"]
            and plan["invocations"] == canonical_digest(profile["invocations"]), "wrong cleanup plan")
    units, compiler = channel(profile)
    cases = check_channel(units)
    selected = _selected(profile, plan)
    _, constructor = _find(profile, DIAL)
    dial, = constructor["frames"]
    setup, _ = setup_paths(DIAL.removeprefix("scylla::"), dial,
                           profile["invocations"][constructor["unit"]]["features"])
    wake = "wake" + profile["id"]
    receipt = verify(output, {wake: ({"Lib": (HERE / "ExitWake.antt").read_text()}, WAKE)}, validate)[wake]
    dispatch = [f["dispatch"] for f in plan["frames"].values() if "dispatch" in f]
    require(len(dispatch) == len(plan["frames"]), "unexamined generated drop dispatch")
    summary = dict(profile=profile["id"], plan=root.name + "/spec.json", receipt=root.name + "/report.json",
                   digest=digest, theorem=retained["theorem"], assumptions=retained["assumptions"],
                   service=retained["service"] + ["Wake delivery, scheduling and worker termination are separate."],
                   dispatch_states=sum(len(d["arms"]) for d in dispatch),
                   frames=len(plan["frames"]), checked_frames=sum("claim" in f for f in plan["frames"].values()),
                   suspensions=sum(len(f["claim"]["awaits"]) for f in plan["frames"].values() if "claim" in f),
                   glue=len(plan["glue"]), checked_glue=sum("claim" in g for g in plan["glue"].values()),
                   unsupported=plan["unsupported"], selected=selected, setup=setup,
                   registration=registration(profile),
                   channel=dict(project=wake, receipt=receipt, cases=cases, compiler=compiler,
                                properties={name: dict(conclusion=law, premises=premises)
                                            for name, (law, premises, _, _) in WAKE.items()}),
                   rejected=controls(profile, units, selected), full_rust_refinement="unproved",
                   executable=dict(issue="https://github.com/dkropachev/cpp-contracts/issues/205",
                                   status="unproved", inputs=["frames", "sources", "glue", "channel", "registration"]),
                   obligations=Counter())
    by_owner = defaultdict(list)
    for identity, frame in plan["frames"].items():
        by_owner[frame["owner"]].append(identity)
    return (plan, by_owner), summary


def attach(row, profile, evidence, summary):
    """Reference each compiler use from its exact ledger row and retain the next obligation."""
    plan, by_owner = evidence
    cause, identity = row["blocker"], row["id"]
    owner = row.get("owner", identity)
    if identity in summary["channel"]["compiler"]:
        row["pager_wake"] = dict(project=summary["channel"]["project"], digest=summary["channel"]["receipt"],
                                 definition=summary["channel"]["compiler"][identity])
    if identity == summary["registration"]["id"]:
        row["registration"] = summary["registration"]
    if cause not in {"async", "drop", "panic"} and identity not in plan["frames"]:
        return
    observation = dict(profile=plan["profile"], plan=summary["plan"], key=owner)
    if identity in plan["frames"]:
        section, entry = "frames", plan["frames"][identity]
        law = "frame-cleanup" if "claim" in entry else "drop-dispatch"
        gap = entry.get("open", "Caller obligations, library behavior and child wake service remain open.")
    elif cause == "async":
        section, entry = "frames", by_owner.get(owner, [])
        observation["children"] = entry
        gap = ("Constructor-to-frame refinement and child runtime contracts remain open." if entry
               else "No concrete frame for this declaration or synthetic body.")
        law = None
    elif owner in plan["glue"]:
        section, entry = "glue", plan["glue"][owner]
        if "claim" in entry:
            law = "ordered-struct-drop"
        else:
            law = "exceptional-descent" if entry["routing"].get("sites") else None
        gap = entry["routing"].get("open") or entry.get(
            "open", "Field obligations checked. Destructor effects and progress remain open.")
    else:
        section, entry = "sources", plan["sources"][owner]
        matches = []
        for i, graph in enumerate(profile["definitions"][owner]["boundaries"]["exit_flow"]):
            for pc, block in enumerate(graph or []):
                if block["kind"] != ("assert" if cause == "panic" else "drop"):
                    continue
                if row["category"] == "boundary" and cause == "drop" and block["type"] != row["name"]:
                    continue
                matches.append([i, pc])
        require(matches, "unmatched drop or panic " + owner)
        observation["sites"] = matches
        gaps = [entry["bodies"][i]["open"] for i, _ in matches if "open" in entry["bodies"][i]]
        law = None if gaps else "exceptional-descent"
        gap = gaps[0] if gaps else ("Prove assertion truth on the admitted inputs." if cause == "panic"
                                    else "Prove field liveness and destructor behavior at this use.")
    row["cleanup"] = dict(observation, section=section, entry=canonical_digest(entry))
    if gap:
        row["cleanup"]["remaining"] = gap
    if cause in {"async", "drop", "panic"}:
        summary["obligations"][cause] += 1
        row["reason"] = gap
    if law:
        row["claims"] = [*row["claims"], dict(property=law, outcome="conditional", profile=plan["profile"],
                         source=canonical_digest(row["cleanup"]), theorem=summary["theorem"], receipt=summary["receipt"],
                         digest=summary["digest"], assumptions=summary["assumptions"] + summary["service"])]
        row["outcome"] = "unproved"
