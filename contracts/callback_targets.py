"""Check timeout registrations, closure forwarding and one retry implementation."""

from hashlib import sha256
from pathlib import Path

from cpp_contracts import verification
from cpp_contracts.rust_frontend.callbacks import callback_contract, callback_obligations, callback_result
from cpp_contracts.shared.schema import canonical_digest

from async_paths import require
from callbacks import SESSION
from execution_limits import ENTRIES, NAMES
from handoff_proof import HERE, verify
from public_api import ROOT

RUN = "scylla::client::limits::ExecutionLimits::run"
NESTED = "::{closure#0}"
PAGES = "scylla::client::pager::PagingExecutor::query_remaining_pages" + NESTED
DURATION = "std::time::Duration"
POINTER = f"fn({DURATION}) -> "
RETRY = "policies::retry::retry_policy::"
METHOD = RETRY + "RetrySession::decide_should_retry"
FALLTHROUGH = "policies::retry::fallthrough::FallthroughRetrySession"
TARGETS = {
    "ExecutionError": ("execute", "scylla::errors::ExecutionError::RequestTimeout"),
    "PrepareError": ("prepare", "scylla::errors::PrepareError::RequestTimeout"),
    "UseKeyspaceError": ("keyspace", "scylla::errors::UseKeyspaceError::RequestTimeout"),
    "PagerExecutionError": ("first", "scylla::client::session::pager_timeout"),
    "NextPageError": ("later", PAGES + NESTED),
}
VARIANTS = {
    ("errors::ExecutionError", "RequestTimeout"): "executionTimeout",
    ("errors::PrepareError", "RequestTimeout"): "prepareTimeout",
    ("errors::UseKeyspaceError", "RequestTimeout"): "keyspaceTimeout",
    ("errors::RequestError", "RequestTimeout"): "requestTimeout",
    ("errors::PagerExecutionError", "NextPageError"): "pageError",
    ("client::pager::NextPageError", "RequestFailure"): "requestFailure",
}
LAWS = {
    "all_targets": (
        "The selected implementation satisfies the stated law for the complete input and effect.",
        "Prove membership of the actual target with its substitutions and the same law for "
        "every local candidate and admitted extension, including their panic and progress behavior.",
        "run target input", "run (suc target) input"),
    "forwarding": (
        "The expiry handler calls its captured pointer once with the captured duration. "
        "Return, private effects, unwinding and nontermination follow that invocation.",
        "On Elapsed, unwrap_or_else invokes the handler with valid shared captures. "
        "The pointer observation includes all relevant effects and its exit.",
        "blocked state", "panic state"),
    "timeout": (
        "The registered constructors return the matching timeout error with the original duration "
        "and preserve private state without panic or further calls.",
        "Forwarding assumptions, initialized frame, normal execution of rustc's pointer conversion "
        "and closure shim. This starts at the timeout branch, without claiming the timer fires.",
        "expected target n", "expected target (suc n)"),
    "fallthrough": (
        "The fallthrough callback returns DontRetry without changing the session or panicking.",
        "The speculative fiber calls the checked FallthroughRetrySession override on a valid "
        "exclusive receiver and RequestInfo. Other policies need separate evidence.",
        "dontRetry state", "retrySame state"),
}


def one(items, detail):
    items = list(items)
    require(len(items) == 1, detail)
    return items[0]


def registration(profile, run):
    # Inventory actual calls, not just items whose addresses were taken.
    defs = profile["definitions"]
    expected = {"scylla::client::session::Session::" + key + NESTED: error
                for key, error in ENTRIES.items()}
    expected[PAGES] = "NextPageError"
    known = {r["name"] for r in defs.values()}
    for method, error in (("execute_unstable", "ExecutionError"),
                          ("execute_iter_preserialized", "PagerExecutionError")):
        path = "scylla::client::session::Session::" + method + NESTED
        if path in known:
            expected[path] = error
    calls = []
    for owner, row in defs.items():
        for call in row["boundaries"]["calls"]:
            if call.get("target") != run:
                continue
            name = row["name"]
            require(name in expected, "unexpected timeout registration " + name)
            error = expected.pop(name)
            role, target_name = TARGETS[error]
            ptr = one(call.get("pointers", ()), "missing timeout pointer " + name)
            target = ptr["reified"]
            output = ("client::pager::" if name == PAGES else "errors::") + error
            require(ptr["argument"] == 2 and ptr["pointer"]["type"] == POINTER + output
                    and target and target["name"] == target_name and target["id"] in defs
                    and defs[target["id"]]["name"] == target_name
                    and any(e["target"] == target["id"] and e["kind"] in ("function-item", "nested-body")
                            for e in row["uses"]), "unchecked timeout target " + name)
            calls.append(dict(owner=owner, role=role, site=call))
    require(not expected, "missing timeout registrations " + str(sorted(expected)))
    return calls


def constructor(row, role):
    args, call, expr = callback_result(row)
    position = 2 if role == "later" else 1
    require(len(args) == position and args[-1] == DURATION and call is None,
            "wrong timeout constructor " + role)
    wrappers = []
    while expr[0] == "construct":
        require(len(expr) == 4 and expr[1:3] in VARIANTS, "unreviewed timeout wrapper " + role)
        wrappers.append(VARIANTS[expr[1:3]])
        expr = expr[3]
    require(expr == ("argument", position) and wrappers, "lost timeout duration " + role)
    return " (".join(wrappers) + " n" + ")" * (len(wrappers) - 1)


def handler(profile, run, frame, inner, observations):
    defs = profile["definitions"]
    capture = one(observations[inner]["environments"], "missing timeout environment")
    outer = one(observations[frame]["environments"], "missing timer future")
    require(outer["owner"] == run and len(outer["fields"]) == 3 and
            outer["fields"][2] == dict(mode="value", type=POINTER + "E", value={"copy": [3]}),
            "timer lost pointer argument")
    require(capture["owner"] == frame and [(f["type"], f["mode"]) for f in capture["fields"]]
            == [("&" + POINTER + "E", "shared"), ("&" + DURATION, "shared")],
            "changed timeout capture order or ownership")
    pointer, duration = capture["borrows"]
    require(pointer and duration and pointer["names"] == ["expired"] and duration["names"] == ["duration"]
            and pointer["local"] == duration["local"] and pointer["variant_field"] == [4, 0]
            and duration["variant_field"] == [4, 1]
            and pointer["writes"] == [{"copy": [pointer["local"], "*", 2]}]
            and len(duration["writes"]) == 1 and duration["writes"][0]
            and duration["writes"][0].get("copy", [])[1:] == [".max_request_duration", "Some", 0],
            "changed timeout capture origins")
    passed = one((c for c in defs[frame]["boundaries"]["calls"]
                  if c.get("name") == "std::result::Result::<T, E>::unwrap_or_else"),
                 "missing timeout invocation")
    closure = one(passed["closures"], "missing timeout closure")
    require((passed["body"], passed["block"]) == (capture["body"], capture["block"])
            and closure["target"] == inner and closure["argument"] == 1
            and closure["closure"]["value"] == {"move": [int(capture["destination"][1:])]},
            "wrong timeout callback")
    # Bind the direct writes to the enclosing branch. A local write list
    # alone does not exclude aliasing or a different timer.
    row = defs[frame]
    start, end = (row["source"][which] for which in ("begin", "end"))
    path = "scylla/src/client/limits.rs"
    text = (ROOT / path).read_bytes()
    actual = text[start["offset"]:end["offset"]]
    require(start["file"] == end["file"] == path and
            profile["invocations"][row["unit"]]["inputs"]["<workspace>/" + path] == sha256(text).hexdigest()
            and actual.split() == b"""{
        match self.max_request_duration {
            None => request.await,
            Some(duration) => tokio::time::timeout(duration, request)
                .await
                .unwrap_or_else(|_| Err(expired(duration))),
        }
    }""".split(), "different timer branch")
    args, invoke, result = callback_result(defs[inner])
    site = one(defs[inner]["boundaries"]["calls"], "extra timeout call")

    def field(slot):
        return ("project", ("project", ("argument", 1), slot), "*")

    require(args == (closure["closure"]["type"], "tokio::time::error::Elapsed")
            and site["indirect"] == POINTER + "E" and site["body"] == 1
            and invoke == (site["block"], field(0), (field(1),))
            and result == ("construct", "std::result::Result", "Err", ("result",)),
            "changed timeout pointer, argument or result")
    return inner, "indirect-call", site["indirect"]


def dispatch(defs, fiber, method, selected):
    site = one((c for c in defs[fiber]["boundaries"]["calls"] if c.get("name") == "scylla::" + METHOD),
               "missing retry dispatch")
    require(site["target"] == method and site["receiver"]["mode"] == "unique"
            and site["receiver"]["type"] == "&mut dyn " + RETRY + "RetrySession",
            "changed retry receiver or method")
    row = defs[selected]
    require(row["implements"] == method and row["name"] == "scylla::" + SESSION
            and not row["unsafe"], "unchecked retry override " + row["name"])
    args, call, result = callback_result(row)
    require(args == ("&mut " + FALLTHROUGH, RETRY + "RequestInfo<'_>") and call is None
            and result == ("construct", RETRY + "RetryDecision", "DontRetry"),
            "wrong fallthrough decision or effects")
    return fiber, "trait-dispatch", site["dispatch"]


def check_callbacks(profile, output, validate):
    from test_callback_targets import controls

    defs = profile["definitions"]
    observations = callback_obligations(profile)

    def find(name):
        return one((key for key, row in defs.items() if row["name"] == name), "missing or duplicate " + name)

    run, frame, inner = (find(RUN + NESTED * level) for level in range(3))
    fiber = find("scylla::" + NAMES["fiber"] + NESTED)
    method, selected = find("scylla::" + METHOD), find("scylla::" + SESSION)
    pointer = handler(profile, run, frame, inner, observations)
    retry = dispatch(defs, fiber, method, selected)
    calls = registration(profile, run)
    targets = {}
    code = []
    for role, name in TARGETS.values():
        key = find(name)
        require({c["site"]["pointers"][0]["reified"]["id"] for c in calls if c["role"] == role} == {key},
                "missing timeout role " + role)
        if role == "later":
            env = one(observations[key]["environments"], "missing paging callback")
            require(not env["fields"], "capturing paging constructor")
        code.append(f"invoke {role} n = " + constructor(defs[key], role))
        targets[role] = key

    rejected = controls(profile, observations, run, frame, inner, fiber, method, selected, calls)
    module = (HERE / "CallbackTargets.antt").read_text()
    module = module.replace("-- TARGETS", "\n".join(code)).replace("-- DECISION", "dontRetry state")
    project = "callbacks" + profile["id"]
    rules = Path(verification.__file__).with_name("Callback.antt").read_text()
    modules = {"Lib": module.replace("PROJECT.Callback", project + ".Callback"), "Callback": rules}
    receipt = verify(output, {project: (modules, LAWS)}, validate)[project]
    for observation in observations.values():
        observation["contract"] = callback_contract(observation)
    related = {fiber, method, selected, run, frame, inner, *targets.values(), *(c["owner"] for c in calls)}
    summary = dict(
        profile=profile["id"], observations=len(observations), project=project, receipt=receipt,
        properties={name: dict(outcome="conditional", conclusion=law, premises=premises)
                    for name, (law, premises, _, _) in LAWS.items()},
        compiler={key: canonical_digest(defs[key]) for key in sorted(related)},
        registrations=calls, targets=targets, pointer=pointer, handler=inner, frame=frame, run=run,
        dispatch=retry, method=method, checked_override=selected, rejected=rejected,
        coverage="partial", full_rust_refinement="unproved")
    for identity, laws in ((pointer, ["forwarding", "timeout"]), (inner, ["forwarding", "timeout"]),
                           (retry, ["fallthrough"]), (targets["later"], ["timeout"])):
        observations[identity]["conditional"] = dict(project=project, receipt=receipt, laws=laws)
    observations[retry]["unproved_overrides"] = sorted(set(observations[retry]["overrides"]) - {selected})
    observations[retry]["gap"] = "Other receivers, including downstream policies, need separate provider contracts."
    observations[pointer]["gap"] = "Timer scheduling, frame validity, shim correspondence and unobserved callers."
    return observations, summary


def attach(row, observations, report):
    key = row["id"]
    if row["blocker"] not in {"closure", "dispatch", "indirect"} and key not in observations:
        return
    identity = (row["owner"], row["kind"], row["name"]) if "owner" in row else key
    require(identity in observations, "missing callback evidence for " + key)
    observation = observations.pop(identity)
    observation["profile"] = report["profile"]
    row["callback"] = observation
    if "conditional" not in observation:
        return
    for law in observation["conditional"]["laws"]:
        row["claims"] = [*row["claims"], dict(
            property="callback-" + law, outcome="conditional", profile=report["profile"],
            source=canonical_digest(observation), theorem=report["project"] + "." + law,
            receipt=report["project"] + "/report.json", digest=report["receipt"],
            assumptions=[report["properties"][law]["premises"]])]
    row["outcome"] = "unproved"
    row["reason"] = observation["gap"]
