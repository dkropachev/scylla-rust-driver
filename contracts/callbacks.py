"""Check the fallthrough callback separately from the request's policy assumptions."""

from copy import deepcopy
from hashlib import sha256

from cpp_contracts.rust_frontend.refinement import make_obligations, rust_source
from cpp_contracts.verification.transfer import verify_transfer

from async_evidence import read, transfer
from async_paths import require
from timeout_evidence import ROOT

SESSION = ("<policies::retry::fallthrough::FallthroughRetrySession as "
           "policies::retry::retry_policy::RetrySession>::decide_should_retry")
FILE = "scylla/src/policies/retry/fallthrough.rs"


def _return(effects):
    """Only accept a straight-line assignment of one fieldless variant to the result."""
    block, = effects["blocks"]
    require(effects["arguments"] == 2 and not effects["closures"] and block["block"] == 0
            and block["kind"] == "return" and not block["cleanup"] and not block["successors"],
            "unsupported callback control flow")
    assignment, = block["statements"]
    value = assignment["value"]
    require(assignment["dest"] == [0] and value["type"] == "policies::retry::retry_policy::RetryDecision"
            and value["fields"] == [] and value["variant"] == "DontRetry", "wrong retry decision")
    return value["variant"]


def _check_rejections(effects):
    """Mutate MIR before the shape check, independent of source freshness."""
    for change in ("ignore", "loop"):
        broken = deepcopy(effects)
        block, = broken["blocks"]
        if change == "ignore":
            block["statements"][0]["value"].update(variant="IgnoreWriteError")
        else:
            block.update(kind="goto", successors=[0])
        try:
            _return(broken)
        except ValueError:
            continue
        raise AssertionError("accepted callback mutation " + change)


def _fallthrough(bundle, tools):
    profile, = [p for p in bundle["profiles"] if p["status"] == "extracted"]
    unit, = [u for u in profile["units"] if u["source_receipt"]["def_path"] == SESSION]
    source = rust_source(bundle, unit)
    begin, end = (unit["source"][key] for key in ("begin", "end"))
    require(source["source_revision"] and source["source_dirty"] is False
            and source["profile"]["crate_name"] == "scylla" and begin["file"] == end["file"] == FILE,
            "expected a clean scylla fallthrough definition")
    text = (ROOT / FILE).read_bytes().replace(b"\r\n", b"\n")[begin["offset"]:end["offset"]]
    require(sha256(text).hexdigest() == source["source_sha256"] and text.split() ==
            b"fn decide_should_retry(&mut self, _query_info: RequestInfo) -> RetryDecision { "
            b"RetryDecision::DontRetry }".split(), "unexpected callback source")
    effects = unit["source_receipt"]["effects"]
    decision = _return(effects)
    _check_rejections(effects)
    # The assignment is internal. Only returning to the caller is observable.
    step = {"from": "called", "to": "assigned", "event": None, "operation": "decide"}
    done = {"from": "assigned", "to": decision, "event": "return", "operation": "decide"}
    return dict(
        sources={"decide": source}, tools=tools, premises={},
        operations={"decide": dict(owner="driver", binding="decide")},
        claims={"fallthrough": dict(kind="progress", trigger=["called"], outcome=["DontRetry"],
                                     allowed_premises=[])},
        concrete=dict(initial="called", states=["called", "assigned", decision], terminal={decision: decision},
                      transitions={"assign": step, "return": done}, fairness={}),
        abstract=dict(initial="called", states=["called", "DontRetry"], terminal={"DontRetry": "DontRetry"},
                      transitions={"return": {"from": "called", "to": "DontRetry", "event": "return"}},
                      fairness={}),
        abstraction={"called": "called", "assigned": "called", decision: "DontRetry"},
    )


def verify_callback(bundle, lock, root, proof_tools, progress):
    """The callback certificate discharges no obligation for an arbitrary trait object."""
    if not progress["passed"]:
        return dict(passed=False, status="unproved", reason="missing verified runner evidence")
    tools = progress["inputs"]

    def derive():
        return _fallthrough(bundle, tools)

    output = root / "fallthrough"
    try:
        spec = make_obligations(**derive())
    except (ValueError, TypeError, KeyError) as exc:
        return dict(passed=False, status="unsupported", reason=str(exc))
    report = verify_transfer(spec, lock, output, proof_tools, derive=derive)
    if not report["passed"]:
        return report
    transfer(output, report, tools, derive())

    # The runner evidence independently replays each premise omission. Demand
    # the actual retry and callback stalls, not just a count of failed claims.
    timed = progress["claims"]["timeout"]
    untimed = timed["lemmas"]["untimed"]
    controls = {}
    for mode, row, premise, event in (
        ("timeout", timed, "cooperative", "non-yielding-poll"),
        ("untimed", untimed, "plan", "unbounded-retries"),
    ):
        witness = row["counterexamples"][premise]
        edges = read(root / "async/timeout" / mode / "spec.json")["concrete"]["transitions"]
        require(witness["status"] == "violated" and witness["cycle"]
                and all(edges[edge]["event"] == event for _, edge, _ in witness["cycle"]),
                "missing callback omission witness")
        controls[premise] = event
    return dict(passed=True, status="checked", theorem=report["claims"]["fallthrough"]["theorem"],
                proof=report["fingerprint"], source=spec["sources"]["decide"], controls=controls)
