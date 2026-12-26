"""Live control-flow obligations for the production request and retry futures."""

from cpp_contracts.rust_frontend.progress import check_poll_progress
from cpp_contracts.shared.schema import canonical_digest

from async_paths import SET, SPEC, require

QUEUE = "The receiver frees capacity in queue order for this waiter or the channel closes."
RESPONSE = "A matching response or detected connection failure is published to this slot."
SELECTION = "A timer expires or an outstanding attempt settles and select exposes an enabled branch."


def retry_rank(proof, paths):
    """Cover every generated Ready continuation with a decreasing or terminal route."""
    report = {
        "rank": "2 * retries + active + armed",
        "domain": "natural numbers, with armed in {0,1}",
        "assumptions": [
            "Each push adds one attempt. Each selected stream item removes exactly one.",
            "Only an armed timer can fire. It remains fused until set installs a new timer.",
            "Selection labels distinguish timer and task. The same task set and budget persist across polls.",
            "The retry counter changes only by the checked reservation helper or by reset to zero.",
            "The policy returns a finite count. An enabled timer advances and a live attempt eventually settles.",
        ],
        "steps": [],
    }
    try:
        require(proof["status"] == "conditional" and paths["passed"], "missing selection or origin check")
        state, = proof["awaits"]["states"]
        poll = state["poll"]
        key = str(state["variant"]) + ".ready"
        # Match the full promoted poll suffix to the independently checked
        # origin paths. On a backedge the path resumes at the same loop
        # header and repeats its original setup up to the next selection.
        observed = {}
        for events, end, blocks in proof["promoted"][key]:
            matches = set()
            for row in paths["paths"]:
                trace = row["blocks"]
                idx = trace.index(poll)
                suffix = trace[idx:]
                if end[0] == "poll":
                    if len(suffix) >= len(blocks) or blocks[len(suffix)] not in trace[:idx]:
                        continue
                    suffix += trace[trace.index(blocks[len(suffix)]):idx + 1]
                if tuple(suffix) == blocks:
                    matches.add(row["route"])
            route, = matches
            require(observed.setdefault((events, end), route) == route, "ambiguous Ready path")

        for index, (events, end, blocks) in enumerate(proof["segments"][key]):
            route = observed[events, end]
            calls = [e[2] for e in events if e[0] == "call"]
            push = calls.count(SET + "push")
            rearm = calls.count("std::pin::Pin::<Ptr>::set")
            timer = events[0] == ("branch", 0)
            require(timer == (route in ("launch", "spent")), "wrong select arm")
            require(push == rearm == int(route == "launch"), "launch and timer reset differ")
            require(calls.count(SPEC + "reserve_retry") == int(timer), "missing retry guard")
            # A plan reset can only reduce the upper bound further.
            retry_delta = -int(route == "launch")
            active_delta = push - int(not timer)
            armed_delta = rearm - int(timer)
            terminal = route in ("return-result", "ignored-done", "exhausted-done")
            require(terminal == (end[0] == "returned"), "wrong loop exit")
            delta = 2 * retry_delta + active_delta + armed_delta
            require(terminal or delta < 0, "nondecreasing backedge")
            report["steps"].append(dict(index=index, route=route, blocks=blocks, terminal=terminal,
                                        delta_upper_bound=delta, changes=[retry_delta, active_delta, armed_delta]))
        require({s["route"] for s in report["steps"]} == {r["route"] for r in paths["paths"]} - {"pending"},
                "incomplete retry routes")
        return dict(report, status="conditional")
    except (IndexError, KeyError, TypeError, ValueError) as exc:
        return dict(report, status="unsupported", reason=str(exc))


def live_awaits(inventory, requests, launches):
    units = inventory["profiles"][0]["definitions"]

    def frames(suffix):
        unit, = [u for u in units if u["qualified_name"].endswith(suffix)]
        return sorted(unit["source_receipt"]["coroutines"], key=lambda f: len(f["def_path"]))

    outer, inner = frames("RouterHandle::send_request")
    execute, = frames(SPEC + "execute")
    checks = {
        "reservation": check_poll_progress(inner, {3: QUEUE}),
        "request": check_poll_progress(outer, {
            3: "The nested reservation completes and submit or error propagation returns.",
            4: RESPONSE,
        }),
        "selection": check_poll_progress(execute, {3: SELECTION}, one_step=True),
    }
    checks["retry_rank"] = retry_rank(checks["selection"], launches["paths"])
    return {
        "checks": checks,
        "origins": {"requests": canonical_digest(requests), "launches": canonical_digest(launches)},
        "passed": requests["passed"] and launches["passed"]
                  and all(r["status"] == "conditional" for r in checks.values()),
    }
