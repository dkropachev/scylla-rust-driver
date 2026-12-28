"""Mutate compiler output after source selection and independently break the temporal claim."""

from copy import deepcopy

from cpp_contracts.rust_frontend.refinement import make_obligations
from cpp_contracts.verification.trace import check_concrete_progress, generate_transfer, TransferFailure

from async_paths import require
from completion import MODES, compose
from completion_evidence import METHODS, REVIEWED_BODIES, _admission, _frame, _paths, _select


def _stalled(spec, mode, state):
    """A driver-internal loop can be fair to every external provider."""
    for side in ("concrete", "abstract"):
        system = spec[side]
        require(state in system["states"], "missing control site")
        edge = {"from": state, "event": "spin", "to": state}
        if side == "concrete":
            edge["operation"] = next(e["operation"] for e in system["transitions"].values()
                                     if e["from"] == state)
        system["transitions"]["spin"] = edge
        for fair in system["fairness"].values():
            fair.append("spin")
    witness = check_concrete_progress(spec, mode)
    require(witness["status"] == "violated" and witness["cycle"], "missed fair postprocessing stall")
    try:
        generate_transfer(spec, "stalled")
    except TransferFailure as exc:
        require(exc.stage == "abstract-progress", "wrong failure for fair stall")
        return witness
    raise AssertionError("generated a progress certificate for a fair infinite execution")


def check_completion_rejections(driver, evidence):
    selected = _select(driver, METHODS, REVIEWED_BODIES)
    failures = {}

    def reject(label, check, *args):
        try:
            check(*args)
        except ValueError as exc:
            failures[label] = str(exc)
            return
        raise AssertionError("accepted " + label)

    token = deepcopy(selected["admit"])
    call, = [b for b in token["effects"]["blocks"] if b.get("callee", "").endswith("::token")]
    call["callee"] = "skip-token"
    reject("skip-token", _admission, {**selected, "admit": token})

    # Keep the selected source identities. The promoted and lowered checks
    # must detect failures independently of the source span restrictions.
    for role in ("query_unpaged", "execute_unpaged", "cache_batch", "prepare_batch", "pager_result"):
        frame = deepcopy(_frame(role, selected[role]))
        returns = [b for b in frame["poll_blocks"] if b.get("result_variant") == "Ready"]
        for b in returns:
            b["result_variant"] = "Pending"
        reject("missing-return-" + role, _paths, role, frame, selected)

    frame = deepcopy(_frame("handle_response_side_effects", selected["handle_response_side_effects"]))
    post, = [b for b in frame["poll_blocks"] if b.get("callee") == METHODS["handle_set_keyspace_response"]]
    post["normal"] = post["block"]
    post["successors"] = [post["block"]]
    reject("blocked-keyspace", _paths, "handle_response_side_effects", frame, selected)

    for role in ("query_iter", "execute_bound_single_page", "do_refresh_metadata", "cache_execute_iter"):
        frame = deepcopy(_frame(role, selected[role]))
        into = next(b for b in frame["blocks"] if b.get("callee") == "std::future::IntoFuture::into_future")
        into["facts"]["args"] = [{"copy": [1, 0]}]
        reject("substitute-child-" + role, _paths, role, frame, selected)

    for mode, site in zip(MODES, ("conversion", "keyspace", "prepare", "metadata", "decide", "dropping"),
                          strict=True):
        spec = make_obligations(**compose(evidence, mode), sources={}, tools={})
        if mode in ("outer", "inner", "agreement", "cancel"):
            require(not {"write", "reply", "reserve", "dispatch", "detect", "ordering"} & spec["premises"].keys(),
                    "guarded operation assumed peer service")
        if mode == "outer":
            require("workers" not in spec["premises"], "expiry assumed postprocessing progress")
        failures["stall-" + mode] = _stalled(spec, mode, site)
    return failures
