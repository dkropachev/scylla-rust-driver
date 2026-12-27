"""Change selected MIR after source selection and before deriving the paging rules."""

from copy import deepcopy
import re

from cpp_contracts.verification.check import invoke

from async_paths import require
from paging_evidence import _channel, _cursor, _fill, _store, _worker_drops


def controls(units):
    result = {}

    def reject(label, checker, changed, reason):
        try:
            checker(changed)
        except ValueError as exc:
            require(reason in str(exc), f"unrelated rejection of {label}: {exc}")
            result[label] = str(exc)
            return
        raise AssertionError("accepted " + label)

    for first in (True, False):
        role = "process_first_page" if first else "process_next_page"
        unit = deepcopy(units[role])
        statements = [s for b in unit["effects"]["blocks"] for s in b.get("statements", ())]
        write, = [s for s in statements if s.get("dest") == [1, "*", ".paging_state"]]
        write["value"] = {"copy": write["dest"]}
        observed = _store(unit, first)
        require(observed["store"] == "keep", "failed to distinguish stale continuation")
        result["reuse-" + role] = observed["store"]

    unit = deepcopy(units["fill"])
    wake, = [b for b in unit["effects"]["blocks"] if b.get("callee") == "std::task::Waker::wake_by_ref"]
    wake["callee"] = "std::mem::drop"
    reject("lost-activity", _fill, {**units, "fill": unit}, "empty page lost self-wake")

    unit = deepcopy(units["step"])
    advance, = [s for b in unit["effects"]["blocks"] for s in b.get("statements", ())
                if s.get("dest") == [1, "*", ".at"]]
    advance["value"] = {"copy": advance["dest"]}
    reject("repeat-row", _cursor, {**units, "step": unit}, "byte cursor drift")

    unit = deepcopy(units["step"])
    unit["effects"]["blocks"][0]["args"][1] = {"usize": 2}
    result["two-rows"] = _cursor({**units, "step": unit})["debit"]

    unit = deepcopy(units["abort"])
    unit["effects"]["blocks"][0]["callee"] = "std::mem::forget"
    reject("detach", _channel, {**units, "abort": unit}, "abort-on-drop ownership")

    unit = deepcopy(units["fetch_next"])
    guard, = [b for b in unit["coroutines"][0]["drop_blocks"]
              if not b["cleanup"] and b.get("drop_type") == "client::in_flight::InFlightGuard"]
    guard["kind"] = "goto"
    reject("leak-guard", _worker_drops, {**units, "fetch_next": unit}, "guard must follow")

    unit = deepcopy(units["send"])
    closure, = unit["coroutines"][0]["closures"]
    predicate, = [b for b in closure["effects"]["blocks"] if b.get("callee", "").endswith("::is_some")]
    predicate["callee"] = "std::option::Option::<T>::is_none"
    reject("overwrite", _channel, {**units, "send": unit}, "missed backpressure")
    return result


def reject_models(output, source, bindings, tools):
    """Require stale projections and false progress obligations to fail at the target theorem."""
    results = {}
    for name, theorem, before, after in (
        ("first", "continuation", None, None),
        ("later", "continuation", None, None),
        ("debit", "cursor", None, None),
        ("budget", "decreases", "next (publish p r) = rank p zero 1 r", "next (publish p r) = rank p 1 1 r"),
        ("infinite", "drains", "Leads (active (rank pages zero zero rows)) finished",
         "Leads (active (suc (rank pages zero zero rows))) finished"),
        ("abort", "cleanup", "Leads dropped released", "Leads dropped orphan"),
    ):
        project = output / ("model" if before is None else "progress")
        original = (project / "src/Lib.antt").read_text()
        root = output / "negative" / name
        (root / "src").mkdir(parents=True)
        if before is None:
            changed = deepcopy(source)
            if name == "debit":
                changed["cursor"]["debit"] = source["mutations"]["two-rows"]
            else:
                key = "first" if name == "first" else "next"
                changed[name]["store"] = source["mutations"][f"reuse-process_{key}_page"]
            before, after = bindings(source), bindings(changed)
        else:
            (root / "src/Temporal.antt").write_bytes((project / "src/Temporal.antt").read_bytes())
        require(original.count(before) == 1 and before != after, "ambiguous pager mutation")
        (root / "src/Lib.antt").write_text(original.replace(before, after))
        (root / "antt-project.json").write_bytes((project / "antt-project.json").read_bytes())
        log = root / "antt.log"
        result = invoke([tools.antt, "check", "src"], root, log, timeout=tools.timeout,
                        environment={"ANTT_CACHE_DIR": str(output / "negative/cache")})
        diag = rf"(TypeMismatch|BoundaryMismatch|NoProofFound|TacticRefused): .*?in `{theorem}`[):]"
        require(result["status"] == "unproved" and result["exit_code"] and re.search(diag, log.read_text()),
                f"expected {name} rejection at {theorem}, see {log}")
        results[name] = result
    return results
