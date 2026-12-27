"""Bind snapshot selection and projected observer events, then replay both kernels."""

from pathlib import Path

from cpp_contracts.shared.schema import canonical_digest
from cpp_contracts.verification.temporal import ProgressClaim, verify_progress_model

from async_paths import require
from attempt_consistency import _units
from observer_events import inspect_events
from profile_snapshot import Definitions, inspect_control, inspect_kinds, inspect_profile

HERE = Path(__file__).parent
CLAIMS = (
    ProgressClaim("validation", "Empty seeds and zero keepalive are rejected in that order.",
                  {"validation": "Ordinary Session::connect branches on validation before setup."},
                  {"validation": "bypass"}),
    ProgressClaim("precedence", "A statement override wins. Otherwise use the built field, including its default.",
                  {"order": "Use the selected handle and left-biased Option fallback."}, {"order": "reversed"}),
    ProgressClaim("zero_timer", "A zero duration is present. Only an absent profile timeout disables its timer.",
                  {"option": "Duration zero remains distinct from the absence of a value."},
                  {"option": "lost_timer"}),
    ProgressClaim("snapshot", "Every dispatch retains the settings resolved from a single version.",
                  {"load": "One atomic ArcSwap load of the selected handle. Keep the immutable profile or "
                           "copied settings and cloned Arc identities for the lifetime of the request."},
                  {"load": "reload"}),
    ProgressClaim("events", "Projected next events in both builds are permitted for the request or fiber.",
                  {"sites": "Normal Rust control flow, valid resumes and one invocation at each visited site.",
                   "ids": "Listener returns fresh IDs and records calls under their supplied identities."},
                  {"sites": "duplicate", "ids": "collision"}),
    ProgressClaim("prefix", "Closed and unfinished attempt IDs account for all starts. A dropped runner "
                  "does not complete its request. A normal result and an inner timeout each complete it once.",
                  {"pairing": "Each history callback closes a distinct open ID of this request.",
                   "drops": "Expiry, loser drop and cancellation can leave attempt IDs unfinished."},
                  {"pairing": "extra", "drops": "unfinished"}),
    ProgressClaim("isolation", "Erasing passive hooks leaves the same projected functional state on every prefix.",
                  {"frame": "Each callback returns normally, changing only unobserved private state.",
                   "races": "Match the schedule, peer, timer and cancellation choices and external inputs.",
                   "policy": "Match decisions including any consumption of metrics and elapsed time."},
                  {"frame": "active", "races": "delayed", "policy": "feedback"}),
    ProgressClaim("completion", "The live request wrapper delivers a result after its final callback.",
                  {"start": "Initial listener returns without panic or reentrant waiting.",
                   "runner": "The live runner resolves under its timeout or finite-work and peer premises. "
                             "Attempt callbacks, tracing, feedback and cleanup complete.",
                   "finish": "The final callback returns normally, including after expiry."},
                  {"start": "blocked", "runner": "stalled", "finish": "panic"}),
)


def inspect_observers(driver, metrics):
    defs = Definitions(driver, metrics)
    units = _units(driver)
    return dict(profile=inspect_profile(driver, defs, units), kinds=inspect_kinds(driver),
                control=inspect_control(driver, defs), events=inspect_events(defs, units, metrics),
                sources={key: canonical_digest(unit) for key, unit in units.items()},
                helpers=defs.digests, configuration=driver["profiles"][0]["configuration"])


def _table(name, edges):
    require(edges, "empty observer projection")
    value = "end"
    for start, finish in reversed(edges):
        value = f"edge {start} {finish} ({value})"
    return f"abbrev {name} : Edges\n{name} = {value}\n"


def match_edges(off, on):
    """Equality of projected edge sets. Histories and schedules can differ."""
    require(off == on, "metrics changed projected observer edges")


def verify_observers(driver, measured, lock, output, tools):
    require(driver["source_revision"] == measured["source_revision"], "unmatched metrics source")
    binding = dict(source_revision=driver["source_revision"], disabled=inspect_observers(driver, False),
                   enabled=inspect_observers(measured, True))
    off, on = [binding[mode]["events"]["edges"] for mode in ("disabled", "enabled")]
    match_edges(off, on)
    output.mkdir(parents=True)
    source = output / "Observers.antt"
    template = (HERE / "Observers.antt").read_text()
    require(template.count("-- MIR EDGES") == 1, "missing observed paths in theorem")
    source.write_text(template.replace("-- MIR EDGES", _table("disabled", off) + _table("enabled", on)))
    context = ["Observers.antt", "profile_snapshot.py", "observer_events.py", "attempt_consistency.py",
               "page_consistency.py", "timeout_evidence.py", "execution_limits.py", "poll_work.py"]
    model = verify_progress_model(source, CLAIMS, lock, output / "model", tools,
                                  context=[Path(__file__), *(HERE / path for path in context)])
    statuses = {row["model_status"] for row in model["claims"]}
    outcome = "tool-error" if "tool-error" in statuses else "conditional" if model["passed"] else "unproved"
    return dict(passed=model["passed"], binding=binding, model=canonical_digest(model),
                claims=model["claims"], source_correspondence="checked", outcome=outcome)
