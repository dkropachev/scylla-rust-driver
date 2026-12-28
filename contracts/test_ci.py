"""Cross-job controls in addition to the verifier's complete dev/release fixture."""

from collections import Counter
from copy import deepcopy
from pathlib import Path
import tempfile
import time
import unittest

from decoder_requests import requests as decoder_requests
from test_decoder_requests import DecoderRequests, SPACE, matrix
from test_request_replay import request_receipt

import handoff_plan as handoff
import progress_plan as progress
from scalars import SUITES, case_role, targets
from selected_contracts import projects
from ci import FULL, MINUTES, OUTCOMES, SENTINELS, consolidate, digest, markdown, measure, runtime_counts, stages, write


BINDING = dict(run_id="1-2", driver="abc", verifier="xyz", lock="l")


def claim():
    return dict(outcome="conditional", premises={"delivery": "wakes eventually reach the task"})


def scalar_selection(full):
    cases = []
    for suite in SUITES:
        for _, name, function, example in targets(suite):
            role = case_role(function, example)
            package = function.split("::")[0].replace("_", "-")
            directory = package + ("/verification" if full else "")
            binding = digest(name)
            cases.append(dict(name=name, function=function, target_id="rustc:" + digest(function),
                              binding=binding, receipt=f"{directory}/{binding}/result.json",
                              outcome="violated" if example is not None else "proved" if full else "unproved",
                              passed=True, role=role, assumptions=[], witness=deepcopy(example),
                              source_contract="unproved" if example is not None else "checked",
                              mir="checked" if full else "unproved",
                              ordinary_build_match=True if role == "production" else None))
    counts = Counter(c["outcome"] for c in cases)
    return dict(cases=cases, outcomes={k: counts[k] for k in OUTCOMES},
                trusted={"scylla": ["compiler"], "scylla-cql-core": ["compiler"]})


def cycle(justice):
    return dict(status="violated", justice=sorted(justice), cycle=[["waiting", "poll", "waiting"]])


def omissions(services):
    return {name: cycle(services - {name}) for name in services}


def progress_selection():
    claims = {}
    for name, premises in progress.async_premises().items():
        claims["async/" + name] = dict(project=progress.ASYNC_PROJECTS[name], theorem="transfer.conclusion0",
                                       outcome="conditional", premises=premises, lemmas=sorted(progress.SUPPORT[name]),
                                       omitted=omissions(progress.ASYNC_FAIRNESS[name]))
    rejected = {name: "rejected" for name in progress.COMPLETION_REJECTIONS}
    for mode in progress.MODES:
        key = "completion/" + mode
        claims[key] = dict(project=key, theorem="transfer.conclusion0", outcome="conditional",
                           premises=progress.completion_premises(mode), entries=sorted(progress.COMPLETION_ENTRIES[mode]),
                           omitted=omissions(progress.COMPLETION_FAIRNESS[mode]))
        rejected["stall-" + mode] = cycle(progress.COMPLETION_FAIRNESS[mode])
    controls = {"async": sorted(progress.ASYNC_REJECTIONS), "completion": rejected,
                "untimed": dict(premises=progress.untimed_premises(), omitted=omissions(progress.UNTIMED_FAIRNESS))}
    return deepcopy(claims), deepcopy(controls)


def handoff_selection():
    properties = {}
    for project, laws in (("handoff", handoff.SAFETY), ("progress", handoff.TEMPORAL)):
        for name, (conclusion, premises, _, _) in laws.items():
            properties[name] = dict(outcome="conditional", premises=premises, conclusion=conclusion,
                                    project=project, receipt=digest(project))
    return dict(properties=properties, source=digest("driver"), full_rust_refinement="unproved",
                source_correspondence="selected normal MIR, suspension and destruction paths",
                dependencies={k: digest(k) for k in handoff.DEPENDENCIES},
                rejected={k: "rejected" for k in handoff.REJECTIONS},
                rejected_scalars={k: ["operation"] if k.startswith("without_") else "rejected"
                                  for k in handoff.SCALAR_REJECTIONS})


def receipt(job):
    phases = {name: dict(command=cmd, seconds=1, peak_process_kib=20, minimum_free_bytes=10000,
                         exit_code=0, log_sha256="abc") for name, cmd in stages(job).items()}
    if job in ("source", "full"):
        builds = [dict(features=f, id=p, definitions=3, reachable_definitions=3, instances=1,
                       reachable_instances=1, boundaries=1, reachable_boundaries=1, unsafe_impls=0,
                       annotations=dict(ready=1, pending=2), complete_public_source_laws=0,
                       aliases=0, roots=1, blockers={"helper": 1}, outcomes={"unsupported": 5},
                       operations="handoff/" + p + ".jsonl", sha256="xyz")
                  for f in (["default", "including unstable"] if job == "full" else ["default"])
                  for p in ("dev", "release")]
        full = job == "full"
        transfers, controls = progress_selection()
        proofs = {name: dict(kind=kind, receipt=name + "/report.json", fingerprint=digest(name), claims=["law"])
                  for name, kind in projects(full).items()}
        for profile in ("dev", "release"):
            proofs["source-object/" + profile].update(
                profile=profile, machine="checked", linkage="unproved", premises=["ABI"],
                claims={"scylla::client::driver_config::positive_timeout": {}, "scylla::routing::sharding::bias_token": {}})
        selected = dict(whole_driver="unproved", projects=proofs, space=SPACE, builds=builds,
                        scalar=scalar_selection(full), progress=transfers, progress_controls=controls,
                        stream=dict(profile="dev", outcome="conditional", symbols=23, paths=347, premises=["lock"],
                                    handoff=["service"], fairness={"delivery": 1, "scheduler": 1},
                                    certificates={"events": "abc", "progress": "def"}),
                        linkage=dict(entry="_start", exchange="abc", premises={"peer": "one reply"},
                                     upstream={"events": "abc", "progress": "def"}, outcome="conditional",
                                     session="unproved", obligations=["entry", "providers", "allocation",
                                                                      "runtime", "request"]),
                        decoder_requests=decoder_requests(SPACE),
                        handoff=handoff_selection(), async_clean_replay=full)
    elif job == "matrix":
        selected = matrix()
        selected["request_replay"] = request_receipt()
    elif job == "loaded":
        requests = [dict(defaults=True, features=flags) for flags in ([], SPACE["axes"])]
        def pair(request, cache):
            return dict(cells=[dict(profile=p, request=request, checked={"variants": list(range(11))},
                                    roots=1, premises=["loader"],
                                    outcomes={"conditional": 1}, executable="unproved",
                                    runtime_obligations=["providers"], build=dict(request=request, profile=p,
                                    revision="abc", verifier="xyz", cache=cache))
                               for p in ("dev", "release")])
        builds = {digest(r): {c: pair(r, c) for c in ("empty", "primed")} for r in requests}
        selected = dict(space=SPACE, requests=requests, builds=builds, selected_cells=4, stable_cells=2**33,
                        missing_cells=2**33 - 4, roots=4, outcomes={"conditional": 4},
                        transferred=0, complete=False, whole_executable="unproved")
    elif job == "runtime":
        selected = dict(tests={s: dict(passed=4, skipped=0, filtered=5, sentinel=name)
                               for s, name in SENTINELS.items()}, ccm="unexamined")
    else:
        selected = dict(warm_matches_cold=True, edit_matches_fresh_verification=True,
                        stable=dict(runtime=dict(calls_per_sample=100, median_delta_percent=0.0)),
                        phases=dict(warm=dict(hits=1), edit=dict(misses=1)))
    return dict(job=job, identity=BINDING.copy(), budget_seconds=MINUTES[job] * 60, stages=phases,
                seconds=10, passed=True, selection=selected, selection_sha256=digest(selected))


class DriverGate(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        for job in FULL:
            write(self.root / (job + ".json"), receipt(job))

    def verify(self, job, mutate, reason, *, rehash=True):
        row = receipt(job)
        mutate(row)
        if rehash:
            row["selection_sha256"] = digest(row["selection"])
        path = self.root / (job + ".json")
        write(path, row)
        report = consolidate("source" if job == "source" else "full", self.root, BINDING)
        self.assertFalse(report["selected_passed"])
        self.assertEqual(report["whole_driver"], "tool-error")
        self.assertIn(reason, markdown(report))
        write(path, receipt(job))

    def reject_selection(self, mutate, reason):
        # Keep the outer digest current. Only the source plan can expose a
        # self-consistent but incomplete or relabelled set of observations.
        for job in ("source", "full"):
            with self.subTest(job=job, reason=reason):
                self.verify(job, lambda r: mutate(r["selection"]), reason)

    def test_scalar_population_is_independent_of_counts(self):
        def remove(selection, role):
            scalar = selection["scalar"]
            case = next(c for c in scalar["cases"] if c["role"] == role)
            scalar["cases"].remove(case)
            scalar["outcomes"][case["outcome"]] -= 1

        for role in ("production", "composition", "mutation"):
            self.reject_selection(lambda s: remove(s, role), "missing scalar")

        def duplicate(selection):
            cases = selection["scalar"]["cases"]
            cases[2] = cases[0].copy()
        self.reject_selection(duplicate, "duplicate scalar")

    def test_scalar_target_witness_role_and_proof_stages(self):
        def case(s, name):
            return next(c for c in s["scalar"]["cases"] if c["name"] == name)

        for change in (
            lambda s: case(s, "token-bias").update(role="helper"),
            lambda s: case(s, "word-round-trip").update(role="production", ordinary_build_match=True),
            lambda s: case(s, "token-bias").update(ordinary_build_match=False),
            lambda s: case(s, "token-bias").update(source_contract="unproved"),
            lambda s: case(s, "token-bias").update(mir="unsupported"),
            lambda s: case(s, "wrong_bias").update(name="unchecked"),
            lambda s: case(s, "wrong_bias").update(function=case(s, "wrong_port")["function"]),
            lambda s: case(s, "wrong_bias").update(target_id=case(s, "wrong_port")["target_id"]),
            lambda s: case(s, "wrong_bias").update(receipt=case(s, "wrong_port")["receipt"]),
            lambda s: case(s, "wrong_bias").update(witness=[False]),
            lambda s: case(s, "narrow_product").update(witness=None),
            lambda s: case(s, "raw-bytes").update(assumptions=["caller checks length"]),
            lambda s: s["scalar"]["outcomes"].pop("unsupported"),
        ):
            self.reject_selection(change, "scalar")

    def test_duplicate_claim_key_cannot_hide_behind_a_valid_digest(self):
        path = self.root / "full.json"
        name = '"async/repoll":'
        # Ordinary json.loads keeps the final value, restoring the exact
        # original selection even though two results were supplied.
        path.write_text(path.read_text().replace(name, name + " {}, " + name, 1))
        report = consolidate("full", self.root, BINDING)
        self.assertFalse(report["selected_passed"])
        self.assertIn("duplicate JSON key", markdown(report))

    def test_each_progress_claim_requires_its_own_theorem_and_premises(self):
        for change in (
            lambda p: p.update(other=p.pop("completion/outer")),
            lambda p: p.update({"async/response": p["async/repoll"]}),
            lambda p: p["async/timeout"].update(theorem="transfer.conclusion1"),
            lambda p: p["async/timeout"]["premises"].pop("reservation.protocol"),
            lambda p: p["async/repoll"]["premises"]["delivery"].update(owner="driver"),
            lambda p: p["completion/direct"]["premises"]["reply"].update(statement="Maybe eventually"),
            lambda p: p["completion/cold"]["premises"].pop("dispatch"),
            lambda p: p["completion/inner"].update(outcome="proved"),
            lambda p: p["completion/cancel"]["entries"].pop(),
            lambda p: p["async/response"]["lemmas"].remove("waker"),
        ):
            self.reject_selection(lambda s: change(s["progress"]), "conditional")

    def test_all_progress_controls_are_required(self):
        for change in (
            lambda s: s["progress"]["async/response"]["omitted"].pop("network"),
            lambda s: s["progress"]["completion/outer"]["omitted"]["clock"].update(status="proved"),
            lambda s: s["progress"]["completion/inner"]["omitted"]["clock"]["justice"].pop(),
            lambda s: s["progress_controls"]["completion"].pop("skip-token"),
            lambda s: s["progress_controls"]["completion"]["stall-direct"].update(cycle=[]),
            lambda s: s["progress_controls"]["async"].pop(),
            lambda s: s["progress_controls"]["async"].append("changed verifier"),
            lambda s: s["progress_controls"].update({"async": dict.fromkeys(progress.ASYNC_REJECTIONS, False)}),
            lambda s: s["progress_controls"]["untimed"]["omitted"].pop("network"),
            lambda s: s["progress_controls"]["untimed"]["premises"].pop("repoll.scheduler"),
        ):
            self.reject_selection(change, "control")

    def test_handoff_and_subsystem_project_selection(self):
        self.reject_selection(lambda s: s["projects"].pop("writer/progress"), "project")
        for change in (
            lambda h: h["properties"].pop("resume"),
            lambda h: h["properties"]["drain"].update(premises="some service"),
            lambda h: h["properties"]["drain"].update(project="handoff"),
            lambda h: h["dependencies"].pop("completion"),
            lambda h: h["rejected"].pop("private_helper"),
            lambda h: h["rejected_scalars"].pop("without_token-bias"),
            lambda h: h["rejected_scalars"].update({"without_token-bias": True}),
            lambda h: h.update(full_rust_refinement="proved"),
        ):
            self.reject_selection(lambda s: change(s["handoff"]), "handoff")

    def test_both_stream_certificates_and_fairness_are_required(self):
        for mutation in (lambda s: s["certificates"].pop("progress"),
                         lambda s: s["fairness"].pop("delivery"), lambda s: s.update(profile="release"),
                         lambda s: s.update(outcome="proved")):
            self.verify("full", lambda row: mutation(row["selection"]["stream"]), "incomplete stream event transfer")

    def test_loaded_exchange_is_separate_from_session(self):
        for mutation in (lambda s: s["upstream"].update(progress="stale"),
                         lambda s: s.update(entry="main"), lambda s: s.update(session="proved"),
                         lambda s: s["obligations"].remove("providers")):
            self.verify("full", lambda row: mutation(row["selection"]["linkage"]), "incomplete Session linkage")

    def test_loaded_matrix_requires_replay_and_keeps_omissions(self):
        self.verify("loaded", lambda r: r["selection"].update(missing_cells=0), "incomplete executable matrix")
        self.verify("loaded", lambda r: r["selection"].update(complete=True), "promoted result")
        def cold(row):
            return next(iter(row["selection"]["builds"].values()))["empty"]["cells"]
        self.verify("loaded", lambda r: cold(r)[0]["checked"]["variants"].pop(), "divergent executable")
        self.verify("loaded", lambda r: cold(r)[0].update(premises=[]), "divergent executable")

    def test_object_profiles_and_linkage(self):
        def release(row):
            return row["selection"]["projects"]["source-object/release"]
        for mutation in (lambda r: release(r).update(profile="dev"),
                         lambda r: release(r).update(linkage="checked"),
                         lambda r: release(r)["claims"].pop("scylla::routing::sharding::bias_token"),
                         lambda r: r["selection"]["projects"].pop("source-object/release")):
            self.verify("full", mutation, "missing release object transfer")

    def test_positive_selected_never_promotes_the_workspace(self):
        result = consolidate("full", self.root, BINDING)
        self.assertTrue(result["selected_passed"], result["errors"])
        self.assertEqual(result["whole_driver"], "unproved")
        self.assertIn("8 of 4294967296", markdown(result))
        self.assertFalse(result["progress_discharged_by_safety"])
        write(self.root / "source.json", receipt("source"))
        partial = consolidate("source", self.root, BINDING)
        self.assertTrue(partial["selected_passed"])
        self.assertEqual(set(partial["jobs"]), {"source"})
        self.assertIn("PR selection omits", markdown(partial))

    def test_live_request_replay_is_required_in_both_runs(self):
        self.verify("matrix", lambda r: r["selection"].pop("request_replay"), "request_replay")
        self.verify("matrix", lambda r: r["selection"]["request_replay"].update(profiles=["release"]),
                    "incomplete dev request")
        self.verify("matrix", lambda r: r["selection"]["request_replay"]["digests"].pop("primed"),
                    "changed request replay")
        self.verify("matrix", lambda r: r["stages"].pop("request-controls"), "incomplete")

    def test_no_substitution_or_shrinking_of_the_feature_selection(self):
        self.verify("full", lambda r: r["selection"]["decoder_requests"].pop(), "decoder requests")
        source = receipt("source")
        source["selection"]["decoder_requests"][3]["features"] = ["scylla/serde"]
        source["selection_sha256"] = digest(source["selection"])
        write(self.root / "source.json", source)
        report = consolidate("source", self.root, BINDING)
        self.assertFalse(report["selected_passed"])
        self.assertIn("decoder requests", markdown(report))

    def test_missing_job_profile_request_or_replay(self):
        self.verify("full", lambda r: r["selection"]["builds"].pop(), "missing operation inventory")
        self.verify("matrix", lambda r: r["selection"]["builds"].pop(), "feature certificate")
        self.verify("matrix", lambda r: r["selection"]["builds"][0].update(request=3), "decoder requests")
        self.verify("matrix", lambda r: r["selection"].update(equivalent_default_decoders=False), "disagree")
        self.verify("benchmark", lambda r: r["selection"].update(warm_matches_cold=False), "incremental")
        self.verify("runtime", lambda r: r["stages"].pop("integration"), "incomplete")
        (self.root / "runtime.json").unlink()
        self.assertIn("runtime.json", markdown(consolidate("full", self.root, BINDING)))

    def test_unchecked_helper_stale_success_and_missing_premise(self):
        self.verify("full", lambda r: r["selection"]["builds"][0].update(definitions=4), "unaccounted")
        self.verify("full", lambda r: r["identity"].update(run_id="1-1"), "stale")
        self.verify("full", lambda r: r["identity"].update(driver="previous"), "stale")
        self.verify("full", lambda r: r["selection"]["progress"].pop("async/repoll"), "changed selection", rehash=False)
        self.verify("full", lambda r: r["selection"]["progress"]["async/repoll"]["premises"].clear(), "conditional")
        self.verify("full", lambda r: r["selection"].update(whole_driver="proved"), "cannot assert")
        self.verify("full", lambda r: r.update(seconds=100000), "over-budget")

    def test_one_unexpected_result_per_outcome(self):
        for outcome in OUTCOMES:
            # Proving a negative control loses its required counterexample.
            index = 1 if outcome == "proved" else 0
            with self.subTest(outcome=outcome):
                self.verify("full", lambda r: r["selection"]["scalar"]["cases"][index].update(outcome=outcome),
                            "unexpected " + outcome)

    def test_failed_command_is_measured(self):
        result = measure(["false"], time.monotonic() + 15, self.root / "failure.log")
        self.assertEqual(result["exit_code"], 1)
        self.assertGreater(result["peak_process_kib"], 0)
        self.assertGreater(result["seconds"], 0)
        with self.assertRaises(TimeoutError):
            measure(["true"], time.monotonic() - 1, self.root / "late.log")

    def test_runtime_counts_require_a_passing_sentinel_and_nonempty_suite(self):
        empty = "test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0s\n"
        for suite, sentinel in SENTINELS.items():
            with self.subTest(suite=suite):
                if suite in ("stable", "integration"):
                    zero = "  Summary [  0.1s] 0 tests run: 0 passed, 2 skipped\n"
                    log = (f"  PASS [  0.02s] (  1/1) {sentinel}\n"
                           "  Summary [  0.1s] 1 test run: 1 passed (1 slow), 2 skipped\n")
                else:
                    zero = empty
                    count = 4 if suite == "miri" else 1
                    log = (f"test result: ok. {count} passed; 0 failed; 0 ignored; 0 measured; "
                           "10 filtered out; finished in 1s\n")
                    if suite == "miri":
                        log += f"test {sentinel} ... ok\n"
                        log += "".join(f"test slots::stale_responses::{i} ... ok\n" for i in range(3))
                    else:
                        log += f"test scylla/src/client/session.rs - {sentinel} (line 100) ... ok\n" + empty
                row = runtime_counts(suite, log)
                self.assertEqual(row["passed"], 4 if suite == "miri" else 1)
                self.assertEqual(row["skipped"], 2 if suite in ("stable", "integration") else 0)
                with self.assertRaisesRegex(ValueError, suite):
                    runtime_counts(suite, zero)
                with self.assertRaisesRegex(ValueError, suite):
                    runtime_counts(suite, log.replace(sentinel, "other_test"))
                with self.assertRaisesRegex(ValueError, suite):
                    runtime_counts(suite, log.replace(f"{row['passed']} passed", "999 passed"))
                self.verify("runtime", lambda r: r["selection"]["tests"][suite].update(passed=0),
                            "empty or incomplete " + suite)


if __name__ == "__main__":
    unittest.main()
