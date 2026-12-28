"""Reject partial or conflated decoder requests even with self-consistent receipt counters."""

from copy import deepcopy
import unittest

from decoder_requests import DEFAULTS, EXIT_PREMISES, PROFILES, WITNESSES, request_key, requests, validate_matrix


# Spell out the reviewed axes independently of the runtime Cargo reader.
_SERIALIZATION = ("bigdecimal-04", "chrono-04", "full-serialization", "num-bigint-03",
                  "num-bigint-04", "secrecy-08", "secrecy-10", "serde", "time-03")
_AXES = [pkg + "/" + flag for pkg in ("scylla", "scylla-cql", "scylla-cql-core") for flag in _SERIALIZATION]
SPACE = dict(requests=2**32, axes=sorted(_AXES + ["scylla/default", "scylla/metrics",
                                                  "scylla/openssl-010", "scylla/rustls-023"]))


def matrix():
    builds, default = [], {}
    claims = {name: dict(mode="safe", witness=witness, theorem=f"exits.allExits{i}")
              for i, (name, witness) in enumerate(WITNESSES.items())}
    for profile in PROFILES:
        default[profile] = {name: dict(**deepcopy(result), source_correspondence="replayed", status="checked",
                                      model_validity="checked", premises=EXIT_PREMISES.copy())
                            for name, result in claims.items()}
        for i, request in enumerate(requests(SPACE)):
            group = "default" if i < len(DEFAULTS) else str(i)
            builds.append(dict(profile=profile, request=request, outcome="conditional",
                               receipt=f"features/{request_key(request)}/{profile}/report.json",
                               class_id=f"{profile}-{group}", manifest=f"{profile}-{i}",
                               claims=deepcopy(claims), premises=EXIT_PREMISES.copy()))
    return dict(space=deepcopy(SPACE), whole_driver="unproved", equivalent_default_decoders=True,
                checked_classes={"dev": 6, "release": 6}, unexamined_requests=2**32 - 8,
                builds=builds, default=default)


class DecoderRequests(unittest.TestCase):
    def test_independent_requests_and_exact_default_spellings(self):
        selected = requests(SPACE)
        self.assertEqual([(r["defaults"], r["features"]) for r in selected], [
            (False, ["scylla/default"]), (True, []), (True, ["scylla/default"]),
            (True, ["scylla/openssl-010"]), (True, ["scylla/rustls-023"]),
            (True, ["scylla/metrics"]), (True, ["scylla/chrono-04"]), (True, SPACE["axes"]),
        ])
        data = matrix()
        data["builds"].reverse()
        validate_matrix(data)

    def test_narrower_feature_domain(self):
        space = deepcopy(SPACE)
        space["axes"].remove("scylla/serde")
        space["requests"] //= 2
        with self.assertRaisesRegex(ValueError, "stable Cargo domain"):
            requests(space)

    def test_missing_tls_despite_adjusted_totals(self):
        data = matrix()
        data["builds"] = [r for r in data["builds"] if r["request"]["features"] != ["scylla/rustls-023"]]
        data.update(unexamined_requests=2**32 - 7, checked_classes={"dev": 5, "release": 5})
        with self.assertRaisesRegex(ValueError, "unexamined"):
            validate_matrix(data)

    def test_every_profile_requires_its_own_proof(self):
        data = matrix()
        for i in range(len(data["builds"])):
            with self.subTest(i=i), self.assertRaisesRegex(ValueError, "missing feature certificate"):
                validate_matrix(dict(data, builds=data["builds"][:i] + data["builds"][i + 1:]))

    def test_duplicate_and_unexpected_request(self):
        for request in (dict(defaults=True, features=[]), dict(defaults=False, features=["scylla/metrics"])):
            data = matrix()
            data["builds"][5]["request"] = request
            with self.assertRaisesRegex(ValueError, "decoder requests"):
                validate_matrix(data)

    def test_default_spellings_must_agree(self):
        data = matrix()
        data["builds"][1]["class_id"] = "other"
        data["checked_classes"]["dev"] += 1
        with self.assertRaisesRegex(ValueError, "conflicting"):
            validate_matrix(data)

    def test_distinct_classes_for_tls_and_profiles(self):
        for first, second in ((3, 4), (3, 11)):
            data = matrix()
            data["builds"][first]["class_id"] = data["builds"][second]["class_id"]
            with self.assertRaisesRegex(ValueError, "class grouping"):
                validate_matrix(data)

    def test_independent_evidence_and_decoder_identity(self):
        for field in ("manifest", "receipt"):
            data = matrix()
            data["builds"][4][field] = data["builds"][3][field]
            with self.assertRaisesRegex(ValueError, "feature certificate"):
                validate_matrix(data)
        data = matrix()
        claims = data["builds"][-1]["claims"]
        claims["unrelated"] = claims.pop(next(iter(claims)))
        with self.assertRaisesRegex(ValueError, "feature certificate"):
            validate_matrix(data)

    def test_decoder_identity_and_witness(self):
        for substitution in (dict(mode="unsafe"), dict(theorem="another"), dict(witness=[0])):
            data = matrix()
            data["builds"][-1]["claims"][next(iter(WITNESSES))].update(substitution)
            with self.assertRaisesRegex(ValueError, "decoder law"):
                validate_matrix(data)

    def test_consistent_changes_to_all_claims_are_detected(self):
        name = next(iter(WITNESSES))
        for field in ("theorem", "premises"):
            data = matrix()
            for row in data["builds"]:
                default = data["default"][row["profile"]][name]
                if field == "theorem":
                    row["claims"][name]["theorem"] = default["theorem"] = "another"
                else:
                    row["premises"] = ["weaker"]
                    for claim in data["default"][row["profile"]].values():
                        claim["premises"] = row["premises"]
            with self.assertRaisesRegex(ValueError, "decoder law or premises"):
                validate_matrix(data)

    def test_default_replay_and_conditional_premises(self):
        data = matrix()
        data["builds"][-1]["premises"] = ["weaker"]
        with self.assertRaisesRegex(ValueError, "premises"):
            validate_matrix(data)
        data = matrix()
        data["default"]["dev"][next(iter(WITNESSES))]["source_correspondence"] = "missing"
        with self.assertRaisesRegex(ValueError, "decoder law"):
            validate_matrix(data)


if __name__ == "__main__":
    unittest.main()
