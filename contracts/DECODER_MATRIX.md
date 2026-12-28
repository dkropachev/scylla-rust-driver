# Decoder proofs across stable Cargo requests

[Issue 185](https://github.com/dkropachev/cpp-contracts/issues/185) tracks the
full feature space. The matrix checks two production CQL operations,
`zig_zag_decode` and `vint_flags`, for eight requests in each of the dev and
release profiles. Each row gets its own compiler captures, checks in both
AnTT kernels and independent replay. The rules retain the compiler,
lowering and standard library premises recorded with the claims.

| Cargo default switch | Explicit features | Purpose |
|---|---|---|
| Off | `scylla/default` | Explicit default |
| On | None | Ordinary default |
| On | `scylla/default` | Redundant explicit default |
| On | `scylla/openssl-010` | OpenSSL alone |
| On | `scylla/rustls-023` | rustls alone |
| On | `scylla/metrics` | Metrics without TLS |
| On | `scylla/chrono-04` | One serialization extension without TLS |
| On | All 31 stable axes | Both TLS providers, metrics, full serialization and serde together |

The default build has neither TLS provider. All four library packages
participate in every build. The combined row explicitly requests the
features of the CQL crates too. Cargo's `--all-features` would also enable
unstable extensions.

## Checking coverage

The four library manifests declare 31 stable feature switches. The default
switch contributes one more independent input. Of the 4,294,967,296 raw
requests per profile, 4,294,967,288 still lack these two certificates.
The proofs describe the two decoder functions as compiled in each build.
They give no assurance about the surrounding TLS, metrics or serialization
code. The [executable checks](EXECUTABLE_MATRIX.md) have their own scope.

The matrix worker compares each observed unit graph to its Cargo partition
and validates both proof runs against the actual decoder contracts.
The three default spellings must have one common verified class per
profile. Each additional row must have its own class. Identical dependency
graphs alone cannot transfer a proof. Keep each profile, request, receipt
and manifest distinct even when the class matches.

Use the [local replay setup](CI.md#local-replay) and run
`proof_job matrix` in a fresh directory. Inspect
`build/receipts/matrix.json` inside the resulting checkout. The
`selection.builds` rows give the request, profile, class, premises,
claims and path of each report under `build/check`. The `features-replay`
directory holds the independent run. The standalone gate checks the
expected rows and class relationships in the worker receipt. It relies
on the worker for compiler correspondence and kernel replay.

Run the receipt controls in the pinned verifier with
`cargo +stable test --locked --manifest-path rust/Cargo.toml -p contracts-scylla --test features`. They cover an omitted TLS request with adjusted
counts, a narrowed domain, a duplicated selection, conflicting classes,
reused evidence, a substituted claim and a change to the required premises.
