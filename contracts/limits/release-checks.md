# Evidence for a driver release

Use the [maintenance sequence](../../MAINTENANCE.md#verification-before-publication)
for both the candidate and its tag. Keep the run URL, attempt, driver commit,
[verifier revision](../verifier.rev), [lockfile](../baseline.lock), toolchain
image digest and original artifacts together. A fresh attempt may have different
inputs. Never combine receipts from different attempts.

## Independent review

The inventory job records the behavior, profile bindings and review digest
of each candidate in `requirements.json`. Reviewers can reproduce this small
file before the compiler proofs finish. In the [offline image](../README.md#running-generic-source-linked-verification),
run these commands from `/driver`.

```sh
contracts --container never expectations inventory --all-profiles > build/verify/requirements.json
contracts --container never expectations inventory --all-profiles --replay build/verify/requirements.json
```

The integration owner records the reviewed head, merge commit, approval ID,
review digest and reviewer identity in the
[trusted integration baseline](https://github.com/dkropachev/cpp-contracts/blob/main/docs/expectations.md#review-and-acceptance).
An authorized human other than the author must approve the reviewed revision.
The verifier needs those Git objects and live GitHub review information.
The offline job cannot supply this trust. Keep approvals outside candidate
control and leave the release blocked until trusted integration is available.

## Rejection checks

Run each control separately from a clean checkout.

- In a disposable copy, remove `rust-release` from both `profiles` and
  `binding.targets` of `default-write-timeout-eligibility`. Keep the other
  four candidates intact. The listing still includes both profiles overall.
  Replaying the original inventory must exit 2. Restore the candidate and
  repeat the replay. The original must pass.
- In the offline job, `contracts --container never expectations approvals --all-profiles`
  must exit 1 for a missing trusted baseline. The five candidates currently
  lack independent approval.
- Repeat that command with
  `CONTRACTS_EXPECTATION_BASELINE=/driver/contracts/scorecard-baseline.json`.
  Expect exit 2 because the path is inside the target checkout. The
  [regression comparison](../scorecard-baseline.json) cannot authorize a review.

## Strict checks

The [workflow](../../.github/workflows/contracts.yml) checks the inventory
again before replaying the compiler proofs and mutation controls. Keep the
approval and library gate reports alongside the dev and release feature
reconciliations, source and dependency reports, executable receipts and
scorecard. The scorecard measures fresh and warm workspace replay in each
profile. The warm limit is 60 seconds. Initial shard timings alone cannot
establish this bound.

The build, every verification job, runtime tests and each replay must succeed
for the checked commit. A failed, cancelled or skipped job leaves the tag
without a verified revision. A matching digest alone cannot establish the
implementation, progress or executable behavior.
The [full release criteria](https://github.com/dkropachev/scylla-rust-driver/issues/123)
still depend on independent specifications, complete coverage and the
outstanding compiler and runtime proofs.
