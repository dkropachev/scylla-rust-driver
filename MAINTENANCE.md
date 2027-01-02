# Maintenance

The following document includes information how to release scylla-rust-driver and
other information / procedures useful for maintainers. It is quite long, but it's
mostly because it describes a lot of details and reasoning, not because it is
complicated.

## Crates and versions

The [workspace](Cargo.toml) has eleven members. Five are intended for
[crates.io](https://crates.io/crates/scylla). Publish changed crates in
the order below, after their required dependency versions are available.

| Crate | Version | Other driver crates required for a normal build |
| --- | --- | --- |
| [`scylla-macros`](scylla-macros/Cargo.toml) | 1.10.0 | None |
| [`scylla-cql-core`](scylla-cql-core/Cargo.toml) | 1.10.0 | `scylla-macros =1.10.0` |
| [`scylla-cql`](scylla-cql/Cargo.toml) | 3.0.0 | `scylla-cql-core ^1.10.0` |
| [`scylla-proxy`](scylla-proxy/Cargo.toml) | 0.0.9 | `scylla-cql ^3.0.0` |
| [`scylla`](scylla/Cargo.toml) | 1.10.0 | `scylla-cql =3.0.0`, `scylla-cql-core =1.10.0` |

The table uses Cargo's version requirement syntax. An `=` pins the
exact version and `^` permits compatible versions. Check the candidate
branch with `cargo metadata --locked --offline --no-deps --format-version 1`
after preparing the [locked dependencies](contracts/README.md#running-generic-source-linked-verification).
Use the constraints on that branch for a backport. Development dependencies
such as the macro tests' use of `scylla` do not set the publication order.

Versions of the crates are decided with strict accordance to semver.
For sources on semver and semver in rust see:
- https://doc.rust-lang.org/cargo/reference/resolver.html
- https://doc.rust-lang.org/cargo/reference/semver.html
- https://semver.org/
- https://rust-lang.github.io/api-guidelines/necessities.html#public-dependencies-of-a-stable-crate-are-stable-c-stable (and some other parts of this book).

### `scylla-cql` API considerations

`scylla-cql-core` pins the derive macros because generated code depends on
its hidden interfaces. The two CQL crates have distinct versions. Review
public API compatibility whenever changing their requirements.

For example, [`scylla`](scylla/src/lib.rs) and
[`scylla-cql`](scylla-cql/src/serialize/mod.rs) both expose the
`SerializeRow` trait from `scylla-cql-core`. If a downstream application
implements it through one path, the driver must recognize that implementation
through the other. Two incompatible versions of the core crate define
distinct traits even if their methods look identical.

## Documentation

There are 2 places where documentation is published:
- [docs.rs](https://docs.rs/scylla/latest/scylla/): API docs, generated automatically when publishing a crate to [crates.io](https://crates.io/crates/scylla).
- [Documentation book](https://rust-driver.docs.scylladb.com/stable/): generated and published by our CI (see [docs-pages.yaml](https://github.com/scylladb/scylla-rust-driver/blob/main/.github/workflows/docs-pages.yaml)) when there is a push to either `main` or to some `v*.*.*` tag.

Parameters relevant to releasing documentation book are configured in `docs/source/conf.py` and `docs/pyproject.toml` files.
In `pyproject.toml` there is the `version` field - we do update it but I don't think it affects anything.
In `docs/conf.py` there are `TAGS`, `BRANCHES`, `LATEST_VERSION`, `UNSTABLE_VERSIONS` and `DEPRECATED_VERSIONS` fields.

`TAGS` and `BRANCHES` are lists of tags and branches for which documentation book will be built - those 2 lists add up to a list of versions you see when you click (expand) a version list in the left upper corner of [documentation book](https://rust-driver.docs.scylladb.com/stable/).

`LATEST_VERSION` selects the element from the above list that will be the default ("stable") version shown when visiting https://rust-driver.docs.scylladb.com/stable/index.html.

`UNSTABLE_VERSIONS` is a subset of `TAGS + BRANCHES`. If a version is on this list it will have a note in rendered documentation informing about instability:

![The warning about unstable version](assets/unstable.png)

`DEPRECATED_VERSIONS` is a subset of `TAGS + BRANCHES`. If a version is on that list then it will have a similar note informing about deprecation:

![The warning about deprecated version](assets/deprecated.png)

IMPORTANT: `docs/source/conf.py` for rendering documentation is always taken from the `main` branch - even if a push to `branch-*` triggered the job.
If that was not the case we would have to always synchronize `conf.py` on all supported branches - right now we only need to have it correct on `main` branch.

It however means that **any release requires updating `conf.py` on `main` branch** to have the new version rendered on documentation book.

## Branches and tags

Historically (before 1.0) we created a branch per major release, called e.g. `branch-0.14.x`. Those branches were used when we wanted to make a bugfix release (e.g. 0.14.1) after a new major (e.g. 0.15) was already released.
In this case we backported all necessary PRs onto such branch, and we made the release there.

After 1.x this became mostly unnecessary, and we won't create any branches unless a situation happens that requires as to. Why?
- Minor updates of the driver can be applied fearlessly, so we do not expect to have to make patches for older minor releases. If for some reason we have to release such a bugfix for older minor, we can then create a branch at its tag (e.g. create `branch-1.1.x` at tag `v.1.1.2`).
- Such branches are an additional burden.

We may create a branch for a major version when we start to really work on the next one. For example, we may create `branch-1.x` so that we can keep releasing `1.x` versions while making breaking changes related to 2.0 on `main`. This is still to be decided in the future.

All new development lands on `main` branch, and may be backported by maintainers to version branches.

Each release of `scylla` crate has a corresponding git tag. Tags are named `vX.Y.Z`, so release `1.2.3` will have tag `v1.2.3`.
Each such tag has a message of the form `Release X.Y.Z` (e.g. `Release 1.2.3`).

Below is a simplified view of how this looks.
Diagrams created using [mermaid.js](https://mermaid.js.org/). If you view this file on GitHub it should be rendered correctly.
You can also view it using [mermaid.live](https://mermaid.live)

```mermaid
---
title: Rust Driver git branches
---
gitGraph
   commit id: "Feature A"
   commit id: "Release 1.13" tag: "v1.13.0"
   branch branch-1.x
   checkout branch-1.x
   commit id: "Backport fix C"
   commit id: "Release 1.13.1" tag: "v1.13.1"
   commit id: "Backport fix D"
   commit id: "Release 1.13.2" tag: "v1.13.2"
   checkout main
   commit id: "Feature B"
   commit id: "Fix C"
   commit id: "Release 2.0.0" tag: "v2.0.0"
   commit id: "Fix D"
   commit id: "Release 2.0.1" tag: "v2.0.1"
```

## Version bump commits

For simplicity the graph in previous section suggested that version bumps happen in one commit.
In reality we bump each crate version in a separate commit.

For an example, see four last commits of this PR: https://github.com/scylladb/scylla-rust-driver/pull/1040/commits

In each commit, update the crate's `version` and the dependency requirements
of affected workspace members. For example, a new `scylla-macros` version
requires updating the exact pin in `scylla-cql-core`. Check the resulting
[dependency graph](#crates-and-versions) and refresh the lockfile for the
release candidate.

When bumping `scylla`, update the version in
`docs/source/quickstart/create-project.md`. Update the book configuration
on `main` as described in [Documentation](#documentation) and step 9 below.

## Backporting

We perform backports using cherry-picks.

Please always use `-x` flag for cherry-pick to record information about original commit.
It will add to the bottom of the commit message a line like `(cherry picked from commit 5752af488655287fc332ec3dd68645ef522e0d7c)`

If you want to backport a whole PR, you should cherry-pick the merge commit.
You will need `-m` flag for that - it selects which is the "main" parent.
Typically you will use "-m 1", because first parent is the main one (think `main` branch),
and second one is PR branch.

That means the typical command to backport whole PR is `git cherry-pick -x -m 1 commit-sha`.

You can also backport a single commit - which can be part of a PR branch or not, doesn't matter.
In this case you don't need `-m` flag, you can just do `git cherry-pick -x commit-sha`.

## Releasing

IMPORTANT: Read this whole document before attempting to do a release.

Prerequisites:
- Have write access to GitHub repo (so that you are able to push to main and create a new branch).
- Have access to our crates on [crates.io](https://crates.io).
- Choose the next version of each affected crate and check its [dependency constraints](#crates-and-versions).

### Verification before publication

In `dkropachev/scylla-rust-driver`, apply these checks to both new versions
and backports. The [release requirements](https://github.com/dkropachev/scylla-rust-driver/issues/123)
remain open. Hold the release while any evidence is missing.

1. Before creating a tag, push the proposed commit to a candidate branch.
   Run [Driver contracts](.github/workflows/contracts.yml) on that branch
   with `strict_release` enabled. For example, for a branch called `candidate`,
   run `gh workflow run contracts.yml -R dkropachev/scylla-rust-driver --ref candidate -F strict_release=true`.
   Require the **Strict verification** run to succeed for the exact commit
   from step 6 below. Repeat after any change, including a rebase. Pull
   requests and the weekly regression check cannot authorize publication.
2. Check that packaging preserves the verified inputs. With the
   [locked dependencies](contracts/README.md#running-generic-source-linked-verification),
   run `cargo package --locked --offline -p <crate>`, repeating `-p` for
   each updated crate. This currently fails for all five crates because
   `cpp-contracts-macros` has a Git revision and no registry version.
   Cargo removes the Git source during packaging. Until a registry
   dependency can be verified against the reviewed source, keep
   publication blocked.
3. When a `v*.*.*` tag is pushed, [Docs / Publish](.github/workflows/docs-pages.yaml)
   calls the read-only verification workflow on the tag. The deployment job
   requires a successful strict result for the same commit. The book still
   builds multiple versions using configuration from the default branch.
   The check covers the tagged driver code only.
4. Before publishing **each** crate or creating the GitHub release, confirm
   that the tag still resolves to the checked commit. Use a clean checkout
   of that commit, separate from the documentation update in step 9.
   Keep the successful tag run and its [review and proof records](contracts/limits/release-checks.md)
   with the release. Cargo and GitHub publication are manual steps. The
   workflow cannot prevent someone from running them separately.

### Releasing a new version

1. Checkout `main`.
2. Create some new branch (which you'll later push to your fork).
3. Create commits that bump version numbers of the crates (see `Version bump commits` section in this document).
4. Prepare release notes (see the template at the bottom of this document).
5. A version bump PR to `main` is optional and recommended. Use the release
   notes as its description. Preserve the individual commits by using the
   CLI in step 6 or a rebase merge in the GitHub UI. Changes to behavioral
   requirements still need [independent review](contracts/limits/release-checks.md#independent-review)
   before the release checks can pass.
6. Checkout `main` and fast-forward merge your changes (`git merge --ff-only your_branch`).
7. Complete the [candidate checks](#verification-before-publication) for this commit before creating a tag (e.g. `git tag -a v1.2.0 -m "Release 1.2.0"`).
8. Push `main` and the new tag, preferably using atomic push (e.g. `git push --atomic origin main v1.2.0`).
9. Wait for the [tag checks](#verification-before-publication) to pass before updating the documentation version on `main`. This should build the book and publish it on the [documentation site](https://rust-driver.docs.scylladb.com/stable/).
10. Verify that documentation book was published at [Documentation book](https://rust-driver.docs.scylladb.com/stable/).
11. After the [tag checks](#verification-before-publication) pass, use the latest stable Rust toolchain from a clean checkout of the verified tag. Run `cargo publish -p <crate>` from the workspace root for each updated crate in [dependency order](#crates-and-versions). Publish `scylla-macros` before `scylla-cql-core`, followed by `scylla-cql`, `scylla-proxy` and `scylla`.
12. Verify that new versions are visible on crates.io and their docs on docs.rs.
13. In the repository containing the verified tag, open **Releases**, select **Draft a new release** and choose that tag. Confirm the commit still matches the successful check. Use the release notes as the description.
14. (Mandatory for major / minor release, optional for patch release) Publish a post on the forum:
    - Go to [Release notes](https://forum.scylladb.com/c/scylladb-release-notes/18) section.
    - Click "New Topic".
    - Title should be `[RELEASE] ScyllaDB Rust Driver <version>`, e.g. `[RELEASE] ScyllaDB Rust Driver 1.2.0`
    - Tags: `release`, `drivers`, `rust-driver`, `rust`, `driver-release`.
    - Content of the post should just be release notes.
    - Click "Create Topic"
    - Posts in "Release notes" section often need additional confirmation. You can write to current forum admin to expedite this.
15. Post a PR to https://github.com/scylladb/scylladb-docs-homepage that updates `docs/versioning/driver-support.rst` with currently supported versions of the driver.

You're done!

### Releasing a minor / patch version for an old major

This is for releasing e.g. 1.13.2 after 2.0 is released.
Steps are the same as for releasing a normal version.
The difference is that instead of `main` you need to use a version branch, which you may need to create (e.g. `branch-1.x`).
Backport the necessary changes to this branch before making version bump commits.
Run the same [candidate and tag checks](#verification-before-publication)
on the backport commit with its own lockfile and dependency constraints.
Please note that in step 9 you still need to use `main`, as described in the section about documentation.

### Updating workflows

Note: There is no need to update workflows every release - this is used only for development purposes.
This part should only be done if the current setup is insufficient
(ex. there is a discovered vulnerability in current version, or there is a new feature).

Currently GitHub workflows are fixed to specific commits. This is done to reduce the supply chain attack surface in this repository.
When updating those workflows, to find the correct commit SHA for a new version, go to the action's repository on GitHub,
navigate to the desired release tag, and copy the full commit SHA from the tag's commit page.

#### Reviewer responsibility

When reviewing PRs that update the dependencies used in CI,
ensure the commit comes from the actual release of the action. To do so, open the relevant repository
and verify that the commit hash on the release page matches the one specified in the action YAML file.

## Dependency updates (Renovate)

Dependency updates - both Cargo crates and GitHub Actions - are managed by
[Renovate](https://docs.renovatebot.com/). Its configuration lives in
`renovate.json`. For most dependencies Renovate simply opens a PR when a new
version is available, and a maintainer reviews and merges it as usual.

However, **not every out-of-date dependency results in a PR**. Some updates are
intentionally gated and are only visible on the **Dependency Dashboard** - an
issue that Renovate keeps up to date in the repository (titled "Dependency
Dashboard"). Maintainers should periodically check that issue to see updates
that do not have a PR. In particular:

- **Feature-pinned crates.** Some crates are depended on through a
  "feature-per-version" scheme: each supported major is a separate renamed
  dependency behind its own Cargo feature (e.g. `num-bigint-03` and
  `num-bigint-04`, or `secrecy-08` and `secrecy-10`). A plain version bump
  cannot be applied to these automatically - adopting a new major requires
  adding a new feature and alias by hand. For the newest supported alias of
  each such crate, Renovate is configured with `dependencyDashboardApproval`,
  so a new major (e.g. `num-bigint` 0.5) will appear on the Dependency
  Dashboard instead of as a PR. When you see such an entry, the action is to
  introduce a new feature + alias for that version (not to "just bump" the
  existing one). Approving the dashboard entry would only create the (useless)
  bump PR, so usually you should leave it and handle the new feature manually.
- **Superseded aliases.** The older aliases of those crates
  (e.g. `num-bigint-03`, `secrecy-08`) are frozen at their version and have
  Renovate disabled entirely (`enabled: false`), so they intentionally produce
  neither PRs nor Dependency Dashboard entries.

If you add a new feature-pinned crate (or a new supported version of an
existing one), update `renovate.json` accordingly: the newest alias should get
`dependencyDashboardApproval`, and the alias it supersedes should be disabled.

## Bumping MSRV

The policy (see "Supported Rust Versions" in `README.md`):
- MSRV only changes in major and minor releases, never in patch releases.
- The new MSRV must be at least 6 months old when the driver release that includes
  the bump is published. The bump itself can be merged earlier. Rust release dates are
  listed in [RELEASES.md](https://github.com/rust-lang/rust/blob/main/RELEASES.md).

A bump updates:
- `rust-version` in `[workspace.package]` in the root `Cargo.toml`. Crates inherit it
  with `rust-version.workspace = true`.
- `rust_min` in `.github/workflows/rust.yml`, used by the CI job that checks the MSRV.
- The badge and the "Supported Rust Versions" section in `README.md`.

This list can get outdated. To catch anything it misses, search for the old version,
e.g. `git grep -F 1.94`.

## Writing release notes

PR titles are written for maintainers, but release notes entries are written for users.
It means that they should not be the same - and if they are then they are probably
not good as either PR titles or release notes entries.

For that reason we hand-write our release notes, and link to relevant PRs in the entries.

Some old release notes that you can take inspiration from when writing new ones:
- https://github.com/scylladb/scylla-rust-driver/releases/tag/v1.0.0
- https://github.com/scylladb/scylla-rust-driver/releases/tag/v0.10.0
- https://github.com/scylladb/scylla-rust-driver/releases/tag/v0.14.0
- https://github.com/scylladb/scylla-rust-driver/releases/tag/v0.11.0
- https://github.com/scylladb/scylla-rust-driver/releases/tag/v0.13.0

The template for release notes can be found in the section below.

Guidelines on how to write release notes:

- Go over all the PRs / commits since previous release. Usually: `git log --first-parent` to see
  merge commits and commits that are directly on a branch. You can also try filtering
  merged PRs on GitHub by merge date, but it's cumbersome. Since 1.0 we try to assign each merged PR to a milestone,
  which should make this process much easier - you can just go over e.g. https://github.com/scylladb/scylla-rust-driver/milestone/18?closed=1

- Items in release notes will usually correspond 1:1 to PRs / commits - but not always. It is possible that
  some functionality that should be a single item on the list is split over multiple PRs.
  It is also possible that single PR will be mentioned in two items.

- Release notes should contain all items since previous (in terms of semver) version released at the time. Items that were backported will be
  duplicated between release notes for at least 2 different versions that way. This is fine, the backport should just be marked as such in release notes.

- Release notes should contain a table with the number of non-backported commits per contributor.
  Depending on the situation you may generate it with `git shortlog --no-merges $(git merge-base main previous_version_tag)..HEAD -s -n` and manually subtracting
  backported commits, or just `git shortlog --no-merges previous_version_tag..HEAD -s -n` .
  If it is too much work, or you can't figure out how to calculate it in particular situation, you can skip it.
  This table should not count version bump commits - subtract them from your
  row if you already created them.

- Remember to update the amount of crate downloads and GitHub stars!


## Release notes template

PR numbers in the list are random, they are just here to emphasize that entries
should contain links to relevant PR / PRs.

```
The ScyllaDB team is pleased to announce ScyllaDB Rust Driver X.Y.Z,
an asynchronous CQL driver for Rust, optimized for ScyllaDB, but also compatible with Apache Cassandra!

Some interesting statistics:

- over 2.103k downloads on crates!
- over 556 GitHub stars!

## Changes

**New features / enhancements:**
- Some new feature 1 ([123](https://github.com/scylladb/scylla-rust-driver/pull/123))
- Some new feature 2 ([123](https://github.com/scylladb/scylla-rust-driver/pull/123))

**Bug fixes:**
- Some bugfix 1 ([123](https://github.com/scylladb/scylla-rust-driver/pull/123))
- Some bugfix 2 ([123](https://github.com/scylladb/scylla-rust-driver/pull/123))

**Documentation:**
- Doc update 1 ([123](https://github.com/scylladb/scylla-rust-driver/pull/123))
- Doc update 2 ([123](https://github.com/scylladb/scylla-rust-driver/pull/123))

**CI / developer tool improvements:**
- Update 1 ([123](https://github.com/scylladb/scylla-rust-driver/pull/123))
- Update 2 ([123](https://github.com/scylladb/scylla-rust-driver/pull/123))

**Others:**
- Update 1 ([123](https://github.com/scylladb/scylla-rust-driver/pull/123))
- Update 2 ([123](https://github.com/scylladb/scylla-rust-driver/pull/123))

Congrats to all contributors and thanks everyone for using our driver!

----------

The source code of the driver can be found here:
- [https://github.com/scylladb/scylla-rust-driver](https://github.com/scylladb/scylla-rust-driver)
Contributions are most welcome!

The official crates.io registry entry is here:
- [https://crates.io/crates/scylla](https://crates.io/crates/scylla)

Thank you for your attention, please do not hesitate to contact us if you have any questions, issues, feature requests, or are simply interested in our driver!

Contributors since the last release:

| commits | author            |
|---------|-------------------|
| 45      | Lucille Perkins   |
| 34      | Rachel Burton     |
| 17      | Mercedes Marks    |

```
