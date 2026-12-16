# Releases

This document describes the Mimir release process as well as release shepherd responsibilities. Release shepherds are chosen on a voluntary basis.

## Release schedule

A new Grafana Mimir release is cut approximately once every quarter, at the beginning of March, June, September and December.
The following table contains past releases and tentative dates for upcoming releases:

| Version | Date       | Release shepherd   |
| ------- | ---------- | ------------------ |
| 2.0.0   | 2022-03-20 | Marco Pracucci     |
| 2.1.0   | 2022-05-16 | Johanna Ratliff    |
| 2.2.0   | 2022-06-27 | Oleg Zaytsev       |
| 2.3.0   | 2022-08-08 | Tyler Reid         |
| 2.4.0   | 2022-10-10 | Marco Pracucci     |
| 2.5.0   | 2022-11-28 | Mauro Stettler     |
| 2.6.0   | 2023-01-16 | Nick Pillitteri    |
| 2.7.0   | 2023-03-06 | Vernon Miller      |
| 2.8.0   | 2023-04-17 | Jon Kartago Lamida |
| 2.9.0   | 2023-05-29 | Felix Beuke        |
| 2.10.0  | 2023-09-06 | Oleg Zaytsev       |
| 2.11.0  | 2023-12-06 | Justin Lei         |
| 2.12.0  | 2024-03-11 | Yuri Nikolic       |
| 2.13.0  | 2024-06-17 | Dimitar Dimitrov   |
| 2.14.0  | 2024-10-07 | Vladimir Varankin  |
| 2.15.0  | 2025-01-06 | Casie Chen         |
| 2.16.0  | 2025-03-17 | Nick Pillitteri    |
| 2.17.0  | 2025-07-07 | Jeanette Tan       |
| 3.0.0   | 2025-10-20 | Dimitar Dimitrov   |
| 3.1.0   | 2026-05-18 | Toni Cárdenas      |
| 3.2.0   | 2026-08-19 | Laurent Dufresne   |

## Release shepherd responsibilities

The release shepherd is responsible for an entire minor release series, meaning all pre- and patch releases of a minor release.
The process formally starts with the initial pre-release, but some preparations should be made a few days in advance.

- We aim to keep the `main` branch in a working state at all times.
  In principle, it should be possible to cut a release from `main` at any time.
  In practice, things might not work out as nicely.
  A few days before the pre-release is scheduled, the shepherd should check the state of `main` branch.
  Following their best judgement, the shepherd should try to expedite bug fixes that are still in progress but should make it into the release.
  On the other hand, the shepherd may hold back merging last-minute invasive and risky changes that are better suited for the next minor release.
- There may be some actions left to address when cutting this release.
  The release shepherd is responsible for going through TODOs in the repository and verifying that nothing that is due this release is forgotten.
- On the planned release date, the release shepherd cuts the first pre-release (using the suffix `-rc.0`) and creates a new branch called `release-<major>.<minor>` starting at the commit tagged for the pre-release.
  New branch `release-<major>-<minor>` should be branched out from latest weekly release `r<xxx>`, where <xxx> is the weekly release number.
  In general, a pre-release is considered a release candidate (that's what `rc` stands for) and should therefore not contain any known bugs that are planned to be fixed in the final release.
- With the pre-release, the release shepherd is responsible for coordinating or running the release candidate in any end user production environment for at least 1 week.
  This is typically done at Grafana Labs.
- If regressions or critical bugs are detected, they need to get fixed before cutting a new pre-release (called `-rc.1`, `-rc.2`, etc.).

See [How to cut an individual minor release](#how-to-cut-an-individual-minor-release).

Patch releases are done on an ad-hoc basis as required for bug and CVE fixes
and are not necessarily handled by the release shepherd.
The patch release process is simpler -
see [How to cut an individual patch release](#how-to-cut-an-individual-patch-release)

## Branch management and versioning strategy

We use [Semantic Versioning](https://semver.org/).

We maintain a separate branch for each minor release, named `release-<major>.<minor>`, e.g. `release-1.1`, `release-2.0`.

The preferred flow is to merge new features and changes into the `main` branch
and to merge bug fixes into the latest release branch.
Bug fixes are then merged into `main` from the latest release branch.
The `main` branch should always contain all commits from the latest release branch.

In practice, bug fixes may end up in `main` first.
Big fixes which also affect a current release must also be backported to the release branch.
This process can be assisted by a GitHub action - see [Cherry-picking changes into release branch](#cherry-picking-changes-into-release-branch).

> **Note:** Branches with the `release-` prefix in the name are protected.
> Use an unprotected branch name pattern for making your PRs, e.g. `mygithubuser/release-notes` or `patch-release-<major>.<minor>.<patch>`.

## How to cut an individual minor release

### Minor release issue template

<details>
<summary>
Expand here to view the markdown for the minor release checklist template.

Create a Github Issue using the template and follow the steps.

Refer back to this document if further in-depth information is desired.

</summary>

````markdown
### Publish the release candidate

- [ ] Begin drafting the [release notes](https://github.com/grafana/mimir/blob/main/RELEASE.md#write-release-notes-document)
  - Create the release notes PR targeting the main branch
  - This step shouldn't block from publishing release candidate
  - After the release notes PR is merged (which usually happen after RC is published), cherry-pick them into the release branch
- [ ] Wait for any open PR we want to get merged before cutting the release candidate
  - We shouldn't wait for the open PRs beyond the scheduled release date
- [ ] Update `CHANGELOG.md`
  - [ ] Run `./tools/release/check-changelog.sh LAST-RELEASE-TAG...main` and add missing PRs to CHANGELOG
  - [ ] Ensure CHANGELOG entries are [sorted by type](https://github.com/grafana/mimir/blob/main/docs/internal/contributing/README.md#changelog)
  - [ ] Add a new section for the new release so that `## main / unreleased` is blank and at the top. The new section should say `## x.y.0-rc.0`.
- [ ] Run `./tools/release/notify-changelog-cut.sh CHANGELOG.md`
- [ ] Run `make mixin-screenshots`
  - Before opening the PR, review all updated screenshots and ensure no sensitive data is disclosed
- [ ] Create new release branch
  - [ ] Create the branch
    ```bash
    git checkout r<xxx> # xxx is the latest weekly release
    git checkout -b release-<version>
    git push -u origin release-<version>
    ```
  - [ ] Remove "main / unreleased" section from the CHANGELOG
  - [ ] If a new minor or major version is being released, adjust the settings in the `renovate.json5` configuration on the `main` branch by adding the new version.
        This way we ensure that dependency updates maintain the new version, as well as the latest two minor versions.
        For instance, if versions 3.1, 3.0 and 2.10 are configured in `renovate.json`, and version 3.2 is being released,
        during the release process `renovate.json5` should keep updated the following branches: `main`, `release-3.2`, `release-3.1`, `release-3.0`, and `release-2.10`.
- [ ] Publish the Mimir release candidate
  - [ ] Update VERSION in the release branch and update CHANGELOG with version and release date.
    - Keep in mind this is a release candidate, so the version string in VERSION and CHANGELOG must end in `-rc.#`, where `#` is the release candidate number, starting at 0.
  - [ ] [Tag the release](https://github.com/grafana/mimir/blob/main/RELEASE.md#how-to-tag-a-release)
    ```bash
    git checkout release-<version>
    ./tools/release/tag-release.sh
    ```
  - [ ] Wait until the CI pipeline succeeds
    - [ ] Verify that the GitHub release has been created with the binaries, the DEB and RPM packages, and the changelog section.
  - [ ] [Merge the release branch release-<version> into main](https://github.com/grafana/mimir/blob/main/RELEASE.md#merging-release-branch-into-main)
    ```bash
    ./tools/release/create-pr-to-merge-release-branch-to-main.sh
    ```
    This prepares a PR into `main` branch. On approval, **use** the `merge-approved-pr-branch-to-main.sh` script, following the [instruction](https://github.com/grafana/mimir/blob/main/RELEASE.md#merging-release-branch-into-main) on how to merge the PR with "Merge commit" (i.e. we DO NOT "Squash and merge" this one).
  - [ ] Announce the release candidate on social media such as on Mimir community slack using your own Twitter, Mastodon or LinkedIn account
- [ ] Publish a `mimir-distributed` Helm chart release candidate. Follow the instructions in [Release process for a release candidate](https://github.com/grafana/mimir/blob/main/operations/helm/charts/mimir-distributed/RELEASE.md#release-process-for-a-release-candidate)
- [ ] Promote experimental features to stable and remove deprecated features for the **next** release:
  - [ ] Open a PR into `main` branch for every experimental feature we want to promote to stable
  - [ ] Open a PR into `main` branch with any deprecated feature or configuration option removed in the next release

### Publish the stable release

- [ ] Publish the Mimir stable release
  - [ ] [Write release notes](https://github.com/grafana/mimir/blob/main/RELEASE.md#write-release-notes-document)
    - Ensure the any change to release notes in `main` has been cherry picked to the release branch
  - [ ] Update version in release-<version> branch
    - VERSION
    - CHANGELOG
    - `operations/mimir/images.libsonnet` (`_images.mimir` and `_images.query_tee` fields)
    - `operations/mimir-rules-action/Dockerfile` (`grafana/mimirtool` image tag)
    - Run `make build-jsonnet-tests`
  - [ ] [Tag the release](https://github.com/grafana/mimir/blob/main/RELEASE.md#how-to-tag-a-release)
    - NOTE: The release notes should be included at `docs/sources/mimir/release-notes` on the branch _before_ tagging the release.
    ```bash
    git checkout release-<version>
    ./tools/release/tag-release.sh
    ```
  - [ ] Wait until the CI pipeline succeeds
  - [ ] Review the GitHub release published by CI
  - [ ] [Merge the release branch release-<version> into main](https://github.com/grafana/mimir/blob/main/RELEASE.md#merging-release-branch-into-main)
    ```bash
    ./tools/release/create-pr-to-merge-release-branch-to-main.sh
    ```
    This prepares a PR into `main` branch. On approval, **use** the `merge-approved-pr-branch-to-main.sh` script, following the [instruction](https://github.com/grafana/mimir/blob/main/RELEASE.md#merging-release-branch-into-main) on how to merge the PR with "Merge commit" (i.e. we DO NOT "Squash and merge" this one).
  - [ ] If during the release process settings in the `renovate.json5` have been modified in such a way that dependency updates maintain more than the latest two minor versions,
        modify it again to ensure that only the latest two minor versions get updated, plus any older major version that we still want to keep updated.
        For instance, if versions 3.2, 3.1, 3.0 and 2.10 are configured in `renovate.json5`, `renovate.json5` should keep updated the following branches:
        `main`, `release-3.2`, `release-3.1`, and `release-2.10`.
  - [ ] Announce the release on socials
  - [ ] Open a PR to add the new version to the backward compatibility integration test (`integration/backward_compatibility.go`)
    - Keep the last 3 minor releases in `DefaultPreviousVersionImages` for upgrades.
    - Set `stableReleaseImage` to the new release for downgrades and keep it in the upgrade list.
  - [ ] Ensure the workflow to sync linux packages (RPM, deb) runs successfully within the next N hours or trigger it manually
  - [ ] [Publish dashboards to grafana.com](https://github.com/grafana/mimir/blob/main/RELEASE.md#publish-a-stable-release)
    - _This is addressed by Grafana Labs_
  - [ ] Publish the `mimir-distributed` Helm chart. Follow the instructions in [Release process for a final release](https://github.com/grafana/mimir/blob/main/operations/helm/charts/mimir-distributed/RELEASE.md#release-process-for-a-final-release)
````

</details>

### Show that a release is in progress

This helps ongoing PRs to get their changes in the right place, and to consider whether they need cherry-picking into release branch.

1. Make a PR to update `CHANGELOG.md` on main
   - Add a new section for the new release so that `## main / unreleased` is blank and at the top.
   - The new section should say `## x.y.0-rc.0`.
1. Get this PR reviewed and merged.
1. Run `./tools/release/notify-changelog-cut.sh CHANGELOG.md` to comment on open PRs with a CHANGELOG entry to rebase on `main` and move the CHANGELOG entry to the top under `## main / unreleased`

### Prepare your release

For a new major or minor release, create the corresponding release branch based on the main branch.
For a patch release, work in the branch of the minor release you want to patch.

To prepare a release branch, first create new release branch (release-X.Y) in the Mimir repository from the main commit of your choice,
and then do the following steps on a temporary branch (prepare-release-X.Y) and make a PR to merge said branch into
the new release branch (prepare-release-X.Y -> release-X.Y):

1. Make sure you've a GPG key associated with your GitHub account (`git tag` will be signed with that GPG key)
   - You can add a GPG key to your GitHub account following [this procedure](https://help.github.com/articles/generating-a-gpg-key/)
     - You may run into:

     ```
     error: gpg failed to sign the data
     error: unable to sign the tag
     ```

     - Follow the steps [here](https://docs.github.com/en/authentication/managing-commit-signature-verification/telling-git-about-your-signing-key#telling-git-about-your-gpg-key) to tell Git about your GPG key.

1. Update the version number in the `VERSION` file to say `X.Y-rc.0`
1. Update `CHANGELOG.md`
   - Ensure changelog entries for the new release are in this order:
     - `[CHANGE]`
     - `[FEATURE]`
     - `[ENHANCEMENT]`
     - `[BUGFIX]`
   - Run `./tools/release/check-changelog.sh LAST-RELEASE-TAG...main` and add any missing PR which includes user-facing changes.
   - `check-changelog.sh` script also reports number of PRs and authors on the top. Note the numbers and include them in the release notes in GitHub.

Once your release preparation PR is approved, merge it to the `release-X.Y` branch, and continue with publishing.

### Write release notes document

Each Grafana Mimir release comes with a release notes that is published on the website. This document is stored in `docs/sources/mimir/release-notes/`,
and contains following sections:

- Features and enhancements
- Upgrade considerations
- Bug fixes

Please write a draft release notes PR, and get it approved by Grafana Mimir's Product Manager (or ask PM to send PR with the document).
Make sure that release notes document for new version is available from the release branch, and not just `main`.
See [PR 1848](https://github.com/grafana/mimir/pull/1848) for an example PR.

### Publish a release candidate

To publish a release candidate:

1. Do not change the release branch directly; make a PR to the release-X.Y branch with VERSION and any CHANGELOG changes.
   1. Ensure the `VERSION` file has the `-rc.X` suffix (`X` starting from `0`).
1. After merging your PR to the release branch, run `./tools/release/tag-release.sh` to tag the new release from the release branch (see [How to tag a release](#how-to-tag-a-release)).
1. Wait until the CI pipeline succeeds. Once a tag is created, CI builds the release artifacts and [creates and publishes the GitHub pre-release](#creating-release-on-github).
1. Review the GitHub pre-release published by CI.
1. Merge the release branch `release-x.y` into `main` (see [Merging release branch into main](#merging-release-branch-into-main)).

### Creating release on GitHub

When you [push the release tag](#how-to-tag-a-release), the [`test-build-deploy.yml`](https://github.com/grafana/mimir/actions/workflows/test-build-deploy.yml) workflow:

1. Builds the release binaries (`make dist`, in the standardized build container) and the DEB/RPM packages (`make packages`).
1. Runs [`./tools/release/create-draft-release.sh`](tools/release/create-draft-release.sh), which:
   - Generates the release description with [`./tools/release/create-draft-release-notes.sh`](tools/release/create-draft-release-notes.sh), which contains:
     - The CHANGELOG section for the version being released.
     - For major and minor releases (including their release candidates), the content of the release notes document [written previously](#write-release-notes-document).
   - Creates a draft GitHub release and attaches the binaries and packages to it.
1. Publishes the release, which makes it immutable. Release candidates are published as pre-releases; stable releases are published as the final release and, when they are the newest stable release, marked as "latest".

Publishing the release makes it immutable, so make sure everything the release description needs is committed to the release branch **before** [tagging the release](#how-to-tag-a-release):

- For major and minor releases, the release notes document must be present at `docs/sources/mimir/release-notes/` on the release branch (not just on `main`). If it is missing, the `release` job fails instead of publishing an incomplete release.
- The CHANGELOG must contain the section for the version being released.

Follow the `release` job and, if it fails, fix the issue and re-run. You can preview the release details (title, pre-release/latest flags, artifacts, and description) without creating anything by running `./tools/release/create-draft-release.sh --dry-run` from the release tag.

### Publish a stable release

> **Note:** Technical documentation is automatically published on release tags or release branches with a corresponding
> release tag. The workflow that publishes documentation is defined in [`publish-technical-documentation-release.yml`](.github/workflows/publish-technical-documentation-release.yml).

> **Note:** Homebrew's [autobump job](https://github.com/Homebrew/homebrew-core/actions/workflows/autobump.yml)
> automatically updates the [`mimirtool` Homebrew formula](https://github.com/Homebrew/homebrew-core/blob/master/Formula/mimirtool.rb).
> The autobump job runs once every 24 hours, so it might take a day or two for the updated formula to be created and published.

To publish a stable release:

1. Do not change the release branch directly; make a PR to the `release-X.Y` branch with VERSION and any CHANGELOG changes.
   1. Ensure the `VERSION` file has **no** `-rc.X` suffix
   1. Update the Mimir version in the following locations:
      - `operations/mimir/images.libsonnet` (`_images.mimir`, `_images.query_tee` and `_images.mimirtool` fields)
      - `operations/mimir-rules-action/Dockerfile` (`grafana/mimirtool` image tag)
   1. Update Jsonnet tests: `make build-jsonnet-tests`
   1. Commit updated tests
1. Update dashboard screenshots
   1. Make sure that operations/mimir-mixin-tools/screenshots/.config is configured according to the directions in [operations/mimir-mixin-tools/screenshots/run.sh](https://github.com/grafana/mimir/blob/main/operations/mimir-mixin-tools/screenshots/run.sh)
   1. Make sure that operations/mimir-mixin-tools/serve/.config is configured according to the directions in [operations/mimir-mixin-tools/serve/run.sh](https://github.com/grafana/mimir/blob/main/operations/mimir-mixin-tools/serve/run.sh)
   1. Run `make mixin-screenshots`
   1. Review all updated screenshots and ensure no sensitive data is disclosed
   1. Open a PR
1. After merging your PR to the release branch, run `./tools/release/tag-release.sh` to tag the new release from the release branch (see [How to tag a release](#how-to-tag-a-release)).
1. Wait until the CI pipeline succeeds. Once a tag is created, CI builds the release artifacts and [creates and publishes the GitHub release](#creating-release-on-github).
   1. The description is generated from the release notes and/or CHANGELOG, so make sure they are up-to-date. Note though that it's possible to amend the description afterwards.
1. Review the GitHub release published by CI.
1. Merge the release branch `release-x.y` into `main` (see [Merging release branch into main](#merging-release-branch-into-main))
1. Check the `README.md` file for any broken links.
1. Open a PR to **add** the new version to the backward compatibility integration test (`integration/backward_compatibility_test.go`)
   - Keep the last 3 minor releases
1. Ensure that the daily workflow to sync linux packages in our internal deployment repository runs successfully later that day or trigger it manually so that the delay does not break renovate automation for our users.
1. Publish dashboards (done by a Grafana Labs member)
   1. Login to [https://grafana.com](https://grafana.com) with your Grafana Labs account
      1. Make sure your user in the Grafana Labs organization members list has Admin access.
   1. Open [https://grafana.com/orgs/grafana/dashboards](https://grafana.com/orgs/grafana/dashboards)
   1. For each dashboard at `operations/mimir-mixin-compiled/dashboards`:
      1. Open the respective dashboard page
      1. Click "Revisions" tab
      1. Click "Upload new revision" and upload the updated `.json`

## How to cut an individual patch release

Patch releases typically contain only dependency version bumps, Go version updates, or minor fixes in Mimir
to address bugs or CVEs.
The patch release process is be simplified in order to expedite the release fixes for CVEs.

### Patch release issue template

<details>
<summary>
Expand here to view the markdown for the patch release checklist template.

Create a Github Issue using the template and follow the steps.

Refer back to [How to cut an individual minor release](#how-to-cut-an-individual-patch-release)
in this document if further in-depth information is desired;
this patch process is a subset of the steps for the minor release process.

</summary>

````markdown
**Prepare**

- [ ] Update `CHANGELOG.md`. It is important to keep the changelog updated across all current release branches.
      This is typically done with a PR to `main`, which is then backported to the release branches,
      but any order is acceptable as long as `main` and all current release branches receive the changes.
  - [ ] Run `./tools/release/check-changelog.sh LAST-RELEASE-TAG...main` and add missing PRs to CHANGELOG
  - [ ] Ensure CHANGELOG entries are [sorted by type](https://github.com/grafana/mimir/blob/main/docs/internal/contributing/README.md#changelog)
  - [ ] Add a new section for the new patch release titled `## <major>.<minor>.<patch>`.
        The `## main / unreleased` section at the top will be blank after moving the change list to the patch release.
  - [ ] Merge the PR after approval and ensure changes are applied to all current release branches.
- [ ] Run `./tools/release/notify-changelog-cut.sh CHANGELOG.md`
- [ ] Create a branch from the current minor release branch (`release-<major>.<minor>`).
      The `release-` branch prefix is reserved, but patterns such as `patch-release-<major>.<minor>.<patch>` work.
- [ ] Update all version tags in the `release-<version>` branch with a find and replace.
      Some files to check:
  - [ ] VERSION
  - [ ] CHANGELOG
  - [ ] `operations/mimir/images.libsonnet` (`_images.mimir`, `_images.query_tee` and `_images.mimirtool` fields)
  - [ ] `operations/mimir-rules-action/Dockerfile` (`grafana/mimirtool` image tag)
- [ ] Run `make build-jsonnet-tests`
- [ ] Commit changes and merge the PR after approval

**Publish**

- [ ] [Tag the release](https://github.com/grafana/mimir/blob/main/RELEASE.md#how-to-tag-a-release)
  ```bash
  git checkout release-<version>
  ./tools/release/tag-release.sh
  ```
- [ ] Wait until the CI pipeline succeeds
- [ ] Verify that the GitHub release has been created with the binaries, the DEB and RPM packages, and the changelog section.
- [ ] Verify that Docker Hub has `<major>.<minor>.<patch>` tags for `grafana/mimir`, `grafana/mimirtool` and `grafana/query-tee`, with amd64 and arm64 images.
- [ ] Verify that `docker run --rm grafana/mimir:<major>.<minor>.<patch> -version` shows all correct versions: the Go version, Mimir version, and git revision.

**Follow up**
This cleanup is only required if the `main` branch has not already been updated
with the latest CHANGELOG, version, and bug/security fix updates from the patched release branches.

- [ ] [Merge the release branch release-<version> into main](https://github.com/grafana/mimir/blob/main/RELEASE.md#merging-release-branch-into-main)
  ```bash
  ./tools/release/create-pr-to-merge-release-branch-to-main.sh
  ```
  This prepares a PR into `main` branch.
  On approval, merge with the `merge-approved-pr-branch-to-main.sh` script,
  following the [instruction](https://github.com/grafana/mimir/blob/main/RELEASE.md#merging-release-branch-into-main)
  to **merge the PR with a merge commit** (i.e. we DO NOT "Squash and merge" this one).
````

</details>

## Git tools and workflows

### How to Tag a Release

**How to tag a release:**

```bash
git checkout release-<version>
./tools/release/tag-release.sh
```

**How it works:**

Every release is tagged with `mimir-<major>.<minor>.<patch>`, e.g. `mimir-2.0.0`.
Note the `mimir-` prefix, which we use to specifically avoid the Go compiler recognizing them as version tags.
We don't want compatibility with Go's module versioning scheme, since it would require us to keep each major version's
code in its own directory beneath the repository root, f.ex. v2/.

### Cherry-picking changes into release branch

To cherry-pick a change (commit) from `main` into release branch we use a GitHub action and labels:

Add a `backport <release-branch>` label to the PR you want to cherry-pick, where `<release-branch>` is the branch name
according to [Branch management and versioning strategy](#branch-management-and-versioning-strategy).
You can add this label before or after the PR is merged. Grafanabot will open a PR targeting the release
branch with the merge commit of the PR you labelled. See [PR#2290 (original PR)](https://github.com/grafana/mimir/pull/2290) and
[PR#2364 (backport PR)](https://github.com/grafana/mimir/pull/2364) for an example pair.

In case the automated backport failed, follow the steps from grafanabot's comment to do a manual cherry-pick.

### Merging release branch into main

Create a PR to merge the release branch `release-X.Y` into main. via a **PR with a merge commit**.
This PR **must be merged with a merge commit**.
Do not use the "Squash and merge" option.

This can be done with the scripts under `tools/release` in this repo (preferred), or manually.

#### Option 1: release tools scripts

1. Run the script below and follow its instructions to create the PR:
   ```bash
   ./tools/release/create-pr-to-merge-release-branch-to-main.sh
   ```
   The script creates the `merge-release-X.Y-to-main` branch from `main` and merges `release-X.Y` into it.
   Resolve any conflicts and ensure that the `VERSION` file has the version of the latest release branch.
1. Run the script below with the branch name to merge the PR:
   ```bash
   ./tools/release/merge-approved-pr-branch-to-main.sh <merge-release-X.Y-to-main>
   ```
   The script merges the branch into `main` with a merge commit and pushes `main` to GitHub.

#### Option 2: manual merge

1. Create the `merge-release-X.Y-to-main` branch from the upstream `main` branch.
1. Merge `release-X.Y` into it and resolve any conflicts.
   Ensure that the `VERSION` file has the version of the latest release branch.
1. Open a PR to merge `merge-release-X.Y-to-main` into `main`.
1. After approval, merge `merge-release-X.Y-to-main` into `main` locally and push `main` to GitHub.
   The branch protection on `main` allows this push because the PR is approved.
