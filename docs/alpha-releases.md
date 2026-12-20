# Automatic GitHub alpha prereleases

Release changes remain ordinary, single-parent (normally squash-merged) PRs into
`main`. Use a same-repository branch named `release/v<version>`, change only the
root `package.json` version, and advance the existing published alpha suffix by
exactly one. A trusted nonauthor with repository write permission must formally approve the PR's exact head on
GitHub before it is merged. A merge, comment, label, or lone maintainer's
self-approval does not substitute for an independent GitHub approval.
Repositories without such a reviewer should keep manual prereleases until one is
available or add a separately reviewed, authenticated review integration.
The workflow publishes neither stable versions nor npm packages.

A completed successful `CI` workflow run from a same-repository push to the
trusted default `main` branch wakes the publisher. The read-only job matches the
webhook and fresh GitHub action-run metadata to the registered
`.github/workflows/ci.yml` identity. For that run attempt the `verify` job
must have passed dependency install, typecheck, build and the whole test suite
in order. If the workflow's release-check steps are intentionally renamed, update
the publisher's expected step names through review. The same job verifies the
current main commit, exact tree, merged version PR and prior published alpha.
The offline release-policy tests also gate publication. It does not consume PR
artifacts, caches or manual tag/name inputs. The separate writer has only
`contents: write`, rechecks the pin/package/prior release, claims the tag with a
create-only API, and verifies the resulting GitHub prerelease and source archives.
Only the job's GitHub token is used. If a tag already exists, the workflow never
adopts, replaces or deletes it. An interrupted run after tag creation must be
reconciled explicitly by a maintainer. A second run queued before the first
published may stop at the duplicate guard; it never publishes a duplicate.
The workflow never marks an alpha as latest.
The Actions group serializes this publisher, not other privileged writers.
GitHub does not atomically publish a release only if a ref still has a
specified target. Treat this workflow as the sole writer for its version tags
while it runs. It checks the tag immediately before publishing and re-reads both
the tag and release afterward. Any mismatch fails loudly, with no automatic
retagging, deletion or protection changes.

The first rollout has one auditable exception: `bootstrap.json` pins the already
independently reviewed alpha.32 version-only commit and its green main CI run
(PR #87). That historical review happened outside GitHub; there is no formal
GitHub approval for #87. The exception is allowed only on the new
workflow's first-deployment commit, whose sole parent must be the pinned version
commit and whose additions must be exactly the release-only infrastructure
files. Both the historical and deployment CI runs must be successful trusted main
pushes with successful required `verify` steps. Alpha.31 must be the actual
previously published release, alpha.32 must not yet have a tag or release, and
the current main version/tree must still match.
If another change merges first or main advances before publication, it fails
closed; rerun the deployment's CI only while that exact commit is still main,
or have a maintainer reconcile manually. The bootstrap is not a future bypass.

Install from the GitHub release's source archive using Node 22 and pnpm 10:
`pnpm install --frozen-lockfile`, `pnpm build`, then `pnpm pack` for a local
tarball. GitHub's source archives remain the existing distribution channel.
