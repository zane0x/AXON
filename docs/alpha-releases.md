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

## Optional independent App review (off by default)

Human approval remains the default and requires the same trusted nonauthor
approval of the exact live version PR head. An outstanding formal change
request is never overridden by a check. The alpha.32 bootstrap is separate and
unchanged. The App path does not treat a status context, a check name alone,
comments, approval-like prose, or a self-review as authority.

A separate reviewed administrator change on trusted `main` may set
`.github/alpha-release/trusted-review-app.json` to an object with `enabled: true`,
the exact numeric `repositoryId` and `appId`, a case-sensitive `checkName`,
the separate `activationPr` number and `protectionRulesetId`, and an explicit
UTC `notBefore` lower bound. The App pin commit must only change this file
and must come from that separately merged same-repository activation PR,
with formal approval on its exact head from a distinct repository
administrator before merge. GitHub's server-side activation merge time is
an additional mandatory boundary, even if `notBefore` is backdated.
Keep the App independent of
the version author and the repository CI publisher. Verify its administrator,
review implementation and credentials independently before activation; a
publisher cannot inspect vendor review internals or prove that two
organizations are independent. The version PR is still package-version-only;
it cannot set the pin. The publisher loads the configuration from the
trusted main predecessor, not the Pull Request checkout or payload.

The App route also requires GitHub to confirm that main is protected by the
pinned, active repository-owned pull-request ruleset, with independent
approval, stale-approval dismissal, approval of the latest push and a
visible empty bypass list. GitHub's Rulesets REST API can omit
`bypass_actors` for callers without ruleset write access. Missing evidence
blocks this route; the workflow will not request administration/write
permissions, a PAT, or assume a hidden bypass is empty. An unprotected
main also blocks the route. Current AXON has not supplied an independently
verified protected activation; this remains disabled and useful only for
offline verification. GitHub's separate classic Branch Protection REST
endpoint requires Administration read, which is not granted here and does
not make Ruleset bypass metadata visible. A separate authorized
administrative attestation design would be needed if the platform does not
expose sufficient read-only evidence.

The App must create a dedicated, single-check suite after the version PR was
opened and after activation. Both the GitHub check and suite must link only
to that exact same-repository version PR head, not to the merge/base result.
The repo-scoped API, immutable numeric App identity, matching run/suite IDs,
suite server creation time and a successful ordered run/suite completed
before squash are all required. The successful run must be within 24 hours of
merge. A GitHub REST check run does not expose a server-created timestamp;
the suite's server creation time gives a conservative lower bound. The
pin is trusted to issue a real independent verdict, not arbitrary timestamps.
A repeated/ambiguous run, missing PR linkage, queued suite or observable
rerequest/reset is not publication authority. The Checks API cannot prove
the historical absence of rerequests: the gate rejects observable resets
and multiplicity, and the expected producer does not handle rerequest or
re-approval events. This conservative profile expects one dedicated suite
with matching completion/update times; unverifiable timing fails closed. Some real Apps cannot satisfy this profile;
do not enable it without observing the real integration on a throwaway
version PR. A check can change after validation, as can a GitHub review;
this is a point-in-time gate, not a cross-API lock.

The extra Checks permission is **read-only** and belongs only to the
conditional App validation job. It never starts when a formal approval is
accepted or when the pin is disabled. Its only checkout is the previously
verified exact current main candidate, never the version PR head or an
artifact. The writer retains only contents write; it cannot create or
rerequest checks. No App credential is used by the publisher.

A merged or existing version PR opened before the independently reviewed
activation merge, including the existing #90 candidate, cannot be
grandfathered onto this path even by backdating the configured timestamp. For an old still-open version PR,
use a real qualified human reviewer or prepare a fresh version PR after a
separately reviewed activation and verified integration; reusing old check
results is not supported.
