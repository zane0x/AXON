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

## Optional controller-reviewed, mechanically authorized version release

**Decision:** Keep the formal nonauthor-review lane and the historical first
deployment unchanged. A separate, default-disabled lane can authorize **only**
a byte-exact increment of one top-level prerelease `version` token in
`package.json`, without changing its regular Git file mode, scripts,
dependencies, lockfile, CI, or any other file or byte. This is a mechanical
release decision, **not** a GitHub review, a bot approval, or independent model
identity. No new credentials are required by the publisher.

**Trust boundary:** This lane is suitable only when the authorized controller
and owner are trusted, the PR author cannot merge directly or alter protections,
and the controller obtains a genuine independent review before it merges.
Implementation agents have no operational merge or governance authority by
role and sandbox; the owner and trusted controller retain that authority.
GitHub protects strict CI and branch rules, but it cannot certify that a
separately assigned Dot reviewer read the diff. Do not attribute the platform's
blocking rules or publisher acceptance to that reviewer.

**Governance (owner only):**

1. Keep ordinary agents, PR branches and candidate artifacts away from merge
   credentials, policy/configuration changes and repository settings. Only
   the owner-designated governance path can change this release policy, CI,
   workflow, rule/owner settings, dependency/runner scripts or review
   instructions (such as `AGENTS.md`, `CLAUDE.md`, `GEMINI.md`, `REVIEW.md`
   or `.github` review instructions/skills). An AI recommendation does not
   authorize change or activation. Do not weaken existing required reviews or
   checks to satisfy this lane.
2. Verify the repo-owned main ruleset is active, requires pull requests and
   permits squash, has no bypass actors, and strictly requires `verify` from
   the GitHub Actions App (ID 15368). Configure the controller as the only
   operational merge writer, never a bypass actor. In the GitHub repository UI
   the owner must explicitly inspect and confirm **no bypass actors**. GitHub's
   [rulesets REST API](https://docs.github.com/en/rest/repos/rules#get-a-repository-ruleset)
   hides `bypass_actors` from read-only callers. The publisher will not infer
   that a missing field is empty. Instead, it requires the owner-certified
   config below, byte-exact match of the read-visible `updated_at` marker,
   matching digest of visible conditions, detail rules and effective main
   rules for that ID, and the same strict effective protection checks. If the
   runtime ever sees a bypass field, it must be an explicit empty array.
3. The owner must independently inspect and merge a **separate activation/
   governance PR**, never a routine PR or the activation PR approved by the
   automation itself. Review the fields from the configured repo and rule ID:
   `{"enabled":true,"repositoryId":...,"controllerId":...,"rulesetId":...,
   "ownerVerifiedNoBypass":true,"rulesetUpdatedAt":"...Z",
   "rulesetRulesSha256":"...","notBefore":"...Z"}`. The default remains
   `{"enabled":false}`. Set `notBefore` to the actual verified activation
   cutover at or after the audited ruleset revision, never backdate it.
   `controllerId` is the numeric GitHub account
   allowed as the version PR's `merged_by.id`. If the owner and Dot connector
   use the same account (for example the `zane0x` connector), GitHub cannot
   distinguish their sessions or identify an author/admin operating role; this is
   still a trusted controller boundary, not a proof that the agent reviewed.
   The pin is read from the actual squash parent, never the version PR itself.

   Obtain `updated_at` and the SHA-256 digest from the **same** configuration
   you inspected (using read-only REST on the publisher side). In a cloud
   checkout of the reviewed policy, read GitHub's JSON responses
   `GET /repos/OWNER/REPO/rulesets/ID` and
   `GET /repos/OWNER/REPO/rules/branches/main` into local files
   `ruleset.json` and `effective.json`. Compute the digest without publishing
   administrative fields:

   `node --input-type=module -e 'import{readFileSync as r}from"node:fs";import{visibleRulesFingerprint as f}from"./.github/alpha-release/mechanical.mjs";const read=(p)=>JSON.parse(r(p,"utf8"));const d=read("ruleset.json");const h=f(process.argv[1],d.id,read("effective.json"),d);if(!h||!d.updated_at)process.exit(1);console.log(d.updated_at,h)' OWNER/REPO`

   Missing marker or unreadable policy fails closed. The marker is not a
   cryptographic or monotonic revision: timestamp precision can collapse
   rapid edits, and public rules may return to an identical state (ABA).
   Do not change or toggle rules while releases are enabled/in-flight. For
   any governance edit, pause publishing, re-inspect the bypass list and
   capture a fresh read-visible marker/digest before reapproval. The stronger
   ruleset-history version endpoint requires administrative write access; do
   not grant it to the publisher. Validate this trust boundary with a
   non-release fixture before use.

**Controller checklist per PR:**

1. Obtain the current same-repository PR and full head/base IDs from GitHub.
   Keep feature review and full CI independent; governance file changes stop
   for an owner-controlled review and merge. An existing version PR can be
   refreshed by adding a merge of current protected main to its branch rather
   than force-pushing; require a new CI run and review. The PR head may have
   multiple parents; the final main commit must still be a one-parent squash.
2. Send the immutable diff/tree and CI evidence to a genuinely separate
   reviewer context with no merge or policy permissions. Treat findings as a
   blocker. Before merge, persist a **private authoritative controller
   receipt**: exact repo/PR/head/base/tree, review task/reference and independent
   conclusion, complete CI run/attempt identifiers, policy revision, timestamp
   and authorized merge actor. Any head/base or relevant check change invalidates
   the receipt. A public, redacted PR summary with commits and check links is
   optional; the publisher never trusts it, an approval label, comments,
   transcripts, or stashed artifacts as review authority.
3. Re-read the rules and exact current head/base/checks; serialize merge
   decisions. Use the exact-head `sha` guard when squashing. GitHub's merge API
   does not compare-and-swap the base; required up-to-date checks and a single
   trusted merge writer are necessary. The publisher fails closed if the actual
   landed tree or squash parent differs, but that does not undo a merge.
4. Independent of the private receipt, the postmerge validator matches the
   current default main push and full tree, exact premerge CI run/attempt and
   associated PR head/base before squash, required job/steps, then the existing
   predecessor, same-channel prerelease, and tags. Machine acceptance does not
   establish that the controller followed the review checklist.

**Rollback:** For emergency revocation, stop controller merges and cancel any
in-flight validate/publish run before disabling the config via the owner path.
Inspect the tag and release before any retry; never overwrite or auto-delete
them. The ordinary human lane stays available.

### Durable provider evidence after a squash

GitHub can clear `workflow_run.pull_requests` (and check suite associations)
after a PR merges. Do not infer which base CI tested from an empty list or
from the merged PR alone. For a same-repository release branch, CI captures
the GitHub event in a separate `capture-pr-receipt` job. It has no repository
token permissions, checkout, contributed code, artifact or cache; it emits
one bounded, versioned record. The ordinary required `verify` job runs after
that receipt. The required verify job still runs when the receipt job fails,
and reports failure after the normal checks if receipt generation failed, or
CI was cancelled. Ordinary pushes and PRs intentionally skip only the receipt
job, not verify. There is no new paid service or publishing permission.

The publisher queries pull request CI by both the merged PR's head branch
and its exact commit. Two different branches can share a commit. Both the
initial query and the final recheck must return exactly one run. Multiple
runs for that branch and commit, incomplete lists, a run created before the
PR opened, or a changed attempt stop publication. Branch filtering alone
cannot identify a PR or prove what base it tested.

The publisher finds exactly one receipt job in the exact trusted CI run
and attempt using GitHub's Jobs API, checks its step and timing before
`verify`, and reads that job's GitHub-hosted log. It accepts one structured
line, matches its exact PR/repository/head/base/run identity, and verifies
the tested merge tree equals the actual landed version tree. An available
live association is still checked and contradictory live metadata fails.
No candidate-controlled source can change the receipt workflow in this lane:
the head/landed tree must match and the only allowed edit against the actual
base is the byte-exact package version token. The logs endpoint redirect
uses only documented GitHub Actions log origins, never forwards authorization
and never logs the signed URL.

If an old run lacks the isolated receipt, or the provider expired/redacted
its log or merge commit, the mechanical lane remains blocked. Do not rerun
old CI as premerge proof, manually move a tag, add a bootstrap shortcut or
use the controller's private receipt to impersonate GitHub evidence. For an
unpublished release, use an owner-governed forward correction to restore
only the unpublished version and land the CI repair, then exercise the
receipt log end-to-end on a non-release dry run. Prepare a new normal
version PR with fresh CI and independent controller review. Restoring an
unpublished version does not revert merged feature code.
