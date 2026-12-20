# Independent AXON alpha-version policy Check (disabled by default)

This Check is not a code review or a GitHub pull-request approval. It can only
attest one exact, mechanical change: the existing root Git tree is identical
except for the regular `package.json` blob, where exactly the canonical version
field increases by one within the same alpha line. It separately verifies the
published prerelease predecessor, available target version, and exact latest
successful PR CI. Ordinary feature pull requests still need independent review.

## Dry run (no App or paid API)

Run **AXON version-only review** on the default `main` branch and supply the open
version PR number and exact CI run ID. The workflow_dispatch path only validates;
it cannot enter either publisher job, needs no App secret, does not pass a token
to the validator, and emits no Check. A standard public GitHub-hosted runner is
sufficient; public REST reads can be rate limited. Local read-only equivalent:

    env -u GITHUB_TOKEN node .github/alpha-release/version-review-run.mjs dry-run PR_NUMBER CI_RUN_ID

A positive log on this path is mechanical validation only. The current branch,
CI attempt, release/tag and exact SHA facts must still match at any later live
run. A PR that predates trusted App activation is never grandfathered.

## Owner-controlled live setup (not part of installing this code)

1. Keep `ENABLE_AXON_VERSION_CHECK` unset until the consumer policy, exact
   activation PR, and no-bypass main ruleset have passed independent review.
   The producer reuses the consumer's read-only trusted activation gate. Hidden
   or unavailable bypass/protection evidence stops before the credential-bearing
   job. Do not grant administrative API credentials to make a failed preflight pass.
2. Use a dedicated GitHub App whose administrative owner is independent of the
   version PR author. Install only on AXON, no webhooks or unnecessary
   permissions. Only repository `Checks: write` and mandatory metadata read
   are needed by the App; the ordinary runner token makes bounded read-only
   GitHub queries. Do not grant write rights for Contents, Pull Requests,
   Actions, Administration or releases. The App does not merge or release.
3. Create `axon-version-review-publisher` in GitHub's deployment environments,
   restrict deployment to protected `main` alone, require an independent
   reviewer (an identifiable user other than PR author, not a team), prevent
   self-review and admin bypass, and restrict secrets to that environment. The
   read-only preflight verifies the exact branch and required-reviewer policy.
   GitHub can omit the environment admin-bypass switch from its read response;
   a trusted administrator must explicitly verify it in the environment settings. No direct push or ruleset bypass may exist on trusted main.
   Put `AXON_VERSION_CHECK_APP_PRIVATE_KEY` directly into the protected
   environment, never repository-wide or in chat, code, logs or PR artifacts.
   The App ID comes from the protected consumer pin; the pinned token action
   requests only a short-lived AXON installation token with Checks write.
4. Confirm that no automation or individual who can author/modify a version PR
   can administer the App, alter the protection, or read the environment secret
   in the threat model you require. The same all-powerful GitHub owner/admin can
   always reconfigure controls; a protected workflow is not a separate
   administrative authority. Use independently held administration if that
   separation is required. The workflow cannot audit an administrator's ability
   to change those settings later.
5. Only after the independently reviewed policy and owner setup are verified,
   explicitly enable the repository variable. With no enable variable, no
   credential-bearing job runs. `workflow_run` reacts to successful release
   branch PR CI, but event payload alone is never authority. A read-only
   preflight finishes before the job enters the protected environment. The
   publisher independently rechecks after environment approval and before
   completion. Never re-run ordinary GitHub CI with App secrets.

Neither validator nor publisher checks out a PR or uses its scripts, actions,
cache, artifact or free-text claims. The exact trusted default revision is the
only checkout; manifests and Git object responses are parsed as data. Version
PRs with ambiguous history, annotated predecessor tags, resumed CI with changed
base/head, or unsupported GitHub field linkage fail closed. The publisher tries
one Check per exact head and name, serializes publish attempts, and never retries
an ambiguous create. An orphaned or ambiguous Check requires independent
inspection, not minting a new matching Check. GitHub controls suite linkage and
timestamps. A displayed Check is not release authorization: the consumer must
verify the exact app, Check, suite, pull request, timestamps, rule evidence and
activation again. Until a future real check can be proven without these fences
failing, the existing manual gate stays in force.

## Automation limit

The supported live plan is **semi-automatic**. The deterministic validation runs
without a person. GitHub's required environment reviewer must still authorize
each new credential-bearing deployment; the workflow does not replace that
approval or supply it itself. AXON does not currently have proven independent
administration or a read-visible no-bypass policy that meets this preflight.
Consequently this is a disabled, dry-run-usable candidate, not a deployed or
fully autonomous review service.

A future hands-off path would require independently administered, positively
verified credential control: for example, a separate trusted publisher limiting
short-lived Check capability to exact protected default-branch provenance, or
workload federation with a supported independently managed organization App
and verified repository/ref/workflow claims. An administrator would have to
approve and verify such a design separately. Removing environment review on the
same owner's unverified controls, increasing token rights to see bypass fields,
or treating a GitHub App name or a green icon as independent authority is not a
hands-off alternative.
