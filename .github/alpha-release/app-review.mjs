import { approvalCandidates, check, positiveId, repoName, reviewerPermission, sha } from "./policy.mjs";

export const appPinPath = ".github/alpha-release/trusted-review-app.json";
const timestamp = /^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d{1,3})?Z(?![\s\S])/;
const checkName = /^[A-Za-z0-9][A-Za-z0-9 ._:/-]{0,99}(?![\s\S])/;
const dayMs = 86_400_000;
function time(value) {
  return typeof value === "string" && timestamp.test(value) ? Date.parse(value) : NaN;
}

export function configuredAppPin(config, repoId) {
  check(config && typeof config === "object" && !Array.isArray(config), "invalid trusted App configuration");
  if (config.enabled === false && Object.keys(config).length === 1) return null;
  check(config.enabled === true && Object.keys(config).sort().join(",") ===
    "activationPr,appId,checkName,enabled,notBefore,protectionRulesetId,repositoryId" &&
    positiveId(config.appId) && positiveId(config.activationPr) && positiveId(config.protectionRulesetId) &&
    positiveId(repoId) && config.repositoryId === repoId &&
    typeof config.checkName === "string" && checkName.test(config.checkName) &&
    Number.isFinite(time(config.notBefore)), "invalid trusted App pin");
  return config;
}

export function confirmedMainProtection(pin, repository, branch, activeRules, ruleset) {
  const same = (name) => typeof name === "string" && name.toLowerCase() === repository.toLowerCase();
  const requiresIndependentReview = (rule) => rule.type === "pull_request" &&
    Number.isSafeInteger(rule.parameters?.required_approving_review_count) &&
    rule.parameters.required_approving_review_count >= 1 &&
    rule.parameters.dismiss_stale_reviews_on_push === true && rule.parameters.require_last_push_approval === true;
  // GitHub may hide bypass_actors from read-only tokens. Absence is not an
  // empty list. Do not escalate the token or enable publication to get around it.
  return branch?.name === "main" && branch.protected === true &&
    Array.isArray(activeRules) && activeRules.some((rule) => rule.ruleset_id === pin.protectionRulesetId &&
      rule.ruleset_source_type === "Repository" && same(rule.ruleset_source) && requiresIndependentReview(rule)) &&
    ruleset?.id === pin.protectionRulesetId && ruleset.source_type === "Repository" && same(ruleset.source) &&
    ruleset.target === "branch" && ruleset.enforcement === "active" &&
    Array.isArray(ruleset.bypass_actors) && ruleset.bypass_actors.length === 0 &&
    Array.isArray(ruleset.rules) && ruleset.rules.some(requiresIndependentReview);
}

export function pinOnlyActivation(pin, associated, commit, activation, versionPrNumber) {
  return activation?.number === pin.activationPr && activation.number !== versionPrNumber &&
    activation.merged === true && activation.state === "closed" && sha.test(activation.merge_commit_sha) &&
    activation.merge_commit_sha === associated && commit?.sha === associated &&
    Array.isArray(commit.parents) && commit.parents.length === 1 &&
    Array.isArray(commit.files) && commit.files.length === 1 &&
    commit.files[0].filename === appPinPath && commit.files[0].status === "modified" &&
    activation.base?.ref === "main" && activation.base.repo?.id === pin.repositoryId &&
    activation.head?.repo?.id === pin.repositoryId && sha.test(activation.head.sha) &&
    positiveId(activation.user?.id) && Number.isFinite(time(activation.merged_at));
}

export async function fetchTrustedAppProtection(api, pin, repo) {
  check(repoName.test(repo) && positiveId(pin?.protectionRulesetId), "missing trusted ruleset identity");
  const [branch, active, ruleset] = await Promise.all([
    api("/branches/main"), api("/rules/branches/main"), api("/rulesets/" + pin.protectionRulesetId),
  ]);
  check(confirmedMainProtection(pin, repo, branch, active, ruleset),
    "cannot prove active independently reviewed main protection and no bypass");
}

async function activationReviews(api, number) {
  const result = [];
  for (let page = 1; page <= 20; page++) {
    const batch = await api(`/pulls/${number}/reviews?per_page=100&page=${page}`);
    check(Array.isArray(batch), "invalid activation review list");
    result.push(...batch);
    if (batch.length < 100) return result;
  }
  throw new Error("activation review list exceeded its pagination limit");
}

/** api is repo-scoped, permits GET only in a producer's preflight, and optionally maps 404 to null. */
export async function fetchTrustedAppActivation(api, pin, { repo, mainSha, versionPrNumber }) {
  check(sha.test(mainSha) && positiveId(versionPrNumber) && positiveId(pin?.activationPr),
    "missing pin activation identity");
  await fetchTrustedAppProtection(api, pin, repo);
  const [latest, activation] = await Promise.all([
    api("/commits?sha=" + mainSha + "&path=" + encodeURIComponent(appPinPath) + "&per_page=1"),
    api("/pulls/" + pin.activationPr),
  ]);
  const associated = latest?.[0]?.sha;
  check(sha.test(associated), "trusted pin has no verifiable activation commit");
  const commit = await api("/commits/" + associated);
  check(pinOnlyActivation(pin, associated, commit, activation, versionPrNumber),
    "trusted pin does not match a separate exact pin-only activation PR");
  for (const user of approvalCandidates(activation, await activationReviews(api, activation.number))) {
    const role = await api("/collaborators/" + encodeURIComponent(user.login) + "/permission", { missing: true });
    if (reviewerPermission(user, role) && role.permission === "admin") {
      return { commit: associated, mergedAt: activation.merged_at };
    }
  }
  throw new Error("App pin activation requires exact-head formal approval by an independent repository administrator");
}

/** Select only immutable GitHub PR facts, never the PR body or a supplied assertion. */
export function reviewCandidate(pr, pin, mergeSha, activation) {
  const opened = time(pr?.created_at), merged = time(pr?.merged_at);
  const candidate = {
    id: pr?.id, number: pr?.number, authorId: pr?.user?.id, head: pr?.head?.sha,
    headRef: pr?.head?.ref, openedAt: pr?.created_at, mergedAt: pr?.merged_at,
    activationCommit: activation?.commit, activatedAt: activation?.mergedAt,
  };
  check(positiveId(candidate.id) && positiveId(candidate.number) && positiveId(candidate.authorId) &&
    sha.test(candidate.head) && candidate.head !== mergeSha && typeof candidate.headRef === "string" &&
    pr.head.repo?.id === pin.repositoryId && pr.base?.repo?.id === pin.repositoryId &&
    sha.test(candidate.activationCommit) && candidate.activationCommit !== mergeSha &&
    opened > Math.max(time(pin.notBefore), time(candidate.activatedAt)) && merged > opened,
  "PR predates the independently reviewed App activation or is not eligible");
  return candidate;
}

function matchesPullRequest(rows, candidate, repoId) {
  if (!Array.isArray(rows)) return false;
  const matches = rows.filter((pr) => pr?.number === candidate.number);
  return rows.length === 1 && matches.length === 1 && matches[0].id === candidate.id &&
    matches[0].head?.sha === candidate.head && matches[0].head?.ref === candidate.headRef &&
    matches[0].head?.repo?.id === repoId && matches[0].base?.repo?.id === repoId &&
    matches[0].base?.ref === "main";
}

function uniqueRun(result, pin) {
  const rows = result?.check_runs;
  check(result?.total_count === 1 && Array.isArray(rows) && rows.length === 1 &&
    rows[0].app?.id === pin.appId && rows[0].name === pin.checkName && positiveId(rows[0].id),
  "missing or ambiguous exact App check");
  return rows[0];
}

function appIsIndependent(app, pin, authorId) {
  return app?.id === pin.appId && positiveId(app?.owner?.id) && app.owner.id !== authorId &&
    typeof app.slug === "string" && app.slug !== "github-actions";
}

/** Returns only an identity binding; no output text, details URL or external_id is trusted. */
export function exactAppProof({ pin, candidate, commitRuns, suite, suiteRuns }) {
  const run = uniqueRun(commitRuns, pin);
  const fromSuite = uniqueRun(suiteRuns, pin);
  check(positiveId(suite?.id) && run.check_suite?.id === suite.id && fromSuite.check_suite?.id === suite.id &&
    suite.latest_check_runs_count === 1 && suite.repository?.id === pin.repositoryId && suite.head_sha === candidate.head &&
    suite.head_branch === candidate.headRef && matchesPullRequest(suite.pull_requests, candidate, pin.repositoryId) &&
    appIsIndependent(suite.app, pin, candidate.authorId) && suite.status === "completed" && suite.conclusion === "success",
  "App check suite is not a current dedicated success for the exact PR head");
  for (const match of [run, fromSuite]) {
    check(match.id === run.id && match.head_sha === candidate.head && match.app?.owner?.id === suite.app.owner.id &&
      appIsIndependent(match.app, pin, candidate.authorId) &&
      matchesPullRequest(match.pull_requests, candidate, pin.repositoryId) &&
      match.status === "completed" && match.conclusion === "success" &&
      match.started_at === run.started_at && match.completed_at === run.completed_at,
    "App check run is not a matching exact-head completed success");
  }
  const opened = time(candidate.openedAt), merged = time(candidate.mergedAt);
  const created = time(suite.created_at), updated = time(suite.updated_at);
  const started = time(run.started_at), completed = time(run.completed_at);
  // GitHub creates the suite after the referenced commit exists. A dedicated suite
  // recorded after this PR opened and its one matching run bound to the same head
  // provide an authoritative lower bound that App-provided start time alone cannot.
  check(opened > Math.max(time(pin.notBefore), time(candidate.activatedAt)) && created > opened && started >= created &&
    completed > started && updated === completed && completed < merged && merged - completed <= dayMs,
  "App check is stale, rerequested, or outside the exact pre-merge window");
  return { runId: run.id, suiteId: suite.id, createdAt: suite.created_at, completedAt: run.completed_at };
}

export async function fetchExactAppProof(api, pin, candidate) {
  check(sha.test(candidate.head), "invalid checked PR head");
  const commitRuns = await api("/commits/" + candidate.head + "/check-runs?filter=all&per_page=100&check_name=" +
    encodeURIComponent(pin.checkName));
  const run = uniqueRun(commitRuns, pin);
  check(positiveId(run.check_suite?.id), "App check has no authoritative suite");
  const path = "/check-suites/" + run.check_suite.id;
  const suite = await api(path);
  const suiteRuns = await api(path + "/check-runs?filter=all&per_page=100");
  return exactAppProof({ pin, candidate, commitRuns, suite, suiteRuns });
}
