import { appendFileSync, readFileSync } from "node:fs";
import { exactFacts, exactPublisherEnvironment, need, repo, repoId } from "./version-review.mjs";

const origin = "https://api.github.com";
function apiFor(token, write = false) {
  return async (path, { allow404 = false, missing = false, body, patch = false, installation = false, app = false } = {}) => {
    need(typeof path === "string" && (path === "" || path.startsWith("/")) &&
      (!installation || path === "/installation/repositories") &&
      (!app || /^\/apps\/[a-z0-9-]+$/.test(path)), "invalid API path");
    need(body === undefined || (write && /^\/check-runs(\/[1-9][0-9]*)?$/.test(path)), "only isolated Check writes are supported");
    const url = origin + (installation || app ? "" : "/repos/" + repo) + path;
    const response = await fetch(url, {
      method: body === undefined ? "GET" : patch ? "PATCH" : "POST",
      headers: { Accept: "application/vnd.github+json", "X-GitHub-Api-Version": "2022-11-28",
        ...(token ? { Authorization: "Bearer " + token } : {}),
        ...(body ? { "Content-Type": "application/json" } : {}) },
      body: body === undefined ? undefined : JSON.stringify(body),
      redirect: "error", signal: AbortSignal.timeout(15_000),
    });
    if ((allow404 || missing) && response.status === 404) return null;
    need(response.ok, "GitHub API response was not successful: " + response.status);
    return await response.json();
  };
}
function positive(v) {
  need(typeof v === "string" && /^[1-9]\d*$/.test(v) && Number.isSafeInteger(Number(v)), "invalid review identifier");
  return Number(v);
}
const args = process.argv.slice(2);
const mode = args[0];
const env = process.env;
const api = apiFor(mode === "dry-run" ? undefined : env.GITHUB_TOKEN);
const receipt = x => JSON.stringify(x);
const persist = (key, value) => appendFileSync(env.GITHUB_OUTPUT, key + "=" + value + "\n");
const live = mode === "preflight" || mode === "publish";
const sha = /^[0-9a-f]{40}$/;
const utc = () => new Date(Math.floor(Date.now() / 1000) * 1000).toISOString().replace(".000Z", "Z");
function prIdentity(linked, facts) {
  return Array.isArray(linked) && linked.length === 1 && linked[0]?.number === facts.prNumber &&
    linked[0]?.id === facts.prId && linked[0].head?.ref === facts.ref && linked[0].head?.sha === facts.head &&
    linked[0].head?.repo?.id === repoId && linked[0].base?.ref === "main" && linked[0].base?.repo?.id === repoId;
}
function suiteIdentity(suite, facts, pin) {
  return suite?.app?.id === pin.appId && Number.isSafeInteger(suite.app?.owner?.id) &&
    suite.app.owner.id > 0 && suite.app.owner.id !== facts.authorId && suite.app.slug !== "github-actions" &&
    suite.repository?.id === repoId && suite.head_sha === facts.head && suite.head_branch === facts.ref &&
    prIdentity(suite.pull_requests, facts) && Date.parse(suite.created_at) > Date.parse(facts.openedAt);
}
async function checks(facts, pin) {
  return await api("/commits/" + facts.head + "/check-runs?filter=all&per_page=100&check_name=" + encodeURIComponent(pin.checkName));
}
async function trustedPin(facts) {
  const gate = await import("./app-review.mjs");
  need(typeof gate.fetchTrustedAppActivation === "function", "trusted activation preflight unavailable: App Check remains off");
  const pin = gate.configuredAppPin(JSON.parse(readFileSync(new URL("./trusted-review-app.json", import.meta.url), "utf-8")), repoId);
  need(pin && Date.parse(facts.openedAt) > Date.parse(pin.notBefore), "App review not activated for this PR");
  const activation = await gate.fetchTrustedAppActivation(api, pin, {
    repo, mainSha: facts.base, versionPrNumber: facts.prNumber,
  });
  need(activation && Number.isFinite(Date.parse(activation.mergedAt)) &&
    Date.parse(facts.openedAt) > Date.parse(activation.mergedAt), "version PR must postdate trusted App activation");
  return pin;
}
async function main() {
  need(["dry-run", "validate", "preflight", "publish"].includes(mode), "unknown version review mode");
  // The command line dry run is standalone and structurally cannot call a publisher.
  if (mode === "dry-run" && args.length === 3) {
    console.log(receipt(await exactFacts(api, positive(args[1]), positive(args[2]))));
    return;
  }
  need(env.GITHUB_REPOSITORY === repo && env.GITHUB_REF === "refs/heads/main" && sha.test(env.GITHUB_SHA) &&
    env.GITHUB_WORKFLOW_SHA === env.GITHUB_SHA, "must run checked-out workflow SHA on AXON main");
  const event = JSON.parse(readFileSync(env.GITHUB_EVENT_PATH, "utf-8"));
  const manual = mode === "dry-run";
  need(env.GITHUB_EVENT_NAME === (manual ? "workflow_dispatch" : "workflow_run"), "unexpected review event");
  const upstream = event.workflow_run, linked = upstream?.pull_requests;
  if (!manual) {
    need(event.action === "completed" && upstream?.event === "pull_request" && upstream?.conclusion === "success" &&
      upstream.workflow_id === 448317766 && linked?.length === 1, "event is not an eligible completed CI run");
  }
  const prNumber = positive(String(manual ? event.inputs?.pr : linked[0]?.number));
  const ciRunId = positive(String(manual ? event.inputs?.ci_run : upstream?.id));
  const getFacts = () => exactFacts(api, prNumber, ciRunId, live ? { trustedHead: env.GITHUB_SHA } : {});
  const facts = await getFacts();
  if (!manual)
    need(upstream.head_sha === facts.head && upstream.run_attempt === facts.attempt, "CI event was superseded");
  if (!live) {
    console.log(receipt(facts));
    if (!manual) persist("candidate", receipt(facts));
    return;
  }
  need(env.ENABLE_AXON_VERSION_CHECK === "true" && receipt(facts) === env.VALIDATED_CANDIDATE,
    "publisher is disabled or no matching independent validation receipt");
  const pin = await trustedPin(facts);
  await exactPublisherEnvironment(api, facts.authorId);
  // Serialized workflow plus no-create on any extant same-name run; after an
  // ambiguous response only reconcile by inspection, never blindly retry a POST.
  const existing = await checks(facts, pin);
  need(existing.total_count === 0 && existing.check_runs?.length === 0, "existing same-name Check, no writes made");
  if (mode === "preflight") {
    persist("app_id", pin.appId);
    return;
  }
  need(String(pin.appId) === env.VALIDATED_APP_ID && env.AXON_CHECK_TOKEN, "installation token is absent or App pin changed");
  const appApi = apiFor(env.AXON_CHECK_TOKEN, true);
  const app = await appApi("/apps/" + (env.AXON_CHECK_APP_SLUG ?? ""), { app: true });
  need(app?.id === pin.appId && Number.isSafeInteger(app.owner?.id) && app.owner.id > 0 &&
    app.owner.id !== facts.authorId && app.slug === env.AXON_CHECK_APP_SLUG && app.slug !== "github-actions" &&
    app.permissions?.checks === "write" && app.permissions.metadata === "read" &&
    Object.entries(app.permissions).every(([key, value]) => key === "checks" ||
      (["metadata", "contents", "pull_requests"].includes(key) && value === "read")),
    "installation is not the pinned non-author App");
  const install = await appApi("/installation/repositories", { installation: true });
  need(install.total_count === 1 && install.repositories?.[0]?.id === repoId, "installation token is not scoped to AXON");

  const run = await appApi("/check-runs", { body: {
    name: pin.checkName, head_sha: facts.head, status: "in_progress",
    external_id: "axon-version-review:" + facts.prId + ":" + facts.head,
    started_at: utc(),
    output: { title: "AXON version-only policy check", summary: "Deterministic alpha version policy validation; not a code review." },
  } });
  need(run.app?.id === pin.appId && run.head_sha === facts.head, "Check created under unexpected App or head");
  const suiteId = positive(String(run.check_suite?.id)), checkId = positive(String(run.id));
  const suitePath = "/check-suites/" + suiteId;
  const suite = await api(suitePath);
  need(suiteIdentity(suite, facts, pin) && suite.latest_check_runs_count === 1 && prIdentity(run.pull_requests, facts), "GitHub did not associate a dedicated exact PR suite");
  // Give GitHub's seconds-granularity clock a strictly later completion time.
  const startedAt = Date.parse(run.started_at);
  need(Number.isFinite(startedAt) && startedAt >= Date.parse(suite.created_at), "Check start predates suite");
  await new Promise(resolve => setTimeout(resolve, 1100));
  need(receipt(await getFacts()) === receipt(facts) && (await trustedPin(facts)).appId === pin.appId &&
    Date.parse(utc()) > startedAt, "authority changed before completing Check");
  await exactPublisherEnvironment(api, facts.authorId);
  const completedAt = utc();
  await appApi("/check-runs/" + checkId, { patch: true, body: {
    status: "completed", conclusion: "success", completed_at: completedAt,
    output: { title: "AXON version-only policy passed",
      summary: "Exact alpha version-only bytes, predecessor and current CI validated for " + facts.head + ". Not a code review." },
  } });
  // GitHub field linkage is checked again independently by the release gate
  // against the actual eventual merge time. Never invent a merge time here.
  const [actualSuite, actualRun] = await Promise.all([api(suitePath), api("/check-runs/" + checkId)]);
  need(suiteIdentity(actualSuite, facts, pin) && actualSuite.latest_check_runs_count === 1 &&
    actualSuite.status === "completed" && actualSuite.conclusion === "success" &&
    Date.parse(actualSuite.updated_at) === Date.parse(completedAt) &&
    prIdentity(actualRun.pull_requests, facts) && actualRun.app?.id === pin.appId &&
    actualRun.status === "completed" && actualRun.conclusion === "success" &&
    Date.parse(actualRun.completed_at) === Date.parse(completedAt), "GitHub Check proof is incomplete; release gate remains closed");
  console.log("Published exact version-only policy Check for " + facts.head);
}
main().catch(error => { console.error(error.message); process.exitCode = 1; });
