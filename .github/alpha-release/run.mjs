import { execFileSync } from "node:child_process";
import { appendFileSync, readFileSync } from "node:fs";
import { downloadReceipt, matchesReceipt, qualifyingReceiptJob, testedMergeTree } from "./receipt.mjs";
import {
  exactPremergeRun, exactVersionBytes, mechanicalPath, mechanicalPin, mechanicalRules, premergeRunsPath,
  successfulPremergeJob, uniquePremergeRun,
} from "./mechanical.mjs";
import {
  approvalCandidates, check, isBootstrap, latestAllows, mergedVersionPr,
  positiveId, qualifyingVerifyJob, repoName, reviewerPermission, sha, trustedCi, validPackage, verifiedPublication, versionOnly,
} from "./policy.mjs";

const repo = process.env.GITHUB_REPOSITORY;
const token = process.env.GH_TOKEN;
check(repoName.test(repo ?? "") && token, "GitHub repository/token unavailable");
const prefix = "/repos/" + repo;
const header = {
  accept: "application/vnd.github+json",
  authorization: "Bearer " + token,
  "x-github-api-version": "2022-11-28",
};
async function api(path, { method = "GET", body, missing = false } = {}) {
  const res = await fetch("https://api.github.com" + prefix + path, {
    method, redirect: "error", signal: AbortSignal.timeout(20_000), headers: { ...header, ...(body ? { "content-type": "application/json" } : {}) },
    ...(body ? { body: JSON.stringify(body) } : {}),
  });
  if (missing && res.status === 404) return null;
  // Never echo raw headers, token, comments, exception bodies or untrusted PR text.
  check(res.ok, `GitHub ${method} request failed with HTTP ${res.status}`);
  return res.json();
}
async function pages(path) {
  const rows = [];
  const sep = path.includes("?") ? "&" : "?";
  for (let page = 1; page <= 20; page++) {
    const batch = await api(`${path}${sep}per_page=100&page=${page}`);
    check(Array.isArray(batch), "expected a paginated GitHub response");
    rows.push(...batch);
    if (batch.length < 100) return rows;
  }
  throw new Error("GitHub response exceeded pagination limit");
}
const git = (...args) => execFileSync("git", args, { encoding: "utf8" });
const pkgAt = (commit) => JSON.parse(git("show", commit + ":package.json"));
const parentsAt = (commit) => git("show", "-s", "--format=%P", commit).trim().split(/\s+/);
function filesBetween(old, current) {
  const fields = git("diff", "--name-status", "-z", "--no-renames", old, current, "--").split("\0");
  const result = [];
  for (let i = 0; i < fields.length - 1; i += 2) result.push({ status: fields[i], path: fields[i + 1] });
  return result;
}
const output = (key, value) => appendFileSync(process.env.GITHUB_OUTPUT, key + "=" + value + "\n");
const ref = (type, name) => api("/git/ref/" + type + "/" + encodeURIComponent(name), { missing: true });
const mainIs = async (commit) => {
  const current = await ref("heads", "main");
  return current?.object?.type === "commit" && current.object.sha === commit;
};
const repoIs = (metadata) => metadata.full_name?.toLowerCase() === repo.toLowerCase() &&
  metadata.default_branch === "main" && metadata.fork === false &&
  metadata.id === Number(process.env.GITHUB_REPOSITORY_ID);

async function getPackage(commit) {
  check(sha.test(commit), "invalid package commit");
  const file = await api("/contents/package.json?ref=" + commit);
  check(file?.path === "package.json" && file.type === "file" && file.encoding === "base64" &&
    Number.isSafeInteger(file.size) && file.size <= 64_000, "unexpected root package");
  return JSON.parse(Buffer.from(file.content, "base64").toString("utf8"));
}

async function oldReleaseIs(tag, version, head) {
  const releases = await pages("/releases");
  check(latestAllows(releases, tag, version), "latest published release is not the expected alpha predecessor");
  let target = (await ref("tags", tag))?.object;
  for (let depth = 0; target?.type === "tag" && depth < 4; depth++) {
    check(sha.test(target.sha), "invalid predecessor tag");
    target = (await api("/git/tags/" + target.sha)).object;
  }
  check(target?.type === "commit" && sha.test(target.sha), "predecessor release lacks a valid commit tag");
  const pkg = await getPackage(target.sha);
  check(validPackage(pkg, repo) && "v" + pkg.version === tag, "predecessor tag/package mismatch");
  check(sha.test(head), "invalid release head");
  const lineage = await api("/compare/" + target.sha + "..." + head + "?per_page=1");
  check(lineage.status === "ahead" && lineage.merge_base_commit?.sha === target.sha,
    "published predecessor is not an ancestor of the candidate");
  check(!(await ref("tags", "v" + version)) &&
    !(await api("/releases/tags/" + encodeURIComponent("v" + version), { missing: true })),
  "target tag or release already exists");
}

async function checkedRequiredSteps(run) {
  check(positiveId(run.id) && positiveId(run.run_attempt), "invalid CI attempt identity");
  const jobs = await api(`/actions/runs/${run.id}/attempts/${run.run_attempt}/jobs?per_page=100`);
  check(qualifyingVerifyJob(run, jobs), "trusted CI verify job did not successfully run all release checks");
}

async function verifyMechanical({ metadata, workflow, pr, commit, parent, files, before, pkg, reviews }) {
  const pin = mechanicalPin(JSON.parse(git("show", parent + ":" + mechanicalPath)), metadata.id);
  if (!pin) return false;
  // Defense in depth: this lane cannot be invoked for code, workflow or policy changes.
  check(versionOnly(files, before, pkg, repo), "mechanical policy accepts only one alpha package version edit");
  const mode = (rev) => /^(100644|100755) blob [a-f0-9]+\tpackage\.json\n$/.exec(
    git("ls-tree", rev, "--", "package.json"))?.[1];
  check(exactVersionBytes({
    before: execFileSync("git", ["show", parent + ":package.json"], { maxBuffer: 65_536 }),
    after: execFileSync("git", ["show", commit + ":package.json"], { maxBuffer: 65_536 }),
    beforeMode: mode(parent), afterMode: mode(commit), fromVersion: before.version, toVersion: pkg.version,
  }), "release package must be a byte-exact version-token replacement with unchanged regular mode");
  check(positiveId(pr.id) && pr.head.sha !== commit && pr.head.sha !== parent &&
    pr.merged_by?.id === pin.controllerId && Date.parse(pr.merged_at) > Date.parse(pin.notBefore),
  "mechanical policy requires an exact-head merge by the pinned controller after activation");
  const reviewPath = "/pulls/" + pr.number + "/reviews";
  const blocked = (items) => {
    const byReviewer = new Map();
    for (const r of items) {
      if (r.user?.id !== pr.user.id && r.user?.type !== "Bot" && positiveId(r.user?.id) &&
          ["OWNER", "MEMBER", "COLLABORATOR"].includes(r.author_association) &&
          ["APPROVED", "CHANGES_REQUESTED", "DISMISSED"].includes(r.state)) {
        if (r.state === "CHANGES_REQUESTED" && Date.parse(r.submitted_at) >= Date.parse(pr.merged_at)) return true;
        if (Date.parse(r.submitted_at) < Date.parse(pr.merged_at)) byReviewer.set(r.user.id, r);
      }
    }
    return [...byReviewer.values()].some(r => r.state === "CHANGES_REQUESTED");
  };
  check(!blocked(reviews), "unresolved formal changes were requested");
  const checkRules = async () => {
    const joined = await Promise.all([api("/branches/main"), api("/rules/branches/main"), api("/rulesets/" + pin.rulesetId)]);
    check(mechanicalRules(pin, repo, ...joined), "cannot match the owner-certified ruleset revision, effective PR protection and strict required CI");
  };
  await checkRules();
  const runList = () => api(premergeRunsPath(pr));
  const [premerge, landed, compare, runs] = await Promise.all([
    api("/git/commits/" + pr.head.sha), api("/git/commits/" + commit),
    api("/compare/" + parent + "..." + pr.head.sha + "?per_page=1"), runList(),
  ]);
  // A refreshed PR may have two parents. The landed squash is still one-parent, and
  // compare proves the actual squash parent is in the reviewed head's history.
  check(sha.test(premerge.tree?.sha) && landed.tree?.sha === premerge.tree.sha &&
    landed.tree.sha === git("rev-parse", commit + "^{tree}").trim() &&
    compare.status === "ahead" && compare.merge_base_commit?.sha === parent,
  "reviewed version head does not contain the exact squash parent and landed tree");
  const context = { metadata, workflow, parent, pr, pin };
  const candidate = uniquePremergeRun(runs, context);
  check(candidate, "expected one unambiguous premerge CI run for the same PR head and actual squash base");
  const run = await api("/actions/runs/" + candidate.id);
  check(run.id === candidate.id && run.run_attempt === candidate.run_attempt &&
    run.created_at === candidate.created_at && run.updated_at === candidate.updated_at &&
    exactPremergeRun(run, context), "premerge CI identity changed");
  const jobs = await api(`/actions/runs/${run.id}/attempts/${run.run_attempt}/jobs?per_page=100`);
  check(successfulPremergeJob(run, jobs, pr.merged_at, qualifyingVerifyJob),
    "exact premerge CI verify did not finish successfully before squash");
  const receiptJob = qualifyingReceiptJob(run, jobs);
  const receipt = await downloadReceipt(fetch, "https://api.github.com" + prefix + "/actions/jobs/" + receiptJob.id + "/logs", header);
  check(matchesReceipt(receipt, context, run), "isolated CI receipt does not match the exact run, PR head or squash base");
  const tested = await api("/git/commits/" + receipt.mergeSha);
  check(testedMergeTree(tested, receipt, parent, pr.head.sha, landed.tree.sha),
    "premerge CI's tested merge tree does not match the landed release tree");
  check(!blocked(await pages(reviewPath)), "formal reviewer requested changes during validation");
  await checkRules();
  const latest = uniquePremergeRun(await runList(), context);
  check(latest?.id === run.id && latest.run_attempt === run.run_attempt &&
    latest.created_at === run.created_at && latest.updated_at === run.updated_at &&
    latest.status === "completed" && latest.conclusion === "success", "premerge CI changed during validation");
  console.log(`Mechanical release proof (not agent approval): PR #${pr.number}, head ${pr.head.sha}, base ${parent}, CI ${run.id} attempt ${run.run_attempt}`);
  return true;
}

async function readVersionPr({ metadata, commit, version, bootstrap, workflow, parent, files, before, pkg }) {
  const pulls = (await pages("/commits/" + commit + "/pulls"))
    .filter((p) => p.merge_commit_sha === commit && p.base?.repo?.id === metadata.id);
  check(pulls.length === 1 && positiveId(pulls[0].number), "expected exactly one associated version PR");
  const pr = await api("/pulls/" + pulls[0].number);
  check(mergedVersionPr(pr, metadata, commit, version), "associated PR is not the merged same-repo version PR");
  if (bootstrap) check(pr.number === bootstrap.versionPr, "invalid bootstrap version PR");
  else {
    let approved = false;
    const reviews = await pages("/pulls/" + pr.number + "/reviews");
    for (const user of approvalCandidates(pr, reviews)) {
      if (user.type === "Bot") continue;
      const role = await api("/collaborators/" + encodeURIComponent(user.login) + "/permission", { missing: true });
      if (reviewerPermission(user, role)) { approved = true; break; }
    }
    if (!approved) approved = await verifyMechanical({ metadata, workflow, pr, commit, parent, files, before, pkg, reviews });
    check(approved, "version PR requires formal nonauthor approval or an expressly enabled mechanical release policy");
  }
  return pr.number;
}

async function validate() {
  const event = JSON.parse(readFileSync(process.env.GITHUB_EVENT_PATH, "utf8"));
  const trigger = event.workflow_run;
  const head = process.env.CI_HEAD;
  check(event.action === "completed" && sha.test(head ?? "") && trigger?.head_sha === head &&
    positiveId(trigger.id) && positiveId(trigger.run_attempt), "unexpected workflow-run event");
  const [metadata, workflow, run] = await Promise.all([api(""), api("/actions/workflows/ci.yml"), api("/actions/runs/" + trigger.id)]);
  check(repoIs(metadata) && event.repository?.id === metadata.id &&
    trigger.workflow_id === workflow.id && trigger.event === "push" &&
    trigger.head_branch === "main" && trigger.head_repository?.id === metadata.id &&
    trigger.status === "completed" && trigger.conclusion === "success" && run.id === trigger.id &&
    trustedCi({ run, repo: metadata, workflow, expectedSha: head, attempt: trigger.run_attempt }),
  "not a successful same-repository main push of the trusted CI workflow");
  if (!(await mainIs(head))) { console.log("Skip: CI SHA is not current main"); return; }
  await checkedRequiredSteps(run);
  check(git("rev-parse", "HEAD").trim() === head, "checkout does not match CI SHA");
  const pkg = pkgAt(head);
  if (!validPackage(pkg, repo)) { console.log("Skip: not AXON's alpha version"); return; }
  const tag = "v" + pkg.version;
  const parents = parentsAt(head);
  if (parents.length !== 1 || !sha.test(parents[0])) { console.log("Skip: not a single-parent release commit"); return; }
  const parent = parents[0];
  const before = pkgAt(parent);
  const files = filesBetween(parent, head);
  let versionCommit = head;
  let previousTag = "v" + before.version;
  let bootstrap;
  if (!versionOnly(files, before, pkg, repo)) {
    const config = JSON.parse(readFileSync(new URL("./bootstrap.json", import.meta.url), "utf8"));
    if (!isBootstrap({ config, parent, files, currentPackage: pkg, previousPackage: before })) {
      console.log("Skip: no eligible version bump or first deployment");
      return;
    }
    const historical = await api("/actions/runs/" + config.historicalCiRun);
    check(trustedCi({ run: historical, repo: metadata, workflow, expectedSha: parent }),
      "bootstrap version commit lacks its pinned successful CI");
    await checkedRequiredSteps(historical);
    const versionParents = parentsAt(parent);
    check(versionParents.length === 1 && sha.test(versionParents[0]), "bootstrap version commit needs one parent");
    const original = pkgAt(versionParents[0]);
    check(versionOnly(filesBetween(versionParents[0], parent), original, before, repo) &&
      "v" + original.version === config.previousTag, "bootstrap version commit or predecessor does not match");
    versionCommit = parent;
    previousTag = config.previousTag;
    bootstrap = config;
  }
  const pr = await readVersionPr({ metadata, commit: versionCommit, version: pkg.version, bootstrap, workflow, parent, files, before, pkg });
  const already = await api("/releases/tags/" + encodeURIComponent(tag), { missing: true });
  if (already) {
    const tagged = (await ref("tags", tag))?.object;
    check(already.tag_name === tag && already.prerelease === true && already.draft === false &&
      tagged?.type === "commit" && tagged.sha === head, "existing release does not match the eligible SHA");
    console.log("Skip: the exact eligible alpha is already published");
    return;
  }
  await oldReleaseIs(previousTag, pkg.version, head);
  const tree = git("rev-parse", head + "^{tree}").trim();
  check(sha.test(tree) && (await api("/git/commits/" + head)).tree?.sha === tree &&
    await mainIs(head), "release tree or main changed during validation");
  output("eligible", "true");
  output("head", head);
  output("tree", tree);
  output("version", pkg.version);
  output("previous", previousTag);
  output("version_pr", pr);
}

async function publish() {
  const { RELEASE_HEAD: head, RELEASE_TREE: tree, RELEASE_VERSION: version, RELEASE_PREVIOUS: previous,
    RELEASE_VERSION_PR: pr } = process.env;
  check(sha.test(head ?? "") && sha.test(tree ?? "") && positiveId(Number(pr)) && /^\d+$/.test(pr ?? ""),
    "missing validated release outputs");
  const metadata = await api("");
  check(repoIs(metadata) && await mainIs(head) && git("rev-parse", "HEAD").trim() === head &&
    git("rev-parse", head + "^{tree}").trim() === tree &&
    (await api("/git/commits/" + head)).tree?.sha === tree, "validated main SHA/tree no longer matches");
  const pkg = await getPackage(head);
  check(validPackage(pkg, repo) && pkg.version === version, "validated package version no longer matches");
  const tag = await verifiedPublication({
    head, version, previous, pr: Number(pr), repo, api, mainIs,
    tagAt: (name) => ref("tags", name),
    checkPredecessor: () => oldReleaseIs(previous, version, head),
  });
  console.log("Published and verified GitHub prerelease " + tag);
}

if (process.argv[2] === "validate") await validate();
else if (process.argv[2] === "publish") await publish();
else throw new Error("expected validate or publish");
