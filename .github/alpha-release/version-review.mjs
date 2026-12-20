import { Buffer } from "node:buffer";

export const repo = "zane0x/AXON";
export const repoId = 1339272783;
export const ciId = 448317766;
const ciPath = ".github/workflows/ci.yml";
const sha = /^[0-9a-f]{40}$/;
const alpha = /^(\d+\.\d+\.\d+-alpha\.)(0|[1-9]\d*)$/;
const id = (v) => Number.isSafeInteger(v) && v > 0;
export function need(v, reason) { if (!v) throw new Error(reason); }

function version(blob) {
  need(Buffer.isBuffer(blob) && blob.length < 100_000, "invalid package blob");
  const raw = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(blob);
  const obj = JSON.parse(raw);
  const versionKeys = [...raw.matchAll(/"(?:[^"\\]|\\.)*"/gs)].filter(token =>
    /^\s*:/.test(raw.slice(token.index + token[0].length)) && JSON.parse(token[0]) === "version");
  const matches = [...raw.matchAll(/^  "version": "([^"\r\n]+)"(,?)\r?$/gm)];
  need(versionKeys.length === 1 && matches.length === 1 && obj?.version === matches[0][1] && alpha.test(obj.version),
    "missing or ambiguous canonical alpha version");
  return { raw, value: obj.version, match: matches[0] };
}
export function exactVersion(parent, head) {
  const before = version(parent), after = version(head);
  const [, prefix, n] = before.value.match(alpha);
  const next = prefix + (BigInt(n) + 1n);
  const offset = before.match.index + '  "version": "'.length;
  need(after.value === next && Buffer.from(before.raw.slice(0, offset) + next +
    before.raw.slice(offset + before.value.length)).equals(head), "not exact version-only alpha increment");
  return { before: before.value, after: next };
}
function exactTree(owner, expected) {
  need(owner?.sha === expected && owner.truncated === false && Array.isArray(owner.tree), "invalid exact Git tree");
  const entries = new Map();
  for (const row of owner.tree) {
    need(typeof row.path === "string" && !row.path.includes("/") && !entries.has(row.path) &&
      sha.test(row.sha) && typeof row.mode === "string" && typeof row.type === "string", "ambiguous Git tree");
    entries.set(row.path, [row.sha, row.mode, row.type]);
  }
  const p = entries.get("package.json");
  need(p?.[1] === "100644" && p[2] === "blob", "package.json must be a regular Git blob");
  return entries;
}
export function exactTrees(parent, head, baseSha, headSha) {
  const before = exactTree(parent, baseSha), after = exactTree(head, headSha);
  need(before.size === after.size && [...before].every(([path, value]) =>
    path === "package.json" || JSON.stringify(after.get(path)) === JSON.stringify(value)), "non-version Git tree change");
  return [before.get("package.json")[0], after.get("package.json")[0]];
}

async function gitCommit(api, exact) {
  need(sha.test(exact), "invalid commit SHA");
  const commit = await api("/git/commits/" + exact);
  need(commit?.sha === exact && sha.test(commit?.tree?.sha) && Array.isArray(commit.parents), "invalid Git commit");
  return commit;
}
async function gitBlob(api, exact) {
  const b = await api("/git/blobs/" + exact);
  need(b?.sha === exact && b.encoding === "base64" && typeof b.content === "string" &&
    Number.isSafeInteger(b.size) && b.size >= 0 && b.size < 100_000 && b.content.length < 150_000, "invalid Git blob");
  const bytes = Buffer.from(b.content, "base64");
  need(bytes.length === b.size, "truncated Git blob");
  return bytes;
}
const branchPath = (x) => "/branches/" + encodeURIComponent(x);

export async function exactFacts(api, prNumber, runId, { trustedHead } = {}) {
  need(id(prNumber) && id(runId), "invalid PR or CI run ID");
  const [repository, main, pr, ci, ciDef] = await Promise.all([
    api(""), api(branchPath("main")), api("/pulls/" + prNumber), api("/actions/runs/" + runId),
    api("/actions/workflows/" + ciId),
  ]);
  need(repository.id === repoId && repository.full_name === repo && repository.default_branch === "main" &&
    repository.private === false && main.name === "main" && sha.test(main.commit?.sha), "unexpected repository or main ref");
  const base = main.commit.sha, head = pr.head?.sha, ref = pr.head?.ref, authorId = pr.user?.id;
  need(pr.number === prNumber && id(pr.id) && id(authorId) && pr.state === "open" && pr.draft === false &&
    pr.head?.repo?.id === repoId && sha.test(head) && /^release\/v\d+\.\d+\.\d+-alpha\.\d+$/.test(ref) &&
    pr.base?.repo?.id === repoId && pr.base?.ref === "main" && pr.base?.sha === base, "ineligible PR or stale base");
  if (trustedHead !== undefined)
    need(trustedHead === base && main.protected === true, "publisher is not on protected current main");

  const [branch, c0, c1] = await Promise.all([api(branchPath(ref)), gitCommit(api, base), gitCommit(api, head)]);
  need(branch.name === ref && branch.commit?.sha === head && c1.parents.length === 1 && c1.parents[0]?.sha === base,
    "release ref or exact sole Git parent moved");
  const [t0, t1] = await Promise.all([c0, c1].map(c => api("/git/trees/" + c.tree.sha)));
  const [b0, b1] = exactTrees(t0, t1, c0.tree.sha, c1.tree.sha);
  const v = exactVersion(...await Promise.all([b0, b1].map(x => gitBlob(api, x))));
  need(ref === "release/v" + v.after, "unexpected version branch");

  const [released, targetRef, targetRelease] = await Promise.all([
    api("/releases?per_page=100"), api("/git/ref/tags/v" + v.after, { allow404: true }),
    api("/releases/tags/v" + v.after, { allow404: true }),
  ]);
  need(Array.isArray(released) && released.length < 100 && targetRef === null && targetRelease === null,
    "release history exceeds bounded scan or target version already exists");
  const published = released.filter(r => r?.draft === false && r.prerelease === true)
    .map(r => ({ ...r, published: Date.parse(r.published_at) }));
  need(published.every(r => Number.isFinite(r.published)), "invalid prerelease time");
  published.sort((a, b) => b.published - a.published);
  need(published[0]?.tag_name === "v" + v.before &&
    (published.length === 1 || published[0].published > published[1].published),
    "latest published prerelease is not the exact version predecessor");
  const tag = await api("/git/ref/tags/v" + v.before);
  need(tag.ref === "refs/tags/v" + v.before && tag.object?.type === "commit" &&
    sha.test(tag.object?.sha), "predecessor must resolve to a direct commit tag");
  const prior = await gitCommit(api, tag.object.sha);
  const priorTree = exactTree(await api("/git/trees/" + prior.tree.sha), prior.tree.sha);
  need(version(await gitBlob(api, priorTree.get("package.json")[0])).value === v.before, "predecessor tag package differs");
  if (prior.sha !== base) {
    const comparison = await api("/compare/" + prior.sha + "..." + base + "?per_page=1");
    need(comparison.status === "ahead" && comparison.base_commit?.sha === prior.sha &&
      comparison.merge_base_commit?.sha === prior.sha, "predecessor is not an ancestor of main");
  }

  const linked = ci.pull_requests;
  need(ciDef.id === ciId && ciDef.path === ciPath && ciDef.state === "active" &&
    ci.id === runId && ci.workflow_id === ciId && ci.path === ciPath && ci.event === "pull_request" &&
    ci.repository?.id === repoId && ci.head_repository?.id === repoId &&
    ci.head_branch === ref && ci.head_sha === head && ci.status === "completed" && ci.conclusion === "success" &&
    id(ci.run_attempt) && id(ci.run_number) && Array.isArray(linked) && linked.length === 1 &&
    linked[0].id === pr.id && linked[0].number === prNumber &&
    linked[0].head?.ref === ref && linked[0].head?.sha === head && linked[0].head?.repo?.id === repoId &&
    linked[0].base?.ref === "main" && linked[0].base?.sha === base && linked[0].base?.repo?.id === repoId,
    "CI is not the successful exact PR head and base");
  const [latest, jobs] = await Promise.all([
    api("/actions/workflows/" + ciId + "/runs?event=pull_request&per_page=100&head_sha=" + head +
      "&branch=" + encodeURIComponent(ref)),
    api("/actions/runs/" + runId + "/attempts/" + ci.run_attempt + "/jobs?per_page=100"),
  ]);
  need(Number.isSafeInteger(latest.total_count) && latest.total_count > 0 && latest.total_count < 100 &&
    latest.total_count === latest.workflow_runs?.length && latest.workflow_runs[0]?.id === runId &&
    latest.workflow_runs[0]?.run_attempt === ci.run_attempt &&
    latest.workflow_runs.every(r => r.id === runId || r.run_number < ci.run_number),
    "stale or ambiguous latest CI attempt");
  const job = jobs.jobs?.[0], steps = job?.steps;
  const expected = ["Run pnpm install --frozen-lockfile || pnpm install", "Run pnpm typecheck", "Run pnpm build", "Run pnpm test"];
  const positions = expected.map(name => steps?.filter(s => s.name === name));
  need(jobs.total_count === 1 && jobs.jobs.length === 1 && job.run_id === runId && job.run_attempt === ci.run_attempt &&
    job.head_sha === head && job.name === "verify" && job.status === "completed" && job.conclusion === "success" &&
    positions.every((rows, i) => rows?.length === 1 && rows[0].status === "completed" &&
      rows[0].conclusion === "success" && id(rows[0].number) && (!i || rows[0].number > positions[i-1][0].number)),
    "missing successful exact ordered CI verify steps");
  return { prNumber, prId: pr.id, authorId, openedAt: pr.created_at, runId, attempt: ci.run_attempt,
    base, head, ref, prior: prior.sha, ...v };
}

export async function exactPublisherEnvironment(api, authorId) {
  const name = "axon-version-review-publisher", path = "/environments/" + name;
  const [environment, policies] = await Promise.all([
    api(path), api(path + "/deployment-branch-policies?per_page=100"),
  ]);
  const reviewers = environment.protection_rules?.filter(rule => rule.type === "required_reviewers");
  const reviewerPolicy = reviewers?.[0];
  need(environment.name === name && environment.deployment_branch_policy?.protected_branches === false &&
    environment.deployment_branch_policy?.custom_branch_policies === true &&
    policies.total_count === 1 && policies.branch_policies?.length === 1 &&
    policies.branch_policies[0].name === "main" && policies.branch_policies[0].type === "branch" &&
    reviewers?.length === 1 && reviewerPolicy.prevent_self_review === true &&
    reviewerPolicy.reviewers?.length > 0 && reviewerPolicy.reviewers.every(row =>
      row.type === "User" && id(row.reviewer?.id) && row.reviewer.id !== authorId),
    "publisher environment lacks an exact main-only independent reviewer policy");
  // GitHub's read DTO need not expose the admin-bypass switch. Do not
  // attest that switch here; reject it if the API explicitly says it is on.
  need(environment.can_admins_bypass !== true, "publisher environment allows admin bypass");
}
