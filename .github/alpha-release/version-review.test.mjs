import assert from "node:assert/strict";
import test from "node:test";
import { exactFacts, exactPublisherEnvironment, exactTrees, exactVersion, repo, repoId, ciId } from "./version-review.mjs";

const a = "a".repeat(40), b = "b".repeat(40), p = "c".repeat(40);
const t0 = "0".repeat(40), t1 = "1".repeat(40), tp = "2".repeat(40);
const v0 = "3".repeat(40), v1 = "4".repeat(40), childTree = "5".repeat(40);
const path = ".github/workflows/ci.yml", ref = "release/v0.2.0-alpha.33";
const pkg = (v) => Buffer.from('{\n  "name": "axon",\n  "version": "0.2.0-alpha.' + v + '"\n}\n');
const entry = (sha, mode = "100644") => ({ path: "package.json", mode, type: "blob", sha });
const tree = (sha, pkgSha) => ({ sha, truncated: false,
  tree: [entry(pkgSha), { path: ".github", mode: "040000", type: "tree", sha: childTree }] });
const blob = (sha, content) => ({ sha, size: content.length, encoding: "base64", content: content.toString("base64") });
const commit = (sha, tree, parents) => ({ sha, tree: { sha: tree }, parents: parents.map(sha => ({ sha })) });
const mainPath = "/branches/main", runPath = "/actions/runs/71";
const ciList = "/actions/workflows/" + ciId + "/runs?event=pull_request&per_page=100&head_sha=" + b +
  "&branch=" + encodeURIComponent(ref);
const jobsPath = runPath + "/attempts/2/jobs?per_page=100";

function fixture() {
  const current = { sha: a, ref: "main", repo: { id: repoId } };
  const next = { sha: b, ref, repo: { id: repoId } };
  const steps = ["Run pnpm install --frozen-lockfile || pnpm install", "Run pnpm typecheck", "Run pnpm build", "Run pnpm test"]
    .map((name, i) => ({ name, number: i + 4, status: "completed", conclusion: "success" }));
  const data = {
    "": { id: repoId, full_name: repo, default_branch: "main", private: false },
    [mainPath]: { name: "main", protected: true, commit: { sha: a } },
    ["/branches/" + encodeURIComponent(ref)]: { name: ref, commit: { sha: b } },
    "/pulls/90": { id: 90, number: 90, user: { id: 123 }, state: "open", draft: false,
      created_at: "2026-12-20T17:17:08Z", base: structuredClone(current), head: structuredClone(next) },
    [runPath]: { id: 71, workflow_id: ciId, run_number: 12, run_attempt: 2, path, event: "pull_request",
      repository: { id: repoId }, head_repository: { id: repoId }, head_branch: ref, head_sha: b,
      status: "completed", conclusion: "success", pull_requests: [{ id: 90, number: 90, base: current, head: next }] },
    ["/actions/workflows/" + ciId]: { id: ciId, path, state: "active" },
    [ciList]: { total_count: 1, workflow_runs: [{ id: 71, run_attempt: 2, run_number: 12 }] },
    [jobsPath]: { total_count: 1, jobs: [{ run_id: 71, run_attempt: 2, head_sha: b, name: "verify",
      status: "completed", conclusion: "success", steps }] },
    ["/git/commits/" + a]: commit(a, t0, [p]),
    ["/git/commits/" + b]: commit(b, t1, [a]),
    ["/git/commits/" + p]: commit(p, tp, []),
    ["/git/trees/" + t0]: tree(t0, v0), ["/git/trees/" + t1]: tree(t1, v1), ["/git/trees/" + tp]: tree(tp, v0),
    ["/git/blobs/" + v0]: blob(v0, pkg("32")), ["/git/blobs/" + v1]: blob(v1, pkg("33")),
    "/releases?per_page=100": [
      { draft: false, prerelease: true, tag_name: "v0.2.0-alpha.32", published_at: "2026-12-20T16:00:00Z" },
    ],
    "/git/ref/tags/v0.2.0-alpha.32": { ref: "refs/tags/v0.2.0-alpha.32", object: { type: "commit", sha: p } },
    "/git/ref/tags/v0.2.0-alpha.33": null, "/releases/tags/v0.2.0-alpha.33": null,
    ["/compare/" + p + "..." + a + "?per_page=1"]: { status: "ahead", base_commit: { sha: p }, merge_base_commit: { sha: p } },
  };
  return { data, api: async (key, opts) => {
    assert(Object.hasOwn(data, key), "unexpected URL: " + key);
    if (data[key] === null) assert.equal(opts?.allow404, true);
    return structuredClone(data[key]);
  } };
}
test("mechanical version receipt binds Git parent, exact PR head, tagged prior alpha and exact CI", async () => {
  const { api } = fixture();
  const r = await exactFacts(api, 90, 71, { trustedHead: a });
  assert.equal(r.base, a); assert.equal(r.head, b); assert.equal(r.prior, p);
  assert.equal(r.before, "0.2.0-alpha.32"); assert.equal(r.after, "0.2.0-alpha.33");
  assert.equal(r.attempt, 2);
});
test("tree rejects changes to workflows, lockfiles, nested entries, mode and truncation", () => {
  const base = tree(t0, v0);
  assert.deepEqual(exactTrees(base, tree(t1, v1), t0, t1), [v0, v1]);
  for (const mutate of [
    x => x.tree[1].sha = p,
    x => x.tree.push({ ...entry(v1), path: "pnpm-lock.yaml" }),
    x => x.tree[0].mode = "100755",
    x => x.tree[0].type = "symlink",
    x => x.tree[0].path = "../package.json",
    x => x.truncated = true,
    x => x.tree.push(entry(v1)),
  ]) { const head = tree(t1, v1); mutate(head); assert.throws(() => exactTrees(base, head, t0, t1)); }
});
test("exact alpha successor bytes, not semantic JSON or canonical reformat", () => {
  assert.equal(exactVersion(pkg("32"), pkg("33")).after, "0.2.0-alpha.33");
  for (const next of [
    pkg("34"), pkg("032"), pkg("32"), Buffer.from(pkg("33").toString().replace("0.2.0", "0.2.1")),
    Buffer.from(pkg("33").toString().replace("axon", "other")),
    Buffer.from(pkg("33").toString().replace(/\n/g, "\r\n")),
    Buffer.from(pkg("33").toString().trimEnd()),
    Buffer.from(pkg("33").toString().replace('"name": "axon"', '"vers\\u0069on": "old"')),
  ]) assert.throws(() => exactVersion(pkg("32"), next));
});
for (const [description, mutate] of [
  ["head branch moved", d => d["/branches/" + encodeURIComponent(ref)].commit.sha = a],
  ["draft or closed PR", d => d["/pulls/90"].state = "closed"],
  ["forked PR head", d => d["/pulls/90"].head.repo.id++],
  ["non-sole current parent", d => d["/git/commits/" + b].parents.push({ sha: p })],
  ["target tag occupied", d => d["/git/ref/tags/v0.2.0-alpha.33"] = {}],
  ["latest prerelease isn't exact predecessor", d => d["/releases?per_page=100"][0].tag_name += "-wrong"],
  ["predecessor moved outside history", d => d["/compare/" + p + "..." + a + "?per_page=1"].status = "diverged"],
  ["CI originated as push", d => d[runPath].event = "push"],
  ["CI linked stale base", d => d[runPath].pull_requests[0].base.sha = p],
  ["CI workflow spoof", d => d[runPath].workflow_id++],
  ["CI merge commit mislabeled as head", d => d[runPath].head_sha = p],
  ["CI newer run already exists", d => { d[ciList].total_count++; d[ciList].workflow_runs.unshift({ id: 72, run_attempt: 1 }); }],
  ["CI event attempt was superseded", d => d[ciList].workflow_runs[0].run_attempt++],
  ["CI failed mandatory step", d => d[jobsPath].jobs[0].steps[2].conclusion = "skipped"],
  ["public rules indicate main unprotected", d => d[mainPath].protected = false],
]) test("holds on " + description, async () => {
  const { api, data } = fixture(); mutate(data);
  await assert.rejects(exactFacts(api, 90, 71, { trustedHead: a }));
});
test("dry-run can inspect unprotected main, live mode cannot", async () => {
  const { api, data } = fixture(); data[mainPath].protected = false;
  assert.equal((await exactFacts(api, 90, 71)).head, b);
  await assert.rejects(exactFacts(api, 90, 71, { trustedHead: a }), /protected/);
  await assert.rejects(exactFacts(api, 90, 71, { trustedHead: p }), /protected/);
});

test("credential preflight verifies exact main branch and external decision policy, not just an environment name", async () => {
  const path = "/environments/axon-version-review-publisher";
  const environment = { name: "axon-version-review-publisher",
    deployment_branch_policy: { protected_branches: false, custom_branch_policies: true },
    protection_rules: [{ type: "required_reviewers", prevent_self_review: true,
      reviewers: [{ type: "User", reviewer: { id: 456 } }] }] };
  const policy = { total_count: 1, branch_policies: [{ name: "main", type: "branch" }] };
  const api = async key => key === path ? environment : policy;
  await exactPublisherEnvironment(api, 123);
  await assert.rejects(exactPublisherEnvironment(api, 456), /independent reviewer/);
  environment.can_admins_bypass = true;
  await assert.rejects(exactPublisherEnvironment(api, 123), /admin bypass/);
  environment.can_admins_bypass = false;
  policy.branch_policies[0].type = "tag";
  await assert.rejects(exactPublisherEnvironment(api, 123), /main-only/);
  policy.branch_policies[0].type = "branch";
  environment.protection_rules[0].prevent_self_review = false;
  await assert.rejects(exactPublisherEnvironment(api, 123), /independent reviewer/);
});
