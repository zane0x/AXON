import assert from "node:assert/strict";
import test from "node:test";
import {
  appPinPath, configuredAppPin, confirmedMainProtection, exactAppProof, fetchExactAppProof, fetchTrustedAppActivation, pinOnlyActivation, reviewCandidate,
} from "./app-review.mjs";
import { blockingFormalReview } from "./policy.mjs";

const head = "a".repeat(40), squash = "b".repeat(40), former = "c".repeat(40);
const repoSlug = "fixture/AXON";
const pin = { enabled: true, repositoryId: 2, appId: 9, checkName: "Independent Release Review",
  activationPr: 22, protectionRulesetId: 77, notBefore: "2026-01-01T00:00:00Z" };
const activationBinding = { commit: "d".repeat(40), mergedAt: "2026-01-01T16:00:00Z" };
const pr = { id: 101, number: 24, user: { id: 30 }, created_at: "2026-01-02T00:00:00Z", merged_at: "2026-01-02T12:00:00Z",
  head: { sha: head, ref: "release/v0.2.0-alpha.33", repo: { id: 2 } }, base: { ref: "main", repo: { id: 2 } } };
const candidate = reviewCandidate(pr, pin, squash, activationBinding);
const prRef = [{ id: pr.id, number: pr.number, head: pr.head, base: pr.base }];
const app = { id: 9, slug: "independent-review", owner: { id: 41 } };

function fixture() {
  const run = { id: 50, name: pin.checkName, head_sha: head, app, check_suite: { id: 53 }, pull_requests: prRef,
    status: "completed", conclusion: "success",
    started_at: "2026-01-02T10:01:00Z", completed_at: "2026-01-02T10:02:00Z" };
  return structuredClone({ pin, candidate,
    commitRuns: { total_count: 1, check_runs: [run] }, suiteRuns: { total_count: 1, check_runs: [structuredClone(run)] },
    suite: { id: 53, latest_check_runs_count: 1, repository: { id: 2 }, app, head_sha: head, head_branch: pr.head.ref,
      pull_requests: prRef, status: "completed", conclusion: "success", created_at: "2026-01-02T10:00:00Z",
      updated_at: "2026-01-02T10:02:00Z" } });
}

test("App pin is disabled by default and cannot be supplied by an off-repository PR", () => {
  assert.equal(configuredAppPin({ enabled: false }, 2), null);
  assert.deepEqual(configuredAppPin(pin, 2), pin);
  for (const bad of [
    { ...pin, appId: "9" }, { ...pin, checkName: "cue\n" }, { ...pin, notBefore: "not a time" },
    { enabled: false, appId: 9 }, { ...pin, repositoryId: 3 }, { ...pin, extra: "published" },
  ]) assert.throws(() => configuredAppPin(bad, 2));
  assert.throws(() => reviewCandidate({ ...pr, created_at: "2025-12-31T00:00:00Z" }, pin, squash, activationBinding));
  assert.throws(() => reviewCandidate({ ...pr, head: { ...pr.head, repo: { id: 3 } } }, pin, squash, activationBinding));
  assert.throws(() => reviewCandidate({ ...pr, head: { ...pr.head, sha: squash } }, pin, squash, activationBinding));
});

test("read-only evidence must explicitly show an active repository-owned rule with no bypass", () => {
  const branch = { name: "main", protected: true };
  const rule = { type: "pull_request", parameters: { required_approving_review_count: 1,
    dismiss_stale_reviews_on_push: true, require_last_push_approval: true } };
  const active = [{ ...rule, ruleset_id: 77, ruleset_source_type: "Repository", ruleset_source: "fixture/AXON" }];
  const ruleset = { id: 77, source_type: "Repository", source: "fixture/AXON", target: "branch",
    enforcement: "active", bypass_actors: [], rules: [rule] };
  assert.equal(confirmedMainProtection(pin, "fixture/AXON", branch, active, ruleset), true);
  assert.equal(confirmedMainProtection(pin, "fixture/AXON", { ...branch, protected: false }, active, ruleset), false);
  assert.equal(confirmedMainProtection(pin, "fixture/AXON", branch, [], ruleset), false);
  assert.equal(confirmedMainProtection(pin, "fixture/AXON", branch, active, { ...ruleset, bypass_actors: undefined }), false);
  assert.equal(confirmedMainProtection(pin, "fixture/AXON", branch, active, { ...ruleset, bypass_actors: [{ actor_id: 1 }] }), false);
  assert.equal(confirmedMainProtection(pin, "fixture/AXON", branch, active, { ...ruleset, enforcement: "evaluate" }), false);
});

test("activation is one distinct pin-only merge, and a backdated pin cannot grandfather a prior version PR", () => {
  const activation = { ...pr, number: 22, state: "closed", merged: true, merge_commit_sha: activationBinding.commit };
  const file = { filename: appPinPath, status: "modified" };
  const commit = { sha: activationBinding.commit, parents: [{ sha: former }], files: [file] };
  assert.equal(pinOnlyActivation(pin, activationBinding.commit, commit, activation, pr.number), true);
  assert.equal(pinOnlyActivation(pin, former, commit, activation, pr.number), false);
  assert.equal(pinOnlyActivation(pin, activationBinding.commit, { ...commit, files: [file, { filename: "code.js" }] }, activation, pr.number), false);
  assert.equal(pinOnlyActivation(pin, activationBinding.commit, commit, activation, activation.number), false);
  assert.throws(() => reviewCandidate(pr, pin, squash, { ...activationBinding, mergedAt: "2026-01-02T06:00:00Z" }),
    /predates/);
});

test("read-only activation adapter checks live rules and exact independent administrator review", async () => {
  const rule = { type: "pull_request", parameters: { required_approving_review_count: 1,
    dismiss_stale_reviews_on_push: true, require_last_push_approval: true } };
  const activation = { ...pr, number: 22, state: "closed", merged: true,
    merged_at: activationBinding.mergedAt, merge_commit_sha: activationBinding.commit };
  const approver = { id: 31, login: "config-reviewer" };
  const review = { user: approver, author_association: "COLLABORATOR", state: "APPROVED", commit_id: activation.head.sha,
    submitted_at: "2026-01-01T13:00:00Z" };
  const routes = {
    "/branches/main": { name: "main", protected: true },
    "/rules/branches/main": [{ ...rule, ruleset_id: 77, ruleset_source_type: "Repository", ruleset_source: repoSlug }],
    "/rulesets/77": { id: 77, source_type: "Repository", source: repoSlug, target: "branch",
      enforcement: "active", bypass_actors: [], rules: [rule] },
    ["/commits?sha=" + former + "&path=" + encodeURIComponent(appPinPath) + "&per_page=1"]: [{ sha: activationBinding.commit }],
    ["/commits/" + activationBinding.commit]: { sha: activationBinding.commit, parents: [{ sha: former }],
      files: [{ filename: appPinPath, status: "modified" }] },
    "/pulls/22": activation,
    "/pulls/22/reviews?per_page=100&page=1": [review],
    "/collaborators/config-reviewer/permission": { user: approver, permission: "admin" },
  };
  const api = async (path, options) => {
    assert.ok(Object.hasOwn(routes, path), path);
    assert.ok(!options?.method);
    return routes[path];
  };
  const ctx = { repo: repoSlug, mainSha: former, versionPrNumber: pr.number };
  assert.deepEqual(await fetchTrustedAppActivation(api, pin, ctx), activationBinding);
  routes["/collaborators/config-reviewer/permission"].permission = "write";
  await assert.rejects(fetchTrustedAppActivation(api, pin, ctx), /independent repository administrator/);
  delete routes["/rulesets/77"].bypass_actors;
  await assert.rejects(fetchTrustedAppActivation(api, pin, ctx), /cannot prove active/);
});

test("a dedicated committed GitHub suite authorizes only its exact PR head", () => {
  assert.deepEqual(exactAppProof(fixture()), { runId: 50, suiteId: 53,
    createdAt: "2026-01-02T10:00:00Z", completedAt: "2026-01-02T10:02:00Z" });
});

test("foreign issuers, base/merge SHA, stale suites, rerequests and ambiguity all fail closed", () => {
  const variations = [
    (f) => { f.commitRuns.total_count = 0; },
    (f) => { f.commitRuns.total_count = 2; f.commitRuns.check_runs.push({ ...f.commitRuns.check_runs[0], id: 51 }); },
    (f) => { f.commitRuns.check_runs[0].app.id = 10; },
    (f) => { f.commitRuns.check_runs[0].name = "Independent Release Review (spoof)"; },
    (f) => { f.suite.app.owner.id = pr.user.id; },
    (f) => { f.commitRuns.check_runs[0].app.slug = "github-actions"; },
    (f) => { f.suite.repository.id = 777; },
    (f) => { f.suite.latest_check_runs_count = 2; },
    (f) => { f.suiteRuns.check_runs[0].id = 60; },
    (f) => { f.suite.head_sha = former; },
    (f) => { f.commitRuns.check_runs[0].head_sha = squash; },
    (f) => { f.suite.pull_requests[0].head.repo.id = 21; },
    (f) => { f.suite.pull_requests[0].number = 16; },
    (f) => { f.suite.status = "queued"; f.suite.conclusion = null; },
    (f) => { f.commitRuns.check_runs[0].conclusion = "failure"; },
    (f) => { f.suiteRuns.check_runs[0].conclusion = "neutral"; },
    (f) => { f.suite.created_at = "2026-01-01T10:00:00Z"; },
    (f) => { f.suite.updated_at = "2026-01-02T10:03:00Z"; },
    (f) => { f.suite.updated_at = "2026-01-02T13:00:00Z"; f.commitRuns.check_runs[0].completed_at = f.suite.updated_at; },
    (f) => { f.candidate.mergedAt = "2026-01-04T12:00:00Z"; },
  ];
  for (const [index, change] of variations.entries()) {
    const f = fixture();
    change(f);
    assert.throws(() => exactAppProof(f), "variation " + index);
  }
});

test("issuer assertion uses three read-only REST resources and no label-only success", async () => {
  const f = fixture();
  const paths = [];
  const adapter = async (...args) => {
    assert.equal(args.length, 1);
    const [path] = args;
    paths.push(path);
    if (path === "/commits/" + head + "/check-runs?filter=all&per_page=100&check_name=Independent%20Release%20Review")
      return f.commitRuns;
    if (path === "/check-suites/53") return f.suite;
    if (path === "/check-suites/53/check-runs?filter=all&per_page=100") return f.suiteRuns;
    throw new Error("unexpected resource");
  };
  assert.equal((await fetchExactAppProof(adapter, pin, candidate)).runId, 50);
  assert.equal(paths.length, 3);
  f.suiteRuns.total_count = 2;
  await assert.rejects(fetchExactAppProof(adapter, pin, candidate));
});

test("ordinary unresolved human change requests remain blocking", () => {
  assert.equal(blockingFormalReview(pr, []), false);
  const change = { user: { id: 31 }, author_association: "COLLABORATOR", commit_id: head,
    state: "CHANGES_REQUESTED", submitted_at: "2026-01-02T10:00:00Z" };
  assert.equal(blockingFormalReview(pr, [change]), true);
  assert.equal(blockingFormalReview(pr, [change, { ...change, state: "DISMISSED" }]), false);
});
