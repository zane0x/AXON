import assert from "node:assert/strict";
import test from "node:test";
import {
  approvalCandidates, ciPath, isBootstrap, latestAllows, mergedVersionPr, nextAlpha,
  qualifyingVerifyJob, releaseWorkflow, reviewerPermission, trustedCi, validPackage, verifiedPublication, versionOnly,
} from "./policy.mjs";

const H = "a".repeat(40), P = "b".repeat(40), OTHER = "c".repeat(40);
const repo = { id: 4, default_branch: "main", fork: false };
const repoSlug = "fixture/AXON";
const workflow = { id: 5, name: "CI", path: ciPath, state: "active" };
const run = { id: 6, workflow_id: 5, name: "CI", path: ciPath, event: "push", head_branch: "main",
  head_sha: H, status: "completed", conclusion: "success", repository: { id: 4 }, head_repository: { id: 4 }, run_attempt: 1 };
const goodPkg = (version) => ({ name: "axon", version, repository: { url: "git+https://github.com/fixture/AXON.git" } });
const oldPkg = goodPkg("0.2.0-alpha.31");
const newPkg = goodPkg("0.2.0-alpha.32");
const oldRelease = { tag_name: "v" + oldPkg.version, prerelease: true, draft: false, published_at: "2026-01-01T00:00:00Z" };

test("trusted CI requires its registered identity and the exact same-repo main push", () => {
  const criteria = { run, repo, workflow, expectedSha: H, attempt: 1 };
  assert.equal(trustedCi(criteria), true);
  for (const override of [
    { event: "pull_request" }, { event: "workflow_dispatch" }, { head_branch: "release/next" }, { head_sha: P },
    { status: "in_progress" }, { conclusion: "failure" }, { head_repository: { id: 7 } }, { repository: { id: 7 } },
    { workflow_id: 7 }, { path: ".github/workflows/impostor.yml" }, { name: "Other CI" }, { run_attempt: 2 },
    { head_sha: H + "\n" },
  ]) assert.equal(trustedCi({ ...criteria, run: { ...run, ...override } }), false, JSON.stringify(override));
  assert.equal(trustedCi({ ...criteria, repo: { ...repo, fork: true } }), false);
  assert.equal(trustedCi({ ...criteria, repo: { ...repo, default_branch: "default" } }), false);
  assert.equal(trustedCi({ ...criteria, workflow: { ...workflow, state: "disabled_manually" } }), false);
});

test("a passing workflow alone is insufficient without the exact successful verify job and checks", () => {
  const job = { id: 11, name: "verify", run_id: run.id, run_attempt: run.run_attempt, workflow_name: "CI",
    head_branch: "main", head_sha: H, status: "completed", conclusion: "success",
    steps: ["Run pnpm install --frozen-lockfile || pnpm install", "Run pnpm typecheck", "Run pnpm build", "Run pnpm test"]
      .map((name, index) => ({ name, number: index + 1, status: "completed", conclusion: "success" })),
  };
  const response = { total_count: 1, jobs: [job] };
  assert.equal(qualifyingVerifyJob(run, response), true);
  for (const bad of [
    { ...job, head_sha: P }, { ...job, run_attempt: 2 },
    { ...job, steps: job.steps.slice(0, 3) },
    { ...job, steps: [...job.steps.slice(0, 3), { ...job.steps[3], conclusion: "skipped" }] },
    { ...job, steps: [...job.steps].reverse().map((step, index) => ({ ...step, number: index + 1 })) },
  ]) assert.equal(qualifyingVerifyJob(run, { ...response, jobs: [bad] }), false);
  assert.equal(qualifyingVerifyJob(run, { total_count: 2, jobs: [job] }), false);
});

test("release version must be a package-only, same-channel incremental alpha", () => {
  const files = [{ status: "M", path: "package.json" }];
  assert.equal(versionOnly(files, oldPkg, newPkg, repoSlug), true);
  assert.equal(versionOnly(files, oldPkg, { ...newPkg, dependencies: {} }, repoSlug), false);
  assert.equal(versionOnly([...files, { status: "A", path: "payload" }], oldPkg, newPkg, repoSlug), false);
  assert.equal(versionOnly(files, oldPkg, goodPkg("0.3.0-alpha.0"), repoSlug), false);
  assert.equal(validPackage(newPkg, "copied/AXON"), false);
  assert.equal(validPackage(goodPkg(newPkg.version + "\n"), repoSlug), false);
  assert.equal(nextAlpha("v0.2.0-alpha.31", "0.2.0"), false);
  assert.equal(nextAlpha("v0.2.0-alpha.31", "0.2.0-alpha.33"), false);
  assert.equal(latestAllows([oldRelease], oldRelease.tag_name, newPkg.version), true);
  assert.equal(latestAllows([oldRelease, { ...oldRelease, tag_name: "v" + newPkg.version, draft: true }], oldRelease.tag_name, newPkg.version), false);
  assert.equal(latestAllows([oldRelease, { ...oldRelease, tag_name: "v0.2.0" }], oldRelease.tag_name, newPkg.version), false);
  assert.equal(latestAllows([oldRelease, { ...oldRelease, tag_name: "v0.2.0", prerelease: false,
    published_at: "2026-01-02T00:00:00Z" }], oldRelease.tag_name, newPkg.version), false);
});

test("bootstrap is only the immediate first workflow deployment; it cannot carry runtime code", () => {
  const base = {
    config: { versionCommit: P, versionPr: 8, historicalCiRun: 9, previousTag: oldRelease.tag_name }, parent: P,
    currentPackage: newPkg, previousPackage: newPkg,
    files: [releaseWorkflow, ".github/alpha-release/bootstrap.json", ".github/alpha-release/policy.mjs",
      ".github/alpha-release/policy.test.mjs", ".github/alpha-release/run.mjs", "docs/alpha-releases.md"]
      .map((path) => ({ status: "A", path })),
  };
  assert.equal(isBootstrap(base), true);
  assert.equal(isBootstrap({ ...base, parent: OTHER }), false);
  assert.equal(isBootstrap({ ...base, currentPackage: goodPkg("0.2.0-alpha.33") }), false);
  assert.equal(isBootstrap({ ...base, previousPackage: oldPkg }), false);
  assert.equal(isBootstrap({ ...base, files: [...base.files, { status: "M", path: "src/sdk/index.ts" }] }), false);
  assert.equal(isBootstrap({ ...base, files: [{ status: "M", path: releaseWorkflow }, ...base.files.slice(1)] }), false);
});

const mergePr = { number: 10, state: "closed", merged: true, merged_at: "2026-01-02T00:00:00Z", merge_commit_sha: H,
  base: { ref: "main", repo: { id: 4 } }, head: { ref: "release/v" + newPkg.version, repo: { id: 4 }, sha: P },
  user: { id: 26 },
};
const approval = { user: { id: 27, login: "reviewer" }, state: "APPROVED", commit_id: P,
  author_association: "COLLABORATOR", submitted_at: "2026-01-01T12:00:00Z" };

test("normal publication requires merged version PR and formal independent exact-head approval", () => {
  assert.equal(mergedVersionPr(mergePr, repo, H, newPkg.version), true);
  assert.equal(mergedVersionPr({ ...mergePr, merged: false }, repo, H, newPkg.version), false);
  assert.equal(mergedVersionPr({ ...mergePr, head: { ...mergePr.head, repo: { id: 9 } } }, repo, H, newPkg.version), false);
  assert.deepEqual(approvalCandidates(mergePr, [approval]), [approval.user]);
  for (const bad of [
    { ...approval, commit_id: OTHER }, { ...approval, user: { id: mergePr.user.id } },
    { ...approval, author_association: "CONTRIBUTOR" }, { ...approval, submitted_at: "2026-01-03T00:00:00Z" },
  ]) assert.deepEqual(approvalCandidates(mergePr, [bad]), []);
  assert.deepEqual(approvalCandidates(mergePr, []), []);
  assert.deepEqual(approvalCandidates(mergePr, [approval, { ...approval, state: "DISMISSED" }]), []);
  assert.deepEqual(approvalCandidates(mergePr, [approval, { ...approval, state: "CHANGES_REQUESTED" }]), []);
  assert.equal(reviewerPermission(approval.user, { user: approval.user, permission: "write" }), true);
  assert.equal(reviewerPermission(approval.user, { user: approval.user, permission: "read" }), false);
  assert.equal(reviewerPermission(approval.user, { user: { ...approval.user, id: 88 }, permission: "admin" }), false);
});

function fakeWriter({ tagged, occupied, firstMain = true, movedAfterTag = false, tagRace = false,
  wrongTagAfterCreation = false, wrongTagAfterRelease = false, wrongPublishedType = false,
  wrongPublishedId = false } = {}) {
  let tagObject = tagged ? { object: { type: "commit", sha: tagged } } : null;
  let release = occupied ? { id: 98 } : null;
  let mainChecks = 0;
  const writes = [];
  return { writes, input: {
    head: H, version: newPkg.version, previous: oldRelease.tag_name, pr: 10, repo: repoSlug,
    tagAt: async () => tagObject,
    mainIs: async () => ++mainChecks === 1 ? firstMain : !movedAfterTag,
    checkPredecessor: async () => {},
    api: async (path, options = {}) => {
      if (options.method === "POST") writes.push([path, options.body]);
      if (path === "/git/refs") {
        if (tagRace) throw new Error("tag already exists");
        tagObject = { object: { type: "commit", sha: wrongTagAfterCreation ? P : options.body.sha } };
        return tagObject;
      }
      if (path === "/releases") {
        release = { id: wrongPublishedId ? 91 : 90, tag_name: options.body.tag_name, prerelease: !wrongPublishedType, draft: false,
          tarball_url: "https://example.invalid/source.tar.gz", zipball_url: "https://example.invalid/source.zip" };
        if (wrongTagAfterRelease) tagObject = { object: { type: "commit", sha: P } };
        return { ...release, id: 90 };
      }
      assert.equal(path, "/releases/tags/v0.2.0-alpha.32");
      return release;
    },
  } };
}

test("writer creates only the validated immutable tag and a non-latest GitHub prerelease", async () => {
  const { writes, input } = fakeWriter();
  assert.equal(await verifiedPublication(input), "v0.2.0-alpha.32");
  assert.deepEqual(writes[0], ["/git/refs", { ref: "refs/tags/v0.2.0-alpha.32", sha: H }]);
  assert.equal(writes[1][0], "/releases");
  const { body, ...metadata } = writes[1][1];
  assert.deepEqual(metadata, { tag_name: "v0.2.0-alpha.32", target_commitish: H, name: "AXON v0.2.0-alpha.32",
    draft: false, prerelease: true, make_latest: "false" });
  assert.match(body, /pnpm install --frozen-lockfile/);
  assert.equal(writes.length, 2);
});

test("writer fails closed on occupancy, stale main, atomic claim race or failed postchecks", async () => {
  for (const options of [{ tagged: P }, { tagged: H }, { occupied: true }, { firstMain: false }]) {
    const { writes, input } = fakeWriter(options);
    await assert.rejects(verifiedPublication(input));
    assert.deepEqual(writes, []);
  }
  for (const options of [{ tagRace: true }, { movedAfterTag: true }, { wrongTagAfterCreation: true }]) {
    const { writes, input } = fakeWriter(options);
    await assert.rejects(verifiedPublication(input));
    assert.deepEqual(writes.map(([path]) => path), ["/git/refs"]);
  }
  for (const options of [{ wrongPublishedType: true }, { wrongPublishedId: true }, { wrongTagAfterRelease: true }]) {
    const { writes, input } = fakeWriter(options);
    await assert.rejects(verifiedPublication(input), /failed verification/);
    assert.deepEqual(writes.map(([path]) => path), ["/git/refs", "/releases"]);
  }
});
