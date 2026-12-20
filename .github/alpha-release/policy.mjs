import { isDeepStrictEqual } from "node:util";

export const sha = /^[a-f0-9]{40}(?![\s\S])/;
export const repoName = /^[a-z0-9_.-]+\/[a-z0-9_.-]+(?![\s\S])/i;
export const ciPath = ".github/workflows/ci.yml";
export const releaseWorkflow = ".github/workflows/alpha-release.yml";
const bootstrapFiles = new Set([
  releaseWorkflow,
  ".github/alpha-release/bootstrap.json",
  ".github/alpha-release/policy.mjs",
  ".github/alpha-release/policy.test.mjs",
  ".github/alpha-release/run.mjs",
  "docs/alpha-releases.md",
]);

const alpha = /^(0|[1-9]\d{0,5})\.(0|[1-9]\d{0,5})\.(0|[1-9]\d{0,5})-alpha\.(0|[1-9]\d{0,8})(?![\s\S])/;
export const positiveId = (value) => Number.isSafeInteger(value) && value > 0;
export const check = (condition, message) => { if (!condition) throw new Error(message); };

export function repoFromPackage(pkg) {
  const raw = pkg?.repository?.url;
  const match = typeof raw === "string" && /^(?:git\+)?https:\/\/github\.com\/([a-z0-9_.-]+\/[a-z0-9_.-]+?)(?:\.git)?\/?(?![\s\S])/i.exec(raw);
  return match ? match[1].toLowerCase() : undefined;
}

export function validPackage(pkg, repo) {
  return pkg?.name === "axon" && repoFromPackage(pkg) === repo.toLowerCase() &&
    typeof pkg.version === "string" && alpha.test(pkg.version);
}

export function nextAlpha(previousTag, candidateVersion) {
  if (typeof previousTag !== "string" || !previousTag.startsWith("v") || typeof candidateVersion !== "string") return false;
  const before = alpha.exec(previousTag.slice(1));
  const after = alpha.exec(candidateVersion);
  return !!before && !!after && before.slice(1, 4).join(".") === after.slice(1, 4).join(".") &&
    Number(after[4]) === Number(before[4]) + 1;
}

export function trustedCi({ run, repo, workflow, expectedSha, attempt }) {
  return sha.test(expectedSha) && repo?.default_branch === "main" && repo.fork === false && positiveId(repo.id) &&
    workflow?.name === "CI" && workflow.path === ciPath && workflow.state === "active" && positiveId(workflow.id) &&
    positiveId(run?.id) && positiveId(run.run_attempt) && (attempt === undefined || run.run_attempt === attempt) &&
    run.workflow_id === workflow.id && run.name === "CI" &&
    (run.path === ciPath || run.path === ciPath + "@refs/heads/main") &&
    run.repository?.id === repo.id && run.head_repository?.id === repo.id &&
    run.event === "push" && run.head_branch === "main" && run.head_sha === expectedSha &&
    run.status === "completed" && run.conclusion === "success";
}

const requiredSteps = [
  "Run pnpm install --frozen-lockfile || pnpm install",
  "Run pnpm typecheck",
  "Run pnpm build",
  "Run pnpm test",
];

export function qualifyingVerifyJob(run, response) {
  const jobs = response?.jobs;
  if (!Array.isArray(jobs) || response.total_count !== jobs.length) return false;
  const matches = jobs.filter((job) => job.name === "verify");
  if (matches.length !== 1) return false;
  const job = matches[0];
  if (!positiveId(job.id) || job.run_id !== run.id || job.run_attempt !== run.run_attempt ||
      job.head_sha !== run.head_sha || job.head_branch !== "main" || job.workflow_name !== "CI" ||
      job.status !== "completed" || job.conclusion !== "success" || !Array.isArray(job.steps)) return false;
  let lastStep = 0;
  for (const name of requiredSteps) {
    const steps = job.steps.filter((step) => step.name === name);
    if (steps.length !== 1 || !positiveId(steps[0].number) || steps[0].number <= lastStep ||
        steps[0].status !== "completed" || steps[0].conclusion !== "success") return false;
    lastStep = steps[0].number;
  }
  return true;
}

export function versionOnly(files, before, after, repo) {
  if (files.length !== 1 || files[0].status !== "M" || files[0].path !== "package.json" ||
      !validPackage(before, repo) || !validPackage(after, repo) || before.version === after.version) return false;
  const { version: oldVersion, ...oldFields } = before;
  const { version: newVersion, ...newFields } = after;
  return nextAlpha("v" + oldVersion, newVersion) && isDeepStrictEqual(oldFields, newFields);
}

export function isBootstrap({ config, parent, files, currentPackage, previousPackage }) {
  return config?.versionCommit === parent && sha.test(parent) && positiveId(config.versionPr) &&
    positiveId(config.historicalCiRun) && nextAlpha(config.previousTag, currentPackage?.version) &&
    files.some((file) => file.path === releaseWorkflow) &&
    files.some((file) => file.path === ".github/alpha-release/bootstrap.json") &&
    files.length === bootstrapFiles.size && new Set(files.map(({path}) => path)).size === bootstrapFiles.size && files.every((file) => file.status === "A" && bootstrapFiles.has(file.path)) &&
    isDeepStrictEqual(currentPackage, previousPackage);
}

export function mergedVersionPr(pr, repo, versionCommit, version) {
  return positiveId(pr?.number) && pr.state === "closed" && pr.merged === true && Number.isFinite(Date.parse(pr.merged_at)) &&
    pr.merge_commit_sha === versionCommit && pr.base?.ref === "main" && pr.base.repo?.id === repo.id &&
    pr.head?.repo?.id === repo.id && pr.head.ref === "release/v" + version &&
    sha.test(pr.head.sha) && positiveId(pr.user?.id);
}

function decisiveReviews(pr, reviews) {
  // GitHub returns reviews chronologically. Only the last decisive review per
  // reviewer counts; a later comment alone is not a withdrawal.
  const decisive = new Map();
  for (const review of reviews) {
    if (positiveId(review?.user?.id) && review.user.id !== pr.user.id &&
      ["OWNER", "MEMBER", "COLLABORATOR"].includes(review.author_association) &&
      ["APPROVED", "CHANGES_REQUESTED", "DISMISSED"].includes(review.state) &&
      Number.isFinite(Date.parse(review.submitted_at)) && Date.parse(review.submitted_at) <= Date.parse(pr.merged_at)) {
      decisive.set(review.user.id, review);
    }
  }
  return [...decisive.values()];
}

export function blockingFormalReview(pr, reviews) {
  return decisiveReviews(pr, reviews).some((review) => review.state === "CHANGES_REQUESTED");
}

export function approvalCandidates(pr, reviews) {
  const decisions = decisiveReviews(pr, reviews);
  if (decisions.some((review) => review.state === "CHANGES_REQUESTED")) return [];
  return decisions.filter((review) => review.state === "APPROVED" && review.commit_id === pr.head.sha).map((review) => review.user);
}

export function reviewerPermission(user, resolved) {
  return /^[a-z0-9](?:[a-z0-9-]{0,38})$/i.test(user?.login ?? "") && user?.id === resolved?.user?.id &&
    typeof resolved?.user?.login === "string" && resolved.user.login.toLowerCase() === user.login.toLowerCase() &&
    ["admin", "write", "maintain"].includes(resolved?.permission);
}

export async function verifiedPublication({ head, version, previous, pr, repo, api, mainIs, tagAt, checkPredecessor }) {
  check(sha.test(head) && repoName.test(repo) && positiveId(pr) && nextAlpha(previous, version),
    "invalid validated publication fields");
  const tag = "v" + version;
  const releasePath = "/releases/tags/" + encodeURIComponent(tag);
  await checkPredecessor();
  check(!(await tagAt(tag)) && !(await api(releasePath, { missing: true })) && await mainIs(head),
    "main advanced or the target is already occupied");

  // Claim the name atomically. Never attach a release to a pre-existing tag.
  try {
    await api("/git/refs", { method: "POST", body: { ref: "refs/tags/" + tag, sha: head } });
  } catch (error) {
    throw new Error("Tag creation could not be confirmed; inspect the exact tag before retrying. No release was attempted. " + error.message);
  }
  const tagIsCurrent = async () => {
    const current = (await tagAt(tag))?.object;
    return current?.type === "commit" && current.sha === head;
  };
  try {
    check(await tagIsCurrent() && await mainIs(head), "main or newly created tag changed before publication");
    const url = "https://github.com/" + repo;
    const release = await api("/releases", {
      method: "POST",
      body: {
        tag_name: tag, target_commitish: head, name: "AXON " + tag,
        draft: false, prerelease: true, make_latest: "false",
        body: `Source prerelease from the CI-verified main commit \`${head}\`. Version: #${pr}.\n\nUse GitHub’s source archive, Node 22 and pnpm 10. Run \`pnpm install --frozen-lockfile\`, \`pnpm build\` and \`pnpm pack\` to build a local tarball. No package registry publication.\n\n**Full Changelog:** ${url}/compare/${previous}...${tag}`,
      },
    });
    const published = await api(releasePath);
    check(positiveId(release.id) && published.id === release.id && published.tag_name === tag &&
      published.prerelease === true && published.draft === false && published.tarball_url && published.zipball_url &&
      await tagIsCurrent(), "published prerelease, source archives or tag failed verification");
    return tag;
  } catch (error) {
    // Do not delete, force-update or adopt a tag after any uncertain result.
    throw new Error("Tag creation succeeded; inspect the exact tag and release before retrying. " + error.message);
  }
}

export function newestPublished(releases) {
  const rows = releases.filter((r) => r.draft === false && Number.isFinite(Date.parse(r.published_at)))
    .sort((a, b) => Date.parse(b.published_at) - Date.parse(a.published_at));
  // Ambiguity is safer to resolve explicitly than to choose an arbitrary predecessor.
  if (rows.length > 1 && Date.parse(rows[0].published_at) === Date.parse(rows[1].published_at)) return undefined;
  return rows[0];
}

export function latestAllows(releases, previousTag, version) {
  const latest = newestPublished(releases);
  return !!latest && latest.prerelease === true && latest.tag_name === previousTag &&
    !releases.some((r) => r.tag_name === "v" + version) && nextAlpha(previousTag, version);
}
