import { createHash } from "node:crypto";
import { check, nextAlpha, positiveId, sha } from "./policy.mjs";

export const mechanicalPath = ".github/alpha-release/mechanical.json";
const time = value => typeof value === "string" && /^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d{1,3})?Z(?![\s\S])/.test(value)
  ? Date.parse(value) : NaN;

export function mechanicalPin(pin, repoId) {
  if (pin?.enabled === false && Object.keys(pin).length === 1) return null;
  check(pin?.enabled === true && Object.keys(pin).sort().join(",") ===
      "controllerId,enabled,notBefore,ownerVerifiedNoBypass,repositoryId,rulesetId,rulesetRulesSha256,rulesetUpdatedAt" &&
    positiveId(repoId) && pin.repositoryId === repoId && positiveId(pin.rulesetId) && pin.ownerVerifiedNoBypass === true && positiveId(pin.controllerId) &&
    Number.isFinite(time(pin.notBefore)) && Number.isFinite(time(pin.rulesetUpdatedAt)) &&
    time(pin.rulesetUpdatedAt) <= time(pin.notBefore) &&
    typeof pin.rulesetRulesSha256 === "string" && /^[a-f0-9]{64}(?![\s\S])/.test(pin.rulesetRulesSha256),
  "invalid mechanical release policy pin");
  return pin;
}

/** JSON.parse validates syntax; this scanner locates the literal and counts all root-level version keys,
 * including escaped/duplicate keys which JSON.parse alone would normalize or overwrite. */
function versionToken(text) {
  const token = /"(?:[^"\\]|\\[\s\S])*"|[{}\[\]]/g;
  const result = [];
  let nesting = 0;
  for (const m of text.matchAll(token)) {
    const raw = m[0];
    if (raw === "{" || raw === "[") ++nesting;
    else if (raw === "}" || raw === "]") --nesting;
    else if (nesting === 1 && JSON.parse(raw) === "version") {
      const after = text.slice(m.index + raw.length);
      if (/^\s*:/.test(after)) {
        const value = /^\s*:\s*("(?:[^"\\]|\\[\s\S])*")/.exec(after);
        if (!value || raw !== '"version"') return null;
        const offset = m.index + raw.length + value[0].length - value[1].length;
        result.push({ offset, raw: value[1] });
      }
    }
  }
  return result.length === 1 ? result[0] : null;
}

export function exactVersionBytes({ before, after, beforeMode, afterMode, fromVersion, toVersion }) {
  if (!Buffer.isBuffer(before) || !Buffer.isBuffer(after) || before.length > 64_000 || after.length > 64_000 ||
      beforeMode !== afterMode || !["100644", "100755"].includes(beforeMode) ||
      !nextAlpha("v" + fromVersion, toVersion)) return false;
  try {
    const decoder = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });
    const b = decoder.decode(before), a = decoder.decode(after);
    const bJson = JSON.parse(b), aJson = JSON.parse(a);
    if (!bJson || !aJson || Array.isArray(bJson) || Array.isArray(aJson) ||
        bJson.version !== fromVersion || aJson.version !== toVersion) return false;
    const old = versionToken(b), next = versionToken(a);
    return old !== null && next !== null && old.offset === next.offset &&
      old.raw === JSON.stringify(fromVersion) && next.raw === JSON.stringify(toVersion) &&
      Buffer.from(b.slice(0, old.offset) + next.raw + b.slice(old.offset + old.raw.length), "utf8").equals(after);
  } catch {
    return false;
  }
}

function scopeRules(repo, id, effective) {
  return effective.filter(rule => rule.ruleset_id === id && rule.ruleset_source_type === "Repository" &&
    typeof rule.ruleset_source === "string" && rule.ruleset_source.toLowerCase() === repo.toLowerCase());
}

function canonical(value) {
  if (Array.isArray(value)) return "[" + value.map(canonical).join(",") + "]";
  if (value && typeof value === "object") {
    return "{" + Object.keys(value).sort().map(key => JSON.stringify(key) + ":" + canonical(value[key])).join(",") + "}";
  }
  return JSON.stringify(value);
}

/** Digest only the read-visible controls. Never infer hidden administrative fields from the fingerprint. */
export function visibleRulesFingerprint(repo, id, effective, ruleset) {
  if (!positiveId(id) || ruleset?.id !== id || !Array.isArray(effective) || !Array.isArray(ruleset.rules) ||
      !ruleset.conditions || typeof ruleset.conditions !== "object" || Array.isArray(ruleset.conditions)) return null;
  const rules = scopeRules(repo, id, effective);
  if (rules.length === 0) return null;
  return createHash("sha256").update(canonical({
    conditions: ruleset.conditions,
    resolved: rules.map(canonical).sort(),
    rules: ruleset.rules.map(canonical).sort(),
  })).digest("hex");
}

export function mechanicalRules(pin, repo, branch, effective, ruleset) {
  const isRepo = value => typeof value === "string" && value.toLowerCase() === repo.toLowerCase();
  const recent = rule => rule.type === "required_status_checks" &&
    rule.parameters?.strict_required_status_checks_policy === true &&
    rule.parameters?.do_not_enforce_on_create === false &&
    Array.isArray(rule.parameters?.required_status_checks) &&
    rule.parameters.required_status_checks.some(c => c.context === "verify" && c.integration_id === 15368);
  const pullRequest = rule => rule.type === "pull_request" &&
    Array.isArray(rule.parameters?.allowed_merge_methods) && rule.parameters.allowed_merge_methods.includes("squash");
  if (branch?.name !== "main" || branch.protected !== true ||
      ruleset?.id !== pin.rulesetId || ruleset.source_type !== "Repository" || !isRepo(ruleset.source) ||
      ruleset.target !== "branch" || ruleset.enforcement !== "active" ||
      pin.ownerVerifiedNoBypass !== true || !Number.isFinite(time(ruleset.updated_at)) ||
      ruleset.updated_at !== pin.rulesetUpdatedAt ||
      (Object.hasOwn(ruleset, "bypass_actors") &&
        (!Array.isArray(ruleset.bypass_actors) || ruleset.bypass_actors.length !== 0)) ||
      !Array.isArray(ruleset.rules) || !ruleset.rules.some(recent) || !ruleset.rules.some(pullRequest) ||
      !Array.isArray(effective) || visibleRulesFingerprint(repo, pin.rulesetId, effective, ruleset) !== pin.rulesetRulesSha256) {
    return false;
  }
  const rules = scopeRules(repo, pin.rulesetId, effective);
  return rules.some(recent) && rules.some(pullRequest);
}

// Different PR branches can point at the same commit. Scope both reads at GitHub,
// then require a unique result and independently check its isolated PR receipt.
export function premergeRunsPath(pr) {
  const query = new URLSearchParams({
    event: "pull_request", head_sha: pr.head.sha, branch: pr.head.ref, per_page: "100",
  });
  return "/actions/workflows/ci.yml/runs?" + query;
}

/** Premerge run for the identical head/tree and actual squash parent, not merely a green check label. */
export function exactPremergeRun(run, { metadata, workflow, pr, parent, pin }) {
  const association = run?.pull_requests?.[0];
  return positiveId(run?.id) && positiveId(run.run_attempt) && run.workflow_id === workflow.id &&
    run.path === workflow.path && run.name === "CI" && run.event === "pull_request" &&
    run.repository?.id === metadata.id && run.head_repository?.id === metadata.id &&
    run.head_sha === pr.head.sha && run.head_branch === pr.head.ref &&
    Array.isArray(run.pull_requests) && (run.pull_requests.length === 0 ||
      (run.pull_requests.length === 1 && association?.id === pr.id && association.number === pr.number &&
        association.head?.repo?.id === metadata.id && association.head.sha === pr.head.sha &&
        association.head.ref === pr.head.ref && association.base?.repo?.id === metadata.id &&
        association.base.ref === "main" && association.base.sha === parent)) &&
    time(run.created_at) > time(pin.notBefore) && time(run.created_at) >= time(pr.created_at) &&
    time(run.created_at) < time(pr.merged_at);
}

export function successfulPremergeJob(run, jobs, mergeAt, qualifies) {
  const job = jobs?.jobs?.find(j => j.name === "verify");
  return run.status === "completed" && run.conclusion === "success" &&
    time(run.updated_at) >= time(job?.completed_at) && time(run.updated_at) < time(mergeAt) &&
    time(job?.completed_at) >= time(run.created_at) && qualifies(run, jobs, run.head_branch);
}

/** Refuse replacements and ambiguous same-head CI history rather than choosing an older green record. */
export function uniquePremergeRun(result, context) {
  const runs = result?.workflow_runs;
  return Array.isArray(runs) && result.total_count === 1 && runs.length === 1 &&
    exactPremergeRun(runs[0], context) ? runs[0] : null;
}
