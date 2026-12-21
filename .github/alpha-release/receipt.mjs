import { check, positiveId, sha } from "./policy.mjs";

const maxLog = 64 * 1024;
const maxReceipt = 1024;
const marker = "AXON_ALPHA_PR_RECEIPT_V1";
export const verifiedCheckout = "Run actions/checkout@11bd71901bbe5b1630ceea73d27597364c9af683";
const time = value => typeof value === "string" ? Date.parse(value) : NaN;

export function qualifyingReceiptJob(run, response) {
  const jobs = response?.jobs;
  const receipts = jobs?.filter(job => job.name === "capture-pr-receipt");
  const verify = jobs?.find(job => job.name === "verify");
  check(Array.isArray(jobs) && response.total_count === jobs.length && receipts.length === 1 &&
    verify && positiveId(verify.id), "missing or ambiguous isolated CI receipt job");
  const job = receipts[0], steps = job.steps?.filter(step => step.name === "Record alpha PR event receipt");
  const checkout = verify.steps?.filter(step => step.name === verifiedCheckout);
  check(checkout?.length === 1 && checkout[0].number === 2 &&
    checkout[0].status === "completed" && checkout[0].conclusion === "success",
  "premerge verify job did not perform its exact pinned checkout");
  check(positiveId(job.id) && job.id !== verify.id && job.run_id === run.id && job.run_attempt === run.run_attempt &&
    job.head_sha === run.head_sha && job.head_branch === run.head_branch && job.workflow_name === "CI" &&
    job.status === "completed" && job.conclusion === "success" &&
    Array.isArray(job.steps) && job.steps.length === 3 &&
    job.steps[0].name === "Set up job" && job.steps[2].name === "Complete job" &&
    steps?.length === 1 && steps[0].number === 2 && steps[0].status === "completed" && steps[0].conclusion === "success" &&
    time(run.created_at) <= time(job.started_at) && time(job.started_at) <= time(steps[0].started_at) &&
    time(steps[0].started_at) <= time(steps[0].completed_at) &&
    time(steps[0].completed_at) <= time(job.completed_at) && time(job.completed_at) <= time(verify.started_at),
  "CI receipt must be captured by the exact isolated job before any candidate checkout");
  return job;
}

export function parseReceiptLog(bytes) {
  check(Buffer.isBuffer(bytes) && bytes.length > 0 && bytes.length <= maxLog, "unexpected CI receipt log size");
  const text = new TextDecoder("utf-8", { fatal: true }).decode(bytes);
  // GitHub prefixes real runner output with a UTC timestamp. The quoted command echo is not a receipt.
  const format = /^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d+)?Z AXON_ALPHA_PR_RECEIPT_V1 ([A-Za-z0-9+/]+={0,2})$/;
  const candidates = text.split(/\r?\n/).filter(line => /^\S+ AXON_ALPHA_PR_RECEIPT_V1(?: |$)/.test(line));
  const match = candidates.length === 1 && format.exec(candidates[0]);
  check(match && match[1].length <= Math.ceil(maxReceipt / 3) * 4, `missing or ambiguous ${marker} line`);
  const payload = Buffer.from(match[1], "base64");
  check(payload.length <= maxReceipt && payload.toString("base64") === match[1], "invalid CI receipt encoding");
  const raw = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(payload);
  const json = JSON.parse(raw);
  check(JSON.stringify(json) === raw, "noncanonical CI receipt JSON");
  return json;
}

export function matchesReceipt(value, { metadata, pr, parent }, run) {
  if (!value || typeof value !== "object") return false;
  const expected = {
    schema: 1, repositoryId: metadata.id, prId: pr.id, prNumber: pr.number,
    headRepositoryId: metadata.id, headRef: pr.head.ref, headSha: pr.head.sha,
    baseRepositoryId: metadata.id, baseRef: "main", baseSha: parent,
    mergeSha: value.mergeSha, runId: run.id, attempt: run.run_attempt,
  };
  return sha.test(value.mergeSha) && value.mergeSha !== parent &&
    Object.keys(value).length === Object.keys(expected).length &&
    Object.entries(expected).every(([key, entry]) => Object.hasOwn(value, key) && value[key] === entry);
}

export function testedMergeTree(test, receipt, parent, prHead, expectedTree) {
  if (test?.sha !== receipt.mergeSha || test.tree?.sha !== expectedTree) return false;
  if (receipt.mergeSha === prHead) return true; // exact tested head/tree; verified ancestor separately
  return Array.isArray(test.parents) && test.parents.length === 2 &&
    test.parents[0]?.sha === parent && test.parents[1]?.sha === prHead;
}

export function logStorageUrl(location) {
  let url;
  try { url = new URL(location); } catch { throw new Error("invalid GitHub Actions receipt-log storage location"); }
  check(!url.hash && url.protocol === "https:" && !url.username && !url.password && !url.port &&
    (url.hostname === "results-receiver.actions.githubusercontent.com" ||
      /^[a-z0-9]+\.blob\.core\.windows\.net(?![\s\S])/i.test(url.hostname)),
  "unexpected GitHub Actions receipt-log storage origin");
  return url;
}

export async function downloadReceipt(fetcher, logApiUrl, apiHeaders) {
  const redirect = await fetcher(logApiUrl, { headers: apiHeaders, redirect: "manual", signal: AbortSignal.timeout(20_000) });
  check(redirect.status === 302, "CI receipt log did not return a GitHub download redirect");
  const storageUrl = logStorageUrl(redirect.headers.get("location"));
  let bytes;
  try {
    const storage = await fetcher(storageUrl, { redirect: "error", signal: AbortSignal.timeout(20_000) });
    // Do not forward GitHub authorization or headers to storage.
    check(storage.ok && storage.body, "CI receipt job log unavailable");
    const chunks = [];
    let size = 0;
    for await (const chunk of storage.body) {
      size += chunk.length;
      check(size <= maxLog, "CI receipt job log exceeds maximum length");
      chunks.push(chunk);
    }
    bytes = Buffer.concat(chunks);
  } catch {
    // A transport exception can carry the signed URL. Do not emit underlying details.
    throw new Error("CI receipt job log unavailable or exceeds maximum length");
  }
  return parseReceiptLog(bytes);
}
