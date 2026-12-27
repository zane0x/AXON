import { createHash } from "node:crypto";
import { isDeepStrictEqual as same } from "node:util";

// The trusted mount provides ordered digest metadata for the immutable files.
// Neither validation nor planning opens a catalog file.
const hashes = (process.env.CATALOG_HASHES ?? "").split(",");
if (![8, 11].includes(hashes.length) || hashes.some(h => !/^[0-9a-f]{64}$/.test(h))) throw Error("Missing catalog manifest");
/** @param {string} text */
const digest = text => createHash("sha256").update(text).digest("hex");
const revision = "p1", version = digest(hashes.join(","));
export const size = hashes.length;
export const request = "List all titles in shelf order", scope = "shelf";
export const plan = { goal: "Catalog manifest", steps: ["Read each title in order", "Join the titles"] };

/** @typedef {import("axon/sdk").AgentJob} Job */
/** @param {Job} job */
export function matches(job) {
  return !!job.taskId && job.scope === scope && job.request === request && job.input === request &&
    job.inputVersion === 1 && same(job.history, [{ inputVersion: 1, input: request }]) &&
    !job.clarification && !job.reworkInstructions && job.goal === plan.goal && same(job.steps, plan.steps);
}

/** @param {Job} job @param {string[]} titles */
export function marker(job, titles) {
  return { units: titles.length, state: { taskId: job.taskId, inputVersion: job.inputVersion, scope: job.scope,
    request: job.request, goal: job.goal, steps: job.steps, revision, version, titles: [...titles] } };
}

/** @param {Job} job @param {import("axon/sdk").AgentProgressPoint} point
 * @returns {point is ReturnType<typeof marker>} */
export function validate(job, point) {
  const { state, units } = point;
  if (!matches(job) || !Number.isSafeInteger(units) || units < 1 || units > size ||
      !state || typeof state !== "object" || !("titles" in state) || !Array.isArray(state.titles)) return false;
  const titles = state.titles;
  return titles.length === units && same(point, marker(job, titles)) &&
    titles.every((title, i) => typeof title === "string" && digest(title) === hashes[i]);
}

export const progress = { revision, dataVersion: () => version, validate };
