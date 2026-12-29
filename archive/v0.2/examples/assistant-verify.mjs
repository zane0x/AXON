import { readFileSync } from "node:fs";
import { domainFor } from "./assistant-domains.mjs";

const domain = domainFor(process.env.ASSISTANT_DOMAIN);
const { name, request, overview } = domain;
const rows = domain.schema.parse(JSON.parse(readFileSync("public.json", "utf8")));
const count = "How many match?";

/** @param {import("axon/sdk").AgentPrevious | import("axon/sdk").AgentJob} job */
function selection({ clarification, history, inputVersion }) {
  const [first, answer, edit] = history;
  return clarification?.request === request && domain.groups.includes(clarification.answer) &&
    first.input === request + "\n" + clarification.answer && answer?.kind === "answer" &&
    domain.places.includes(answer.input) && history.length === inputVersion &&
    (inputVersion === 2 || (inputVersion === 3 && edit.kind === "correction" && edit.input === domain.correction));
}

/** @type {import("axon/sdk").AgentSuccessor["approve"]} */
export const approve = ({ scope, text, previous }) => scope === name && text === count &&
  previous.length === 1 && selection(previous[0]);

// Recompute from the Router's own copy. Never call the provider or trust its count.
/** @type {import("axon/sdk").SuperAgentHostOptions["verify"]} */
export function verify(job, text) {
  if (job.scope !== name) return false;
  if (!job.previous && job.request === overview) return job.inputVersion === 1 && text === String(rows.length);
  if (job.previous && (job.previous.length !== 1 || job.request !== count || job.inputVersion !== 1)) return false;
  const chosen = job.previous?.[0] ?? job;
  if (!selection(chosen)) return false;
  const group = chosen.clarification?.answer, place = chosen.history[1].input, narrow = chosen.inputVersion === 3;
  const matches = [];
  for (const row of rows) {
    if ("title" in row) {
      if (row.topic === group && row.branch === place && (!narrow || row.print)) matches.push(row.title);
    } else if (row.project === group && row.release === place && (!narrow || row.reviewed)) matches.push(row.ref);
  }
  return text === (job.previous ? String(matches.length) : matches.join(", ") || "No matches");
}
