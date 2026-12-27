// Deterministic stand-in for one structured response. No transport, permissions or data file.
import { once } from "node:events";
import { domainFor } from "./assistant-domains.mjs";

/** @param {import("axon/sdk").AgentReaderView} view
 * @returns {Promise<import("axon/sdk").AgentReaderProposal>} */
export async function propose({ tools, instructions, facts, canAsk, question, clarification, previous }) {
  const tool = tools[0].name, domain = domainFor(tool);
  if (!facts.length) return { kind: "read", tool, args: {} };
  const rows = domain.schema.parse(facts[0].value);
  const evidence = [facts[0].ref];
  if (instructions[0].input === domain.overview) {
    return { kind: "finish", evidence, conclusion: String(rows.length) };
  }
  const group = (previous?.[0].clarification ?? clarification)?.answer;
  const [, answer, edit] = previous?.[0].history ?? instructions;
  if (!answer && canAsk) return { kind: "ask", prompt: domain.question };
  if (!answer || !group) return { kind: "block", reason: "Missing filters" };

  // The loopback test pauses one in-flight response for a real user correction.
  if (question && process.env.PAUSE_ANSWER) {
    const release = once(process, "message");
    process.send?.({ event: "restored", ref: facts[0].ref });
    await release;
  }
  const names = rows.filter(row => "title" in row
    ? row.topic === group && row.branch === answer.input && (!edit || row.print)
    : row.project === group && row.release === answer.input && (!edit || row.reviewed))
    .map(row => "title" in row ? row.title : row.ref);
  const conclusion = previous ? String(names.length) : names.join(", ") || "No matches";
  return { kind: "finish", conclusion, evidence };
}
