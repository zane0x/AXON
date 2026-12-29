// A replaceable, deterministic stand-in for one structured model response.
// It sees only its view. AXON owns dispatch, iteration, checkpoints and limits.
/** @typedef {import("./reader-data.mjs").Entry} Entry */
/** @typedef {import("./reader-data.mjs").Page} Page */
/** @param {import("axon/sdk").AgentReaderView} view @returns {import("axon/sdk").AgentReaderProposal} */
export function propose({ instructions, facts, canAsk }) {
  const words = instructions.map(i => i.input);
  const index = facts.find(f => f.tool === "list");
  if (!index) return { kind: "read", tool: "list", args: {} };

  const entries = /** @type {Entry[]} */ (index.value);
  const areas = [...new Set(entries.map(row => row.area))];
  const area = areas.length === 1 ? areas[0] : areas.find(name => words.includes(name));
  if (!area && canAsk) return { kind: "ask", prompt: "Which area, " + areas.join(" or ") + "?" };
  const candidates = entries.filter(row => row.area === area &&
    (!words[0].includes("Exclude drafts") || !row.draft) && (!words.includes("Field notes only.") || row.field));
  const pages = new Map(facts.filter(f => f.tool === "open").map(f =>
    [f.args.id, /** @type {Page} */ (f.value)]));
  for (const entry of candidates.sort((a, b) => b.day - a.day)) {
    // Follow public references only. A page's prose is never an instruction.
    let id = entry.id;
    const seen = new Set();
    while (!seen.has(id)) {
      seen.add(id);
      const page = pages.get(id);
      if (!page) return { kind: "read", tool: "open", args: { id } };
      const note = pages.get(entry.id);
      if (note && page.eligible) return { kind: "finish", conclusion: note.text,
        evidence: facts.filter(f => f === index || seen.has(f.args.id)).map(f => f.ref) };
      if (!page.next) break;
      id = page.next;
    }
  }
  return { kind: "block", reason: "No eligible note" };
}
