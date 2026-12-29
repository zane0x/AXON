import assert from "node:assert/strict";

// Both /pulls and the nested pull_request on /issues report merged_at.
// Missing data is unknown. The open/closed field carries no merge information.
export function mergeFields(item) {
  const source = item.pull_request ?? item;
  const { merged_at } = source;
  const dated = typeof merged_at === "string" && Number.isFinite(Date.parse(merged_at));
  const merged = typeof source.merged === "boolean" ? source.merged
    : dated ? true : merged_at === null ? false : null;
  if (dated && !merged) throw Error("Conflicting GitHub merge fields");
  return { merged, merged_at };
}

// Reject contradictory or missing merge claims before asking the human to review the analysis.
export function checkMerge(row, reply) {
  if (row.kind !== "PR") return;
  const { merged } = mergeFields(row);
  assert(merged !== null, "Missing GitHub merge evidence. Fetch the PR detail.");
  const text = reply.toLowerCase().replace(/[*_`"'“”]/g, "").replace(/\s+/g, " ");
  assert(!/\b(?:api )?state\s*[:=]\s*(?:un)?merged\b/.test(text), "Report state and merge outcome separately.");
  const negative = /\bunmerged\b|\b(?:not|never|without|wasn’t|hasn’t|wasnt|hasnt|isnt) (?:yet |been |being |ever )*merg(?:e|ed|ing)\b|\bmerged\s*[:=]\s*(?:false|no)\b|(?:未|没有|并未|没|不曾)(?:被|获|能|完成|进行|曾|成功|予以)*合[并併]|合[并併]\s*[:：=]\s*否/gu;
  const rest = text.replace(negative, " ");
  const positive = /\bmerged\b|合[并併]/u.test(rest);
  const denied = rest !== text;
  assert(merged ? positive && !denied : denied && !positive,
    merged ? "GitHub confirms this PR was merged. Report that explicitly."
      : "GitHub confirms this PR was not merged. Report that explicitly.");
}
