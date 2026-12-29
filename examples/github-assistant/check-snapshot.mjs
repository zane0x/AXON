import { readFileSync } from "node:fs";
import { strict as assert } from "node:assert";
import { checkMerge } from "./merge.mjs";

const { evidence, result } = JSON.parse(readFileSync(0, "utf8"));
const rows = JSON.parse(evidence.find(item => item.name === "artifact").result);
assert(Array.isArray(rows) && rows.length > 0);
for (const [index, row] of rows.entries()) {
  assert.equal(row.position, index + 1);
  assert(["PR", "Issue"].includes(row.kind) && Number.isInteger(row.number));
  assert(["open", "closed"].includes(row.state) && row.title && Date.parse(row.updated_at));
  const url = new URL(row.html_url);
  assert.equal(url.origin, "https://github.com");
  assert(url.pathname.endsWith((row.kind === "PR" ? "/pull/" : "/issues/") + row.number));
}
const links = result.reply.match(/https:\/\/github\.com\/[\w.-]+\/[\w.-]+\/(?:pull|issues)\/\d+\b/g) ?? [];
const cited = rows.filter(row => links.includes(row.html_url));
assert(cited.length, "Worker must cite a link from this snapshot");
for (const row of cited) checkMerge(row, result.reply);
