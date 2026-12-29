import assert from "node:assert/strict";
import { readFileSync } from "node:fs";

const { prompt, previous } = JSON.parse(readFileSync(0, "utf8"));
const row = JSON.parse(prompt.split("\n").at(-1));
assert.equal(new URL(row.html_url).origin, "https://github.com");
const links = previous.reply.match(/https:\/\/github\.com\/[\w.-]+\/[\w.-]+\/(?:pull|issues)\/\d+\b/g) ?? [];
assert(links.includes(row.html_url), "Cite the exact GitHub link from the supplied row.");
assert(new RegExp("\\b" + row.state + "\\b", "i").test(previous.reply), "Include the original state in English.");
console.log("Checked the GitHub URL and state against the saved row.");
