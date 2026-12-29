import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { checkMerge } from "./merge.mjs";

const { prompt, previous } = JSON.parse(readFileSync(0, "utf8"));
const row = JSON.parse(prompt.split("\n").at(-1));
assert.equal(new URL(row.html_url).origin, "https://github.com");
const links = previous.reply.match(/https:\/\/github\.com\/[\w.-]+\/[\w.-]+\/(?:pull|issues)\/\d+\b/g) ?? [];
assert(links.includes(row.html_url), "Cite the exact GitHub link from the supplied row.");
assert(new RegExp("\\b" + row.state + "\\b", "i").test(previous.reply), "Include the original state in English.");
checkMerge(row, previous.reply);
console.log("Checked GitHub URL, state and applicable merge evidence against the saved row.");
