import assert from "node:assert/strict";
import test from "node:test";
import { spawnSync } from "node:child_process";
import { mergeFields, checkMerge } from "../examples/github-assistant/merge.mjs";

const row = {
  kind: "PR", position: 1, number: 68, state: "closed", title: "fix",
  html_url: "https://github.com/zane0x/AXON/pull/68",
  updated_at: "2026-12-18T00:00:00Z", merged_at: "2026-12-17T03:28:33Z", merged: true,
};

test("the GitHub issue list and pull detail distinguish closure, merge and unknown", () => {
  assert.deepEqual(mergeFields({ pull_request: { merged_at: row.merged_at } }), mergeFields(row));
  assert.equal(mergeFields({ state: "closed", merged: false }).merged, false);
  assert.equal(mergeFields({ state: "closed", pull_request: { merged_at: null } }).merged, false);
  assert.equal(mergeFields({ state: "closed" }).merged, null);
  assert.throws(() => mergeFields({ ...row, merged: false }), /Conflicting/);
  assert.throws(() => checkMerge({ kind: "PR", state: "closed" }, "closed, not merged"), /Missing/);
  assert.doesNotThrow(() => checkMerge({ kind: "Issue", state: "closed" }, "closed"));
});

test("both script checks reject a false or missing merge claim even when URL and state match", () => {
  for (const claim of ["not merged", "closed without merging", "已关闭但未合并", "Merged: false", ""]) {
    assert.throws(() => checkMerge(row, "closed " + claim), /was merged/);
  }
  assert.doesNotThrow(() => checkMerge(row, "已关闭且已合并。"));
  const declined = { ...row, merged: false, merged_at: null };
  assert.throws(() => checkMerge(declined, "It has been merged"), /not merged/);
  assert.doesNotThrow(() => checkMerge(declined, "It was closed without being merged"));
  assert.throws(() => checkMerge(row, "closed and merged, state: merged"), /separately/);
  for (const [claim, status] of [["closed, not merged", 1], ["closed, 已合并", 0]]) {
    const reply = claim + " " + row.html_url;
    for (const [name, data] of [
      ["loop", { prompt: "Check this\n" + JSON.stringify(row), previous: { reply } }],
      ["snapshot", { evidence: [{ name: "artifact", result: JSON.stringify([row]) }], result: { reply } }],
    ]) {
      const check = spawnSync(process.execPath, ["examples/github-assistant/check-" + name + ".mjs"],
        { input: JSON.stringify(data), encoding: "utf8" });
      assert.equal(check.status, status, check.stderr);
    }
  }
});
