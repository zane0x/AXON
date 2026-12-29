import { z } from "zod";
import { mergeFields } from "./merge.mjs";

const repo = z.string().regex(/^[\w-]+\/[\w-][\w.-]*$/).parse(process.env.AXON_REPO ?? "zane0x/AXON");
export const thread = "github/" + repo;

async function api(path, body, signal) {
  const headers = { Accept: "application/vnd.github+json", "User-Agent": "AXON-github-assistant" };
  if (process.env.GITHUB_TOKEN) headers.Authorization = "Bearer " + process.env.GITHUB_TOKEN;
  if (body !== undefined) {
    if (!process.env.GITHUB_TOKEN) throw new Error("GITHUB_TOKEN is required to post a comment");
    headers["Content-Type"] = "application/json";
  }
  const response = await fetch("https://api.github.com/repos/" + repo + "/" + path, {
    method: body === undefined ? "GET" : "POST",
    body: body === undefined ? undefined : JSON.stringify({ body }),
    headers, redirect: "error", signal: AbortSignal.any([AbortSignal.timeout(30_000), ...(signal ? [signal] : [])]),
  });
  if (!response.ok) throw new Error(`GitHub HTTP ${response.status} for ${repo}`);
  return response.json();
}

// The GitHub issues endpoint includes pull requests. Only expose the read path here.
export async function recent(signal) {
  const items = await api("issues?state=all&sort=updated&direction=desc&per_page=10", undefined, signal);
  return Promise.all(items.map(async item => {
    const { number, title, state, updated_at, html_url, pull_request } = item;
    const row = { kind: pull_request ? "PR" : "Issue", number, title, state, updated_at, html_url };
    if (!pull_request) return row;
    const fields = mergeFields(item);
    const merge = fields.merged === null ? mergeFields(await api("pulls/" + number, undefined, signal)) : fields;
    return { ...row, ...merge };
  }));
}

function summary(item, isPull) {
  const { number, title, state, html_url, updated_at, body } = item;
  return { number, title, state, html_url, updated_at, body: body?.slice(0, 1500),
    ...(isPull || item.pull_request ? mergeFields(item) : {}) };
}

export const tools = ["issues", "pulls"].map(path => ({
  name: path === "issues" ? "github_issues" : "github_pulls",
  description: `Read ${repo} ${path} by number, or omit number to list recent entries. For PRs use merged and merged_at. Closed alone does not establish merge status.`,
  access: "read",
  parameters: {
    type: "object", additionalProperties: false,
    properties: { number: { type: "integer", minimum: 1 }, state: { type: "string", enum: ["open", "closed", "all"] } },
  },
  async execute({ number, state }) {
    if (number) return summary(await api(path + "/" + number), path === "pulls");
    const items = await api(`${path}?state=${state ?? "open"}&sort=updated&per_page=30`);
    return items.filter(item => path !== "issues" || !item.pull_request).slice(0, 10)
      .map(item => summary(item, path === "pulls"));
  },
}));

tools.push({
  name: "github_comment",
  description: `Post a comment on an issue or PR in ${repo}.`,
  access: "write",
  parameters: {
    type: "object", additionalProperties: false, required: ["number", "body"],
    properties: {
      number: { type: "integer", minimum: 1 },
      body: { type: "string", minLength: 1, maxLength: 4000 },
    },
  },
  summarizeAction: ({ number }) => `Post a public comment on ${repo}#${number}`,
  async execute({ number, body }) {
    const result = await api(`issues/${number}/comments`, body);
    return { url: result.html_url };
  },
});
