import { z } from "zod";

const repo = z.string().regex(/^[\w-]+\/[\w-][\w.-]*$/).parse(process.env.AXON_REPO ?? "zane0x/AXON");
export const thread = "github/" + repo;

async function api(path, body) {
  const headers = { Accept: "application/vnd.github+json", "User-Agent": "AXON-github-assistant" };
  if (process.env.GITHUB_TOKEN) headers.Authorization = "Bearer " + process.env.GITHUB_TOKEN;
  if (body !== undefined) {
    if (!process.env.GITHUB_TOKEN) throw new Error("GITHUB_TOKEN is required to post a comment");
    headers["Content-Type"] = "application/json";
  }
  const response = await fetch("https://api.github.com/repos/" + repo + "/" + path, {
    method: body === undefined ? "GET" : "POST",
    body: body === undefined ? undefined : JSON.stringify({ body }),
    headers, redirect: "error", signal: AbortSignal.timeout(30_000),
  });
  if (!response.ok) throw new Error(`GitHub HTTP ${response.status} for ${repo}`);
  return response.json();
}

function summary(item) {
  const { number, title, state, html_url, merged_at, updated_at, body } = item;
  return { number, title, state, html_url, merged_at, updated_at, body: body?.slice(0, 1500) };
}

export const tools = ["issues", "pulls"].map(path => ({
  name: path === "issues" ? "github_issues" : "github_pulls",
  description: `Read ${repo} ${path} by number, or omit number to list recent entries.`,
  access: "read",
  parameters: {
    type: "object", additionalProperties: false,
    properties: { number: { type: "integer", minimum: 1 }, state: { type: "string", enum: ["open", "closed", "all"] } },
  },
  async execute({ number, state }) {
    if (number) return summary(await api(path + "/" + number));
    const items = await api(`${path}?state=${state ?? "open"}&sort=updated&per_page=30`);
    return items.filter(item => path !== "issues" || !item.pull_request).slice(0, 10).map(summary);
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
