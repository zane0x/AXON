import { z } from "zod";

const repo = z.string().regex(/^[\w-]+\/[\w-][\w.-]*$/).parse(process.env.AXON_REPO ?? "zane0x/AXON");
export const thread = "github/" + repo;

async function read(path) {
  const headers = { Accept: "application/vnd.github+json", "User-Agent": "AXON-github-assistant" };
  if (process.env.GITHUB_TOKEN) headers.Authorization = "Bearer " + process.env.GITHUB_TOKEN;
  const response = await fetch("https://api.github.com/repos/" + repo + "/" + path, {
    headers, redirect: "error", signal: AbortSignal.timeout(30_000),
  });
  if (!response.ok) throw new Error(`GitHub HTTP ${response.status} for ${repo}`);
  return response.json();
}

function summary(item) {
  const { number, title, state, html_url, merged_at, updated_at, body } = item;
  return { number, title, state, html_url, merged_at, updated_at, body: body?.slice(0, 1500) };
}

// Read only on explicit tool calls. The gated memory tools provide local writes.
export const tools = ["issues", "pulls"].map(path => ({
  name: path === "issues" ? "github_issues" : "github_pulls",
  description: `Read ${repo} ${path} by number, or omit number to list recent entries.`,
  access: "read",
  parameters: {
    type: "object", additionalProperties: false,
    properties: { number: { type: "integer", minimum: 1 }, state: { type: "string", enum: ["open", "closed", "all"] } },
  },
  async execute({ number, state }) {
    if (number) return summary(await read(path + "/" + number));
    const items = await read(`${path}?state=${state ?? "open"}&sort=updated&per_page=30`);
    return items.filter(item => path !== "issues" || !item.pull_request).slice(0, 10).map(summary);
  },
}));
