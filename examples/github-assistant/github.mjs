import { execFile } from "node:child_process";
import { promisify } from "node:util";
import { z } from "zod";

const run = promisify(execFile);
const repo = z.string().regex(/^[\w-]+\/[\w.-]+$/).parse(process.env.AXON_REPO ?? "zane0x/AXON");
export const thread = "github/" + repo;

async function api(path, signal, body) {
  const args = ["api", "--hostname", "github.com", "repos/" + repo + "/" + path];
  if (body !== undefined) args.push("--method", "POST", "--raw-field", "body=" + body);
  const { stdout } = await run("gh", args, { signal, timeout: 30_000, maxBuffer: 8_000_000 });
  return JSON.parse(stdout);
}

function summary(item) {
  const { number, title, state, html_url, merged_at, updated_at, body } = item;
  return { number, title, state, html_url, merged_at, updated_at, body: body?.slice(0, 1500) };
}

const number = z.number().int().positive();
export const tools = [
  ...["issues", "pulls"].map(path => ({
    name: path === "issues" ? "github_issues" : "github_pulls",
    description: `Read ${repo} ${path} by number, or omit number to list recent entries.`,
    access: "read",
    parameters: z.strictObject({
      number: number.optional(), state: z.enum(["open", "closed", "all"]).optional(),
    }),
    async execute({ number, state }, { signal }) {
      if (number) return summary(await api(path + "/" + number, signal));
      const items = await api(`${path}?state=${state ?? "open"}&sort=updated&per_page=30`, signal);
      return items.filter(item => path !== "issues" || !item.pull_request).slice(0, 10).map(summary);
    },
  })),
  {
    name: "github_comment",
    description: `Post a comment on an issue or PR in ${repo}.`,
    access: "write",
    parameters: z.strictObject({ number, body: z.string().min(1).max(4000) }),
    summarizeAction: ({ number }) => `Post a public comment on ${repo}#${number}`,
    async execute({ number, body }, { signal }) {
      const result = await api(`issues/${number}/comments`, signal, body);
      return { url: result.html_url };
    },
  },
];

export const watch = {
  async start(emit) {
    this.controller = new AbortController();
    const poll = async () => {
      try {
        const items = await api("issues?state=all&sort=updated&per_page=5", this.controller.signal);
        for (const item of items) {
          emit({
            threadId: thread, level: "L1_DIGEST",
            dedupKey: `${item.id}/${item.updated_at}`,
            text: JSON.stringify({ type: item.pull_request ? "PR" : "issue", ...summary(item) }),
          });
        }
      } catch (error) {
        if (!this.controller.signal.aborted) console.error(String(error));
      }
    };
    await poll();
    this.timer = setInterval(poll, 60_000);
  },
  stop() {
    clearInterval(this.timer);
    this.controller.abort();
  },
};
