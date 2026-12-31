import { createHash, randomUUID } from "node:crypto";
import { existsSync, mkdirSync, readFileSync, renameSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { z } from "zod";
import type { Store } from "./store.js";
import type { ToolPlugin } from "./types.js";

export class Memory {
  constructor(private store: Store) {}

  private folder(thread: string) {
    return join(this.store.dir, createHash("sha256").update(thread).digest("hex"));
  }

  read(thread: string, file: "MEMORY.md" | "brief.md") {
    const path = join(this.folder(thread), file);
    return existsSync(path) ? readFileSync(path, "utf8") : "";
  }

  context(thread: string) {
    return ["Saved preferences", this.read(thread, "MEMORY.md"),
      "Goal brief", this.read(thread, "brief.md")].join("\n");
  }

  tools(): ToolPlugin[] {
    const note = (name: string, file: "MEMORY.md" | "brief.md", description: string): ToolPlugin => ({
      name, description, access: "write", roles: ["manager"],
      parameters: z.toJSONSchema(z.strictObject({ markdown: z.string().min(1).max(4000) })),
      execute: async ({ markdown }, { threadId }) => {
        const folder = this.folder(threadId);
        mkdirSync(folder, { recursive: true, mode: 0o700 });
        const path = join(folder, file);
        const tmp = path + "." + randomUUID();
        const old = file === "MEMORY.md" ? this.read(threadId, file) : "";
        writeFileSync(tmp, old + markdown + "\n", { mode: 0o600 });
        renameSync(tmp, path);
        return { saved: file };
      },
    });
    return [
      note("remember", "MEMORY.md", "Append a durable preference requested by the user."),
      note("update_brief", "brief.md", "Replace the Markdown goal brief with current work and next steps."),
      {
        name: "verbatim", description: "Find exact user messages, newest first. Page by seq.",
        access: "read",
        parameters: z.toJSONSchema(z.strictObject({ query: z.string(), before: z.number().int().positive().optional() })),
        execute: async ({ query, before }, { threadId }) =>
          this.store.verbatim(threadId, String(query), 20, before as number | undefined),
      },
    ];
  }
}
