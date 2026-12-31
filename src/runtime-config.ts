import { mkdirSync, realpathSync } from "node:fs";
import { resolve, sep } from "node:path";
import { z } from "zod";
import { AgyRuntime, type AgyOptions } from "./agy-runtime.js";
import { ClaudeRuntime } from "./claude-runtime.js";
import { CodexRuntime } from "./codex-runtime.js";
import { effortSchema } from "./effort.js";
import { workerRequirements } from "./mcp-server.js";
import { PiRuntime } from "./pi-runtime.js";
import type { RuntimeAdapter } from "./types.js";
import type { WorkerOptions } from "./verification.js";

const text = z.string().trim().min(1);
const ms = z.number().int().positive().max(2_147_483_647).optional();
const launch = { binary: text.optional(), args: z.array(z.string()).optional() };
const model = { ...launch, model: text.optional() };
const tunable = {
  ...model, effort: effortSchema.optional(),
  profiles: z.partialRecord(effortSchema, z.strictObject({ model: text.optional(), effort: effortSchema.optional() })).optional(),
};
const named = { id: text.regex(/^[\w.-]+$/).optional() };
const pi = z.strictObject({ runtime: z.literal("pi"), ...model });
const claude = z.strictObject({ runtime: z.literal("claude"), ...model, ...named });
const codex = z.strictObject({
  runtime: z.literal("codex"), ...tunable, ...named, timeoutMs: ms, managerTimeoutMs: ms, serviceTier: text.optional(),
});
const reader = z.discriminatedUnion("runtime", [pi, claude, codex]);
const mode = z.enum(["read-only", "workspace-write"]).optional();
const job = {
  workspaceRoot: text.optional(), verify: z.enum(["strict", "preflight", "none"]).optional(),
  reviewFile: text.regex(/^[^/\\:\0]+$/).refine(s => s !== "." && s !== "..").optional(),
  constraints: text.optional(),
};
const worker = z.discriminatedUnion("runtime", [
  pi.extend(job), claude.extend({ ...job, mode }), codex.extend({ ...job, mode }),
  z.strictObject({ runtime: z.literal("agy"), ...tunable, ...named, ...job,
    sandbox: z.enum(["ask", "workspace-write", "danger-full-access"]).optional(),
    mode: z.literal("workspace-write"), timeoutMs: ms }),
]);
const config = z.strictObject({ manager: reader, verifier: reader.optional(), workers: z.array(worker).min(1) });
export type RuntimeConfig = z.input<typeof config>;

function adapter(spec: z.infer<typeof reader> | z.infer<typeof worker>, onPermission: AgyOptions["onPermission"]) {
  switch (spec.runtime) {
    case "pi": return new PiRuntime(spec);
    case "codex": return new CodexRuntime({ ...spec, sandbox: "mode" in spec ? spec.mode : "read-only" });
    case "claude": return new ClaudeRuntime(spec);
    case "agy": return new AgyRuntime({ ...spec, onPermission });
  }
}

export function runtimeRoles(input: RuntimeConfig, home: string, onPermission: AgyOptions["onPermission"]) {
  const parsed = config.safeParse(input);
  if (!parsed.success) {
    const issue = parsed.error.issues[0];
    throw new Error("Invalid AXON runtime configuration at " + issue.path.join(".") + ": " + issue.message);
  }
  const { manager, verifier, workers } = parsed.data;
  const runtime = adapter(manager, onPermission);
  const registered = new Set<string>();
  const jobs = workers.map(spec => {
    const instance: RuntimeAdapter = adapter(spec, onPermission);
    if (registered.has(instance.id)) throw new Error("Duplicate worker id: " + instance.id);
    registered.add(instance.id);
    const writable = "mode" in spec && spec.mode === "workspace-write";
    if ((writable || spec.reviewFile) && !spec.workspaceRoot) throw new Error("Worker requires workspaceRoot");
    if (spec.reviewFile && spec.verify === "none") throw new Error("reviewFile requires verification");
    const options: WorkerOptions = { verify: spec.verify, reviewFile: spec.reviewFile, constraints: spec.constraints };
    if (spec.workspaceRoot) {
      mkdirSync(spec.workspaceRoot, { recursive: true, mode: 0o700 });
      const root = realpathSync(resolve(spec.workspaceRoot));
      const state = realpathSync(home);
      if (root === state || root.startsWith(state + sep) || state.startsWith(root + sep)) {
        throw new Error("Keep worker workspaces separate from AXON state");
      }
      options.workspaceRoot = root;
    }
    const requirements = workerRequirements.get(instance);
    workerRequirements.set(instance, { ...requirements, workspace: writable,
      configuration: { runtime: spec.runtime, binary: spec.binary, args: spec.args,
        mode: "mode" in spec ? spec.mode : undefined, ...requirements?.configuration } });
    return { adapter: instance, options };
  });
  return { runtime, verifier: verifier ? adapter(verifier, onPermission) : runtime, jobs };
}
