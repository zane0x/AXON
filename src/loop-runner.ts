import { execFile } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { isAbsolute } from "node:path";
import type { Gates, Proposal } from "./gates.js";
import { interruptible, runTurn, type Reply, type Scope } from "./mcp-server.js";
import { preflight, type WorkerOptions } from "./verification.js";
import type { Gate, Row, Store } from "./store.js";
import type { InboundMessage, LoopTemplate, LoopStep, RuntimeAdapter, ToolPlugin } from "./types.js";

type Command = { command: string; args?: string[]; cwd?: string; timeoutMs?: number };
type Remote = Required<Pick<WorkerOptions, "collect">> & Pick<WorkerOptions, "readArtifact" | "artifactRoot">;
export type LoopOptions = {
  runtimes?: RuntimeAdapter[];
  remote?: Record<string, Remote>;
  commands?: Record<string, Command>;
  maxReworks?: number;
};
type Config = {
  template: LoopTemplate; runtimes: Map<string, RuntimeAdapter>;
  commands: Map<string, Command>; limit: number; policy: string;
  remote: Map<string, Remote>;
};
type Attempt = {
  stepId: string; state: "running" | "cancelled" | "completed" | "failed" | "rejected" | "uncertain";
  reply?: string; artifacts?: Reply["artifacts"]; evidence?: Scope["evidence"];
  exitCode?: number | null; error?: string; gateId?: string; sessionId?: string;
  localSessionId?: string;
};
type Input = { threadId: string; userId: string; prompt: string; runId?: string };
export type LoopRun = Input & {
  runId: string; templateId: string; policy: string; cursor: number; attempts: Attempt[];
  state: "ready" | "running" | "waiting_gate" | "escalated" | "completed" | "failed" | "rejected" |
    "uncertain" | "remote" | "cancelling" | "cancelled";
  gateId?: string; pending?: Proposal;
};

const checkpoint: ToolPlugin = {
  name: "loop_checkpoint", access: "write", description: "Review a loop stage",
  parameters: { type: "object", required: ["runId", "stepId", "summary", "attempts"] },
  summarizeAction: args => String(args.summary),
  async execute() { return { acknowledged: true }; },
};

function script(command: Command, input: object, signal: AbortSignal) {
  return new Promise<Partial<Attempt>>(resolve => {
    const child = execFile(command.command, command.args ?? [], {
      cwd: command.cwd, timeout: command.timeoutMs ?? 30_000, signal, shell: false,
      killSignal: "SIGKILL", env: { PATH: process.env.PATH }, maxBuffer: 65_536,
    }, (error, stdout, stderr) => {
      const exitCode = error ? typeof error.code === "number" ? error.code : null : 0;
      resolve({ reply: stdout, exitCode, error: error ? stderr.trim() || error.message : undefined });
    });
    child.stdin?.on("error", () => {});
    child.stdin?.end(JSON.stringify(input));
  });
}

function configure(source: LoopTemplate, options: LoopOptions): Config {
  const template = structuredClone(source);
  const limit = options.maxReworks ?? 2;
  if (!Number.isSafeInteger(limit) || limit < 0 || limit > 2) throw new Error("Choose 0–2 reworks");
  if (!template.id.trim() || !template.steps.length) throw new Error("Missing template or steps");
  const runtimes = new Map<string, RuntimeAdapter>();
  for (const runtime of options.runtimes ?? []) {
    if (!runtime.id.trim() || runtimes.has(runtime.id)) throw new Error("Missing or duplicate loop runtime");
    runtimes.set(runtime.id, runtime);
  }
  const commands = new Map(Object.entries(structuredClone(options.commands ?? {})));
  const remote = new Map(Object.entries(options.remote ?? {}).map(([id, r]) =>
    [id, { collect: r.collect, readArtifact: r.readArtifact, artifactRoot: r.artifactRoot }]));
  const ids = new Set<string>();
  for (const [index, step] of template.steps.entries()) {
    if (!step.id.trim() || ids.has(step.id)) throw new Error("Missing or duplicate step");
    ids.add(step.id);
    if (step.onFail && !["escalate", "rework_prev"].includes(step.onFail)) throw new Error("Invalid failure policy");
    if (step.kind === "agent") {
      step.runtimeId ??= options.runtimes?.[0]?.id;
      const runtime = runtimes.get(step.runtimeId!);
      if (!runtime) throw new Error("Unknown loop runtime");
      if (runtime.status && (runtime.capabilities.mcp || !remote.get(runtime.id)?.collect)) {
        throw new Error("Queued workers need a non-MCP runtime and collector");
      }
      if (step.readOnly === false && template.steps[index - 1]?.kind !== "human_gate") {
        throw new Error("Write-capable agents require a preceding human_gate");
      }
      if (step.readOnly !== false && !runtime.capabilities.sandboxReadOnly) throw new Error("Native read-only required");
    } else if (step.kind === "script") {
      const cmd = commands.get(step.command!);
      if (!cmd || !isAbsolute(cmd.command)) throw new Error("Expected a registered absolute executable");
    } else if (step.kind !== "human_gate") throw new Error("Unknown step kind");
  }
  const policy = createHash("sha256").update(JSON.stringify([template, limit, [...commands],
    [...runtimes.values()].map(r => [r.id, r.capabilities, !!r.status]), [...remote]],
    (_, v) => typeof v === "function" ? "host callback" : v)).digest("hex");
  return { template, runtimes, commands, remote, limit, policy };
}

// A run is one durable cursor and an append-only history of attempts. Only the host registers work.
export class LoopRunner {
  private configs = new Map<string, Config>();
  private active = new Map<string, { task: Promise<LoopRun>; abort: AbortController }>();
  private get db() { return this.store.db; }

  constructor(private store: Store, private gates: Gates) {
    if (gates.tools.has(checkpoint.name)) throw new Error("Reserved loop tool");
    gates.tools.set(checkpoint.name, checkpoint);
    this.db.exec(`CREATE TABLE IF NOT EXISTS loop_runs(
      runId TEXT PRIMARY KEY, templateId TEXT NOT NULL, threadId TEXT NOT NULL REFERENCES goals,
      userId TEXT NOT NULL, state TEXT NOT NULL, gateId TEXT UNIQUE, snapshot TEXT NOT NULL)`);
  }

  register(template: LoopTemplate, options: LoopOptions = {}) {
    if (this.configs.has(template.id)) throw new Error("Duplicate template");
    this.configs.set(template.id, configure(template, options));
    return this;
  }

  get busy() { return this.active.size !== 0; }

  get(id: string): LoopRun {
    const data = this.db.prepare("SELECT snapshot FROM loop_runs WHERE runId=?").pluck().get(id);
    if (typeof data !== "string") throw new Error("Unknown loop run");
    return JSON.parse(data);
  }

  private save(run: LoopRun) {
    this.db.prepare("UPDATE loop_runs SET state=?,gateId=?,snapshot=? WHERE runId=?")
      .run(run.state, run.gateId ?? null, JSON.stringify(run), run.runId);
  }

  fromMessage(templateId: string, message: InboundMessage) {
    const { channelId, threadId, userId, id, text } = message;
    if (!id.trim() || !channelId.trim()) throw new Error("Missing channel identity");
    const runId = createHash("sha256").update(JSON.stringify([channelId, threadId, userId, id])).digest("hex");
    return this.start(templateId, { runId, threadId, userId, prompt: text });
  }

  async start(templateId: string, input: Input) {
    const config = this.configs.get(templateId);
    const { threadId, userId, prompt, runId = randomUUID() } = input;
    if (!config || ![threadId, userId, prompt, runId].every(s => s.trim())) throw new Error("Invalid loop request");
    const run: LoopRun = { runId, templateId, threadId, userId, prompt, policy: config.policy,
      state: "ready", cursor: 0, attempts: [] };
    this.store.goal(threadId);
    this.db.prepare(`INSERT INTO loop_runs(runId,templateId,threadId,userId,state,snapshot)
      VALUES (?,?,?,?,?,?) ON CONFLICT(runId) DO NOTHING`)
      .run(runId, templateId, threadId, userId, run.state, JSON.stringify(run));
    const prior = this.get(runId);
    if (prior.threadId !== threadId || prior.userId !== userId || prior.templateId !== templateId ||
        prior.prompt !== prompt) throw new Error("Loop identity changed");
    return this.resume(runId);
  }

  async resume(id: string): Promise<LoopRun> {
    const current = this.active.get(id);
    if (current) return current.task;
    const run = this.get(id);
    const config = this.configs.get(run.templateId);
    if (!config || run.policy !== config.policy) throw new Error("Loop template or policy changed");
    const abort = new AbortController();
    const task = Promise.resolve().then(() => this.advance(run, config, abort.signal))
      .finally(() => this.active.delete(id));
    this.active.set(id, { task, abort });
    return task;
  }

  async recover() {
    const rows = this.db.prepare(`SELECT runId,templateId FROM loop_runs
      WHERE state IN ('ready','running','waiting_gate','escalated','remote','cancelling')`).all() as LoopRun[];
    await Promise.all(rows.filter(row => this.configs.has(row.templateId)).map(row => this.resume(row.runId)));
  }

  async stop() {
    for (const active of this.active.values()) active.abort.abort();
    await Promise.allSettled([...this.active.values()].map(v => v.task));
  }

  receipt(row: Row, report: (error: unknown) => void) {
    if (row.source !== "gate" || JSON.parse(row.text).name !== checkpoint.name) return false;
    const id = this.db.prepare("SELECT runId FROM loop_runs WHERE gateId=? AND threadId=? AND userId=?")
      .pluck().get(row.dedupKey, row.threadId, row.userId);
    if (typeof id === "string") {
      const active = this.active.get(id);
      void (active ? active.task.then(() => this.resume(id)) : this.resume(id)).catch(report);
    }
    return true;
  }

  // Only a trusted channel may request cancellation. A remote cancellation is a separate human decision.
  async cancel(id: string, owner: Pick<Input, "userId" | "threadId">) {
    const run = this.get(id);
    if (owner.threadId !== run.threadId || owner.userId !== run.userId) throw new Error("Unknown run");
    const config = this.configs.get(run.templateId);
    if (!config || config.policy !== run.policy) throw new Error("Loop policy changed");
    const step = config.template.steps[run.cursor];
    const current = this.active.get(id);
    if (run.state === "remote" && !current && config.runtimes.get(step.runtimeId!)?.cancel) {
      return this.ask(run, step, "cancelling");
    }
    if (run.state === "running" && step.kind === "agent" && step.readOnly !== false &&
        !config.runtimes.get(step.runtimeId!)?.status && current) {
      current.abort.abort("cancelled");
      return current.task;
    }
    throw new Error("Cannot safely cancel this stage. Resolve any pending gate first.");
  }

  private previous(run: LoopRun, index: number) {
    const steps = this.configs.get(run.templateId)!.template.steps;
    while (index > 0 && steps[index - 1].kind === "human_gate") index--;
    return run.attempts.findLast(a => a.stepId === steps[index - 1]?.id && a.state === "completed");
  }

  private prompt(run: LoopRun, index: number) {
    const steps = this.configs.get(run.templateId)!.template.steps;
    const previous = this.previous(run, index);
    const failure = run.attempts.findLast(a => a.stepId === steps[index + 1]?.id);
    const proof = run.attempts.findLast(a => a.state === "completed" && a.evidence?.length);
    const values: Record<string, string> = {
      previous: previous?.reply ?? "", failure: failure?.error ?? "",
      evidence: JSON.stringify(proof?.evidence?.map(e => e.result) ?? []),
    };
    const instruction = (steps[index].promptTemplate ?? "").replace(/\{\{(previous|failure|evidence)\}\}/g,
      (_, key) => values[key]);
    return instruction ? instruction + "\n" + run.prompt : run.prompt;
  }

  private preview(run: LoopRun, step: LoopStep, kind: LoopRun["state"]) {
    const next = this.configs.get(run.templateId)!.template.steps[run.cursor + 1];
    const summary = kind === "escalated" ? "Stopped at " + step.id + ". Review failure and acknowledge."
      : kind === "cancelling" ? "Cancel the remote task at " + step.id
      : step.gateSummary ?? "Approve " + step.id;
    return {
      runId: run.runId, stepId: step.id, summary, prompt: run.prompt, attempts: run.attempts,
      next: kind === "waiting_gate" && next?.kind === "agent" ? {
        runtimeId: next.runtimeId, readOnly: next.readOnly !== false, prompt: this.prompt(run, run.cursor + 1),
      } : undefined,
    };
  }

  private ask(run: LoopRun, step: LoopStep, kind: LoopRun["state"] = "waiting_gate") {
    this.gates.propose(run, checkpoint, this.preview(run, step, kind), gate => {
      run.state = kind;
      run.gateId = gate.gateId;
      run.pending = gate;
      this.save(run);
    });
    return run;
  }

  private async decision(run: LoopRun, step: LoopStep, config: Config) {
    const gate = this.db.prepare(`SELECT * FROM pending_gates WHERE id=? AND name=? AND userId=? AND threadId=?`)
      .get(run.gateId, checkpoint.name, run.userId, run.threadId) as Gate | undefined;
    if (gate?.state === "pending" || gate?.state === "running") return;
    const approved = gate?.state === "executed" && gate.args === JSON.stringify(this.preview(run, step, run.state));
    const state = approved ? "completed" : gate?.state === "rejected" ? "rejected" : "uncertain";
    const gateId = run.gateId;
    delete run.gateId;
    delete run.pending;
    if (run.state === "cancelling") {
      run.state = state === "rejected" ? "remote" : "uncertain";
      this.save(run);
      if (!approved) return;
      const last = run.attempts.at(-1)!;
      const adapter = config.runtimes.get(step.runtimeId!)!;
      try {
        await interruptible(adapter.cancel!(last.sessionId!), AbortSignal.timeout(30_000));
        run.state = last.state = "cancelled";
      } catch { last.state = "uncertain"; }
    } else if (run.state === "escalated") run.state = state === "uncertain" ? state : "failed";
    else {
      run.attempts.push({ stepId: step.id, gateId, state });
      run.state = approved ? "ready" : state;
      if (approved) run.cursor++;
    }
    this.save(run);
  }

  private async execute(run: LoopRun, config: Config, step: LoopStep, signal: AbortSignal) {
    if (step.kind === "script") {
      return script(config.commands.get(step.command!)!, { prompt: run.prompt, previous: this.previous(run, run.cursor) }, signal);
    }
    const adapter = config.runtimes.get(step.runtimeId!)!;
    const scope: Scope = { role: "worker", readOnly: step.readOnly !== false, readsOnly: true, signal,
      ctx: { threadId: run.threadId, userId: run.userId, goalId: run.threadId }, evidence: [] };
    const result = await runTurn(this.gates, this.store.dir, adapter, scope,
      this.prompt(run, run.cursor), run.attempts.at(-1)?.localSessionId);
    if (adapter.status) {
      if (result.status !== "completed" || !result.sessionId.trim() ||
          this.db.prepare("SELECT 1 FROM pending_gates WHERE id=?").get(result.sessionId)) {
        throw new Error("Invalid remote receipt");
      }
      return { sessionId: result.sessionId };
    }
    if (result.status !== "completed" || (!result.reply.trim() && !result.artifacts?.length)) {
      throw new Error("Missing agent delivery");
    }
    return { reply: result.reply, artifacts: result.artifacts, evidence: scope.evidence };
  }

  // Recheck once on a trusted wake. Only independently read artifacts can complete a queued stage.
  private async collect(run: LoopRun, config: Config, step: LoopStep, signal: AbortSignal) {
    const attempt = run.attempts.at(-1)!;
    const session = attempt.sessionId!;
    const adapter = config.runtimes.get(step.runtimeId!)!;
    const options = config.remote.get(adapter.id)!;
    const progress = await interruptible(adapter.status!(session), AbortSignal.any([signal, AbortSignal.timeout(15_000)]));
    if (progress.state === "failed") attempt.error = "Remote task failed";
    else if (progress.state !== "completed") return;
    else {
      const result = await interruptible(options.collect(session, signal), signal);
      const evidence: Scope["evidence"] = [];
      if (result.sessionId !== session || !(await interruptible(preflight({ result, evidence }, options, signal, {
        userId: run.userId, threadId: run.threadId, jobId: run.runId, sessionId: session,
      }), signal)).ok) attempt.error = "Remote delivery lacks matching evidence";
      else Object.assign(attempt, { reply: result.reply, artifacts: result.artifacts, evidence });
    }
    signal.throwIfAborted();
    this.record(run, step, config, attempt);
  }

  private record(run: LoopRun, step: LoopStep, config: Config, attempt: Attempt) {
    run.state = "ready";
    if (attempt.error) {
      attempt.state = "failed";
      const failures = run.attempts.filter(a => a.stepId === step.id && a.state === "failed").length;
      const previous = config.template.steps[run.cursor - 1];
      if (step.onFail !== "rework_prev" || failures > config.limit || !previous ||
          previous.kind === "human_gate") return this.ask(run, step, "escalated");
      // Rework of a write always goes through a fresh confirmation with a fresh preview.
      run.cursor -= previous.kind === "agent" && previous.readOnly === false ? 2 : 1;
    } else {
      attempt.state = "completed";
      run.cursor++;
    }
    this.save(run);
  }

  private async advance(run: LoopRun, config: Config, signal: AbortSignal) {
    const steps = config.template.steps;
    if (run.gateId) await this.decision(run, steps[run.cursor], config);
    else if (run.state === "remote") await this.collect(run, config, steps[run.cursor], signal);
    let interrupted = run.state === "running" ? run.attempts.at(-1) : undefined;
    if (interrupted) {
      if (!interrupted.localSessionId) {
        Object.assign(interrupted, { state: "uncertain", error: "Interrupted stage. Check external state." });
        return this.ask(run, steps[run.cursor], "escalated");
      }
      run.state = "ready";
    }
    while (run.state === "ready" && !signal.aborted) {
      const step = steps[run.cursor];
      if (!step) {
        run.state = "completed";
        this.save(run);
        break;
      }
      if (step.kind === "human_gate") return this.ask(run, step);
      const attempt: Attempt = interrupted ?? { stepId: step.id, state: "running" };
      if (!interrupted) {
        const adapter = step.kind === "agent" && config.runtimes.get(step.runtimeId!);
        if (adapter && step.readOnly !== false && !adapter.status && adapter.capabilities.resume) {
          attempt.localSessionId = randomUUID();
        }
        run.attempts.push(attempt);
      }
      interrupted = undefined;
      run.state = "running";
      this.save(run);
      try {
        Object.assign(attempt, await this.execute(run, config, step, signal));
      } catch (error) { attempt.error = String(error); }
      if (signal.aborted) {
        if (signal.reason === "cancelled") {
          attempt.state = run.state = "cancelled";
          this.save(run);
        }
        return run;
      }
      if (attempt.sessionId) {
        run.state = "remote";
        this.save(run);
        break;
      }
      this.record(run, step, config, attempt);
    }
    return run;
  }
}
