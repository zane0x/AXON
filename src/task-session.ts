import { mkdirSync, realpathSync, statSync } from "node:fs";
import { resolve, sep } from "node:path";
import { interruptible } from "./mcp-server.js";
import type { Job } from "./dispatch-gate.js";
import type { Row, Store } from "./store.js";
import type { RuntimeAdapter } from "./types.js";
import type { Delivery, WorkerOptions } from "./verification.js";

export type HandoffOptions = { maxAutonomousHops?: number };

export function resultSummary(job: Job) {
  if (!job.outcome || !["completed", "reviewed", "failed", "unverified"].includes(job.state)) return {};
  const { worker, verification, reason } = JSON.parse(job.outcome);
  const verdict = verification === "skipped" ? undefined : verification;
  const summary = [reason, verdict, worker].find(value => typeof value === "string" && value.trim());
  return { resultSummary: Array.from(String(summary ?? job.state).slice(0, 800)).slice(0, 400).join("") };
}

type Update = Pick<Job, "seq" | "task" | "original"> & {
  effort?: Job["effort"]; steered?: boolean; autonomous?: boolean;
};

export function mailbox(job?: Job): Update[] {
  return job?.mailbox ? JSON.parse(job.mailbox) : [];
}

export function assignment(prior: Job | undefined, updates: Update[]) {
  // Rejected outbound content was never authorized for transmission.
  const base = prior?.state === "rejected" ? undefined : prior;
  let task = base?.task ?? "";
  let original = base?.original ?? "";
  let effort = base?.effort ?? null;
  for (const update of updates) {
    effort = update.effort ?? effort;
    if (task !== update.task) task = task ? task + "\nAssignment update\n" + update.task : update.task;
    if (update.autonomous && original.startsWith(update.original)) continue;
    original = original ? original + "\nVerbatim correction\n" + update.original : update.original;
  }
  return { task, original, effort, seq: updates.at(-1)!.seq };
}

function followup(update: Update) {
  return ["Assignment update", update.task, "Verbatim follow-up", update.original].join("\n");
}

export function remotePrompt(task: string, original: string, options: WorkerOptions) {
  return [options.constraints, "Assignment", task, "Verbatim user instruction", original].filter(Boolean).join("\n");
}

export function workerPrompt(job: Job, adapter: RuntimeAdapter, options: WorkerOptions) {
  const dispatch = JSON.stringify({ jobId: job.id, runtimeId: job.runtimeId });
  // Never add new content to an older approval or a receipt already sent without the task.
  const legacy = [options.constraints, job.original].filter(Boolean).join("\n");
  const outgoing = adapter.capabilities.mcp || job.prompt === legacy ? job.prompt
    : remotePrompt(job.task, job.original, options);
  const prompt = [
    "Actual dispatch receipt from AXON (manager already called delegate)", dispatch,
    "This is the only valid jobId. No further delegation is possible.",
    outgoing,
  ].join("\n") + (job.receipt ? "\nAction already executed, do not repeat it.\n" + job.receipt : "");
  return { outgoing, prompt };
}

export function workspace(id: string, prior: Job | undefined, options: WorkerOptions) {
  if (prior || !options.workspaceRoot) return prior?.workspace ?? null;
  const path = resolve(options.workspaceRoot, id);
  mkdirSync(options.workspaceRoot, { recursive: true, mode: 0o700 });
  mkdirSync(path, { mode: 0o700 });
  return path;
}

// Revalidate the saved directory on every launch, including approval and restart.
export function checkWorkspace(job: Job, options: WorkerOptions, stateDir: string) {
  const state = realpathSync(stateDir);
  const path = resolve(realpathSync(options.workspaceRoot!), job.id);
  if (!job.workspace || realpathSync(job.workspace) !== path || !statSync(path).isDirectory() ||
      path === state || path.startsWith(state + sep) || state.startsWith(path + sep)) {
    throw new Error("Missing or unsafe worker workspace");
  }
}

export class TaskSessions {
  private get db() { return this.store.db; }

  private readonly limit: number;

  constructor(private store: Store, { maxAutonomousHops = 3 }: HandoffOptions) {
    if (!Number.isSafeInteger(maxAutonomousHops) || maxAutonomousHops < 0) throw new Error("Invalid maxAutonomousHops");
    this.limit = maxAutonomousHops;
    this.db.exec(`
      CREATE TABLE IF NOT EXISTS worker_jobs(
        id TEXT PRIMARY KEY, threadId TEXT NOT NULL REFERENCES goals, userId TEXT NOT NULL,
        seq INTEGER NOT NULL REFERENCES events_dedup, runtimeId TEXT NOT NULL, sessionId TEXT NOT NULL,
        task TEXT NOT NULL, original TEXT NOT NULL, prompt TEXT NOT NULL, policy TEXT NOT NULL,
        state TEXT NOT NULL, delivery TEXT, outcome TEXT, gateId TEXT, receipt TEXT);
      CREATE INDEX IF NOT EXISTS work ON worker_jobs(threadId,userId,state);`);
    const columns = { workspace: "TEXT", mailbox: "TEXT", rootSeq: "INTEGER", hops: "INTEGER NOT NULL DEFAULT 1", effort: "TEXT" };
    this.db.transaction(() => {
      for (const [name, type] of Object.entries(columns)) {
        if (!this.db.prepare("SELECT 1 FROM pragma_table_info('worker_jobs') WHERE name=?").get(name)) {
          this.db.exec(`ALTER TABLE worker_jobs ADD COLUMN ${name} ${type}`);
        }
      }
      this.db.exec("UPDATE worker_jobs SET rootSeq=seq WHERE rootSeq IS NULL;" +
        "CREATE INDEX IF NOT EXISTS job_chain ON worker_jobs(rootSeq)");
    })();
  }

  // Only an actual, current delivery can inherit an immutable user event. Never trust its body.
  handoff(row: Row) {
    if (row.source !== "worker") return;
    const [id] = row.dedupKey.split("/");
    const root = this.db.prepare(`SELECT j.rootSeq, u.text AS verbatim,
      (SELECT sum(hops) FROM worker_jobs WHERE rootSeq=j.rootSeq) AS hops
      FROM worker_jobs j JOIN events_dedup u ON u.seq=j.rootSeq AND u.source='user'
        AND u.threadId=j.threadId AND u.userId=j.userId
      JOIN events_dedup e ON e.dedupKey=j.id || '/' || j.seq AND e.source='worker'
        AND e.threadId=j.threadId AND e.userId=j.userId
      WHERE j.id=? AND j.threadId=? AND j.userId=? AND j.outcome IS NOT NULL
        AND e.seq=? AND e.dedupKey=? AND e.state='queued'`)
      .get(id, row.threadId, row.userId, row.seq, row.dedupKey) as
        { rootSeq: number; verbatim: string; hops: number } | undefined;
    if (root) return { ...root, limited: root.hops >= this.limit };
  }

  // Recheck for every call, including parallel delegates on the same manager endpoint.
  authority(row: Row, prior?: Job) {
    const chain = this.handoff(row);
    const verbatim = chain?.verbatim ?? this.store.instruction(row);
    if (!verbatim) throw new Error("Delegation requires a user instruction");
    if (chain?.limited) throw new Error("Autonomous handoff limit reached. Summarize findings and gaps.");
    if (prior && row.source !== "user" && (!chain || chain.rootSeq !== prior.rootSeq ||
        ["waiting_gate", "rejected"].includes(prior.state))) throw new Error("Cannot revise this assignment");
    const rootSeq = chain?.rootSeq ?? (prior?.state === "rejected" ? undefined : prior?.rootSeq) ?? row.seq;
    const hops = prior?.rootSeq === rootSeq ? prior.hops + 1 : 1;
    return { verbatim, rootSeq, hops };
  }

  find(id: string) {
    return this.db.prepare("SELECT * FROM worker_jobs WHERE id=?").get(id) as Job | undefined;
  }

  current(row: Row, reply = false) {
    const [id] = row.dedupKey.split("/");
    const job = this.find(id);
    // A manager can acknowledge its own in-place retry after the delivery revision has changed.
    return !!job && job.threadId === row.threadId && job.userId === row.userId &&
      (row.dedupKey === id + "/" + job.seq || (reply && job.seq === row.seq));
  }

  proactive(row: Row) {
    const [, seq] = row.dedupKey.split("/");
    return !!this.db.prepare("SELECT 1 FROM events_dedup WHERE seq=? AND source='trigger'").get(seq);
  }

  currentReply(row: Row) {
    const source = this.db.prepare("SELECT * FROM events_dedup WHERE seq=? AND threadId=? AND source='worker'")
      .get(row.dedupKey, row.threadId) as Row | undefined;
    return !source || this.current(source, true);
  }

  dispatched(seq: number) {
    return !!this.db.prepare(`SELECT 1 FROM worker_jobs WHERE seq=? OR (mailbox IS NOT NULL AND
      EXISTS (SELECT 1 FROM json_each(mailbox) WHERE json_extract(value,'$.seq')=?))`).get(seq, seq);
  }

  save(job: Job, prior?: Job) {
    this.db.transaction(() => {
      if (prior?.state === "waiting_gate") {
        const rejected = this.db.prepare(`UPDATE pending_gates SET state='rejected'
          WHERE id=? AND threadId=? AND userId=? AND state='pending'`).run(prior.gateId, job.threadId, job.userId);
        if (!rejected.changes) throw new Error("Gate already handled");
        // Identical proposals may have shared a single pending gate.
        this.db.prepare(`UPDATE worker_jobs SET state='unverified',gateId=NULL
          WHERE gateId=? AND outbound IS NULL AND state='waiting_gate'`).run(prior.gateId);
      }
      this.db.prepare(`INSERT OR REPLACE INTO worker_jobs
        (id,threadId,userId,seq,task,original,prompt,runtimeId,sessionId,policy,state,workspace,rootSeq,hops,effort)
        VALUES (@id,@threadId,@userId,@seq,@task,@original,@prompt,@runtimeId,@sessionId,@policy,@state,@workspace,@rootSeq,@hops,@effort)`).run(job);
    })();
  }

  bind(job: Job, sessionId: string) {
    if (sessionId && sessionId !== job.sessionId) {
      this.db.prepare("UPDATE worker_jobs SET sessionId=? WHERE id=? AND seq=?").run(sessionId, job.id, job.seq);
    }
  }

  async queue(job: Job, pending: Update[], update: Update, adapter: RuntimeAdapter, signal: AbortSignal) {
    const receipt = { jobId: job.id, runtimeId: job.runtimeId, status: "running", queued: true };
    const set = this.db.prepare("UPDATE worker_jobs SET mailbox=?,hops=hops+? WHERE id=? AND seq=? AND state='running'");
    if (!set.run(JSON.stringify([...pending, update]), 1, job.id, job.seq).changes) throw new Error("Stale worker");
    // Save before steering. A failed or unsupported live injection falls back to the durable queue.
    // steer sends text only. A tier change needs the next runTurn on the same session.
    const sameEffort = update.effort == null || update.effort === job.effort;
    if (sameEffort && adapter.steer && adapter.capabilities.steer !== false && pending.every(item => item.steered)) {
      try {
        await interruptible(adapter.steer(job.sessionId, followup(update)), AbortSignal.any([signal, AbortSignal.timeout(5000)]));
      } catch { return receipt; }
      if (signal.aborted) return receipt;
      const latest = this.find(job.id);
      if (latest?.seq === job.seq && latest.mailbox) {
        const items = mailbox(latest);
        const sent = items.find(item => item.seq === update.seq);
        if (sent && latest.state === "running") {
          sent.steered = true;
          set.run(JSON.stringify(items), 0, job.id, job.seq);
          return { ...receipt, queued: false };
        }
      }
    }
    return receipt;
  }

  // Claim all follow-ups together. A successful live injection needs only verification.
  drain(job: Job, delivery?: Delivery) {
    return this.db.transaction(() => {
      const current = this.find(job.id);
      if (!current?.mailbox || current.seq !== job.seq || current.state !== "running") return;
      const items = mailbox(current);
      if (!items.length) return;
      const delivered = delivery && items.every(item => item.steered);
      const next = { ...current, ...assignment(current, items), mailbox: null,
        prompt: [current.prompt, ...items.map(followup)].join("\n"),
        state: delivered ? "verifying" : "running", delivery: delivered ? JSON.stringify(delivery) : undefined };
      this.db.prepare(`UPDATE worker_jobs SET seq=@seq,task=@task,original=@original,prompt=@prompt,
        state=@state,delivery=@delivery,effort=@effort,mailbox=NULL WHERE id=@id`).run(next);
      return next;
    })();
  }
}
