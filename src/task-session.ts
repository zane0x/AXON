import { mkdirSync } from "node:fs";
import { resolve } from "node:path";
import { interruptible } from "./mcp-server.js";
import type { Job } from "./dispatch-gate.js";
import type { Store } from "./store.js";
import type { RuntimeAdapter } from "./types.js";
import type { Delivery, WorkerOptions } from "./verification.js";

type Update = Pick<Job, "seq" | "task" | "original"> & { steered?: boolean };

export function mailbox(job?: Job): Update[] {
  return job?.mailbox ? JSON.parse(job.mailbox) : [];
}

export function assignment(prior: Job | undefined, updates: Update[]) {
  // Rejected outbound content was never authorized for transmission.
  const base = prior?.state === "rejected" ? undefined : prior;
  let task = base?.task ?? "";
  let original = base?.original ?? "";
  for (const update of updates) {
    if (task !== update.task) task = task ? task + "\nAssignment update\n" + update.task : update.task;
    original = original ? original + "\nVerbatim correction\n" + update.original : update.original;
  }
  return { task, original, seq: updates.at(-1)!.seq };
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

export class TaskSessions {
  private get db() { return this.store.db; }

  constructor(private store: Store) {
    this.db.exec(`
      CREATE TABLE IF NOT EXISTS worker_jobs(
        id TEXT PRIMARY KEY, threadId TEXT NOT NULL REFERENCES goals, userId TEXT NOT NULL,
        seq INTEGER NOT NULL REFERENCES events_dedup, runtimeId TEXT NOT NULL, sessionId TEXT NOT NULL,
        task TEXT NOT NULL, original TEXT NOT NULL, prompt TEXT NOT NULL, policy TEXT NOT NULL,
        state TEXT NOT NULL, delivery TEXT, outcome TEXT, gateId TEXT, receipt TEXT);
      CREATE INDEX IF NOT EXISTS work ON worker_jobs(threadId,userId,state);`);
    for (const column of ["workspace", "mailbox"]) {
      if (!this.db.prepare("SELECT 1 FROM pragma_table_info('worker_jobs') WHERE name=?").get(column)) {
        this.db.exec(`ALTER TABLE worker_jobs ADD COLUMN ${column} TEXT`);
      }
    }
  }

  find(id: string) {
    return this.db.prepare("SELECT * FROM worker_jobs WHERE id=?").get(id) as Job | undefined;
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
        (id,threadId,userId,seq,task,original,prompt,runtimeId,sessionId,policy,state,workspace)
        VALUES (@id,@threadId,@userId,@seq,@task,@original,@prompt,@runtimeId,@sessionId,@policy,@state,@workspace)`).run(job);
    })();
  }

  bind(job: Job, sessionId: string) {
    if (sessionId && sessionId !== job.sessionId) {
      this.db.prepare("UPDATE worker_jobs SET sessionId=? WHERE id=? AND seq=?").run(sessionId, job.id, job.seq);
    }
  }

  async queue(job: Job, pending: Update[], update: Update, adapter: RuntimeAdapter, signal: AbortSignal) {
    const receipt = { jobId: job.id, runtimeId: job.runtimeId, status: "running", queued: true };
    const set = this.db.prepare("UPDATE worker_jobs SET mailbox=? WHERE id=? AND seq=? AND state='running'");
    if (!set.run(JSON.stringify([...pending, update]), job.id, job.seq).changes) throw new Error("Stale worker");
    // Save before steering. A failed or unsupported live injection falls back to the durable queue.
    if (adapter.steer && adapter.capabilities.steer !== false && pending.every(item => item.steered)) {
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
          set.run(JSON.stringify(items), job.id, job.seq);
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
        state=@state,delivery=@delivery,mailbox=NULL WHERE id=@id`).run(next);
      return next;
    })();
  }
}
