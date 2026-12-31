import { z } from "zod";
import { effortSchema } from "./effort.js";
import type { Context, Gates, Proposal } from "./gates.js";
import type { Gate, Store } from "./store.js";
import type { Effort, ToolPlugin } from "./types.js";

export type Job = {
  id: string; seq: number; threadId: string; userId: string; runtimeId: string; task: string;
  sessionId: string; prompt: string; original: string; policy: string; state: string;
  delivery?: string; receipt?: string; outcome?: string; gateId?: string; outbound?: string;
  rootSeq: number; hops: number; effort: Effort | null;
  investigation?: boolean;
  workspace?: string | null; mailbox?: string | null;
};

const name = "dispatch_worker";
const schema = z.strictObject({
  jobId: z.string(), revision: z.number().int(), runtimeId: z.string(),
  prompt: z.string(), sessionId: z.string().optional(), cancelSessionId: z.string().optional(),
  effort: effortSchema.optional(),
});
const receipt = z.object({ status: z.literal("completed"), sessionId: z.string().min(1),
  reply: z.string() }).passthrough();

// Internal authorization only. The model cannot invoke this tool or supply its arguments.
const authorization: ToolPlugin = {
  name, access: "write", description: "Authorize an outbound worker turn.",
  parameters: z.toJSONSchema(schema),
  summarizeAction: args => "Send job " + args.jobId + " to " + args.runtimeId,
  async execute() { return { authorized: true }; },
};

function payload(job: Job, cancelSessionId?: string) {
  return {
    jobId: job.id, revision: job.seq, runtimeId: job.runtimeId,
    prompt: job.prompt, sessionId: job.sessionId || undefined, cancelSessionId,
    effort: job.effort ?? undefined,
  };
}

type Link = { kind: "native" | "external"; prior?: Job; cancelSessionId?: string };

export class DispatchGate {
  private get db() { return this.store.db; }

  constructor(private store: Store, private gates: Gates) {
    if (gates.tools.has(name)) throw new Error("Reserved dispatch tool");
    gates.tools.set(name, authorization);
    if (!this.db.prepare("SELECT 1 FROM pragma_table_info('worker_jobs') WHERE name='outbound'").get()) {
      this.db.exec("ALTER TABLE worker_jobs ADD COLUMN outbound TEXT");
    }
    gates.onDecision = (gate, state, result) => this.settle(gate, state, result);
  }

  propose(ctx: Context, job: Job, prior?: Job, cancelSessionId?: string) {
    return this.gates.propose(ctx, authorization, payload(job, cancelSessionId), proposal => {
      this.link(job, proposal.gateId, { kind: "native", prior, cancelSessionId });
    });
  }

  private link(job: Job, gateId: string, link: Link) {
    const changed = this.db.prepare(`UPDATE worker_jobs SET state='waiting_gate',gateId=?,outbound=?
      WHERE id=? AND seq=? AND state IN ('running','remote')`)
      .run(gateId, JSON.stringify(link), job.id, job.seq);
    if (!changed.changes) throw new Error("Stale dispatch proposal");
  }

  // Compatibility for hosts that propose their own write inside runTurn. Never query a gate ID.
  attach(job: Job, gateId: string, prior?: Job) {
    this.db.transaction(() => {
      const gate = this.db.prepare(`SELECT * FROM pending_gates WHERE id=? AND userId=? AND threadId=?`)
        .get(gateId, job.userId, job.threadId) as (Gate & { result?: string }) | undefined;
      if (!gate || gate.name === name || this.db.prepare("SELECT 1 FROM worker_jobs WHERE gateId=? AND id<>?")
        .get(gateId, job.id)) throw new Error("Unknown or unrelated worker gate");
      this.link(job, gate.id, { kind: "external", prior });
      this.db.prepare("UPDATE worker_jobs SET sessionId='',delivery=NULL WHERE id=?").run(job.id);
      if (gate.state !== "pending" && gate.state !== "running") {
        this.settle(gate, gate.state, gate.result && JSON.parse(gate.result).result);
      }
    })();
  }

  private settle(gate: Gate, state: string, result: unknown) {
    const job = this.db.prepare(`SELECT * FROM worker_jobs WHERE gateId=? AND userId=? AND threadId=?
      AND state='waiting_gate' AND outbound IS NOT NULL`).get(gate.id, gate.userId, gate.threadId) as Job | undefined;
    if (!job) return;
    const link = JSON.parse(job.outbound!) as Link;
    if (state === "executed" && link.kind === "native" && gate.name === name &&
        gate.args === JSON.stringify(payload(job, link.cancelSessionId))) {
      this.db.prepare("UPDATE worker_jobs SET state='approved' WHERE id=?").run(job.id);
      return;
    }
    if (state === "executed" && link.kind === "external") {
      const accepted = this.remoteReceipt(result);
      if (accepted) {
        const delivery = JSON.stringify({ result: accepted, evidence: [] });
        this.db.prepare(`UPDATE worker_jobs SET state='remote',sessionId=?,delivery=?,gateId=NULL,outbound=NULL
          WHERE id=?`).run(accepted.sessionId, delivery, job.id);
        return;
      }
    }
    if (state === "rejected" && link.prior) {
      // A rejected edit leaves the previously approved remote task addressable.
      this.db.prepare(`UPDATE worker_jobs SET seq=@seq,sessionId=@sessionId,task=@task,original=@original,
        prompt=@prompt,policy=@policy,state=@state,delivery=@delivery,outcome=@outcome,
        receipt=@receipt,effort=@effort,gateId=NULL,outbound=NULL WHERE id=@id`)
        .run({ ...link.prior, effort: link.prior.effort ?? null });
      return;
    }
    this.db.prepare("UPDATE worker_jobs SET state=?,gateId=NULL,outbound=NULL WHERE id=?")
      .run(state === "rejected" ? "rejected" : "uncertain", job.id);
  }

  remoteReceipt(value: unknown) {
    const parsed = receipt.safeParse(value);
    if (!parsed.success || !parsed.data.sessionId.trim()) return;
    if (!this.db.prepare("SELECT 1 FROM pending_gates WHERE id=?").get(parsed.data.sessionId)) return parsed.data;
  }

  claim(job: Job) {
    const link = JSON.parse(job.outbound!) as Link;
    const gate = this.db.prepare(`SELECT args FROM pending_gates WHERE id=? AND userId=? AND threadId=?
      AND name=? AND state='executed'`).pluck().get(job.gateId, job.userId, job.threadId, name);
    if (link.kind !== "native" || gate !== JSON.stringify(payload(job, link.cancelSessionId)) ||
        (link.cancelSessionId && link.prior?.sessionId !== link.cancelSessionId)) {
      throw new Error("Dispatch approval changed");
    }
    const changed = this.db.prepare(`UPDATE worker_jobs SET state='running',gateId=NULL,outbound=NULL
      WHERE id=? AND seq=? AND state='approved'`).run(job.id, job.seq);
    if (!changed.changes) throw new Error("Dispatch already claimed");
    return link.cancelSessionId ? link.prior : undefined;
  }

  pending(job: Job): Proposal | undefined {
    const gate = this.store.pending(job.threadId).find(g => g.id === job.gateId && g.userId === job.userId);
    if (gate) return { status: "pending_gate", gateId: gate.id, summary: gate.summary };
  }
}
