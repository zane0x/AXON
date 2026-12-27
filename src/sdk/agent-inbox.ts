import { isDeepStrictEqual } from "node:util";
import type { AgentInboxStore, InboxEntry } from "../core/store/agent-inbox.js";
import type { AgentDurableIntake } from "./agent-attention.js";
import { plain } from "./return-keys.js";
import type { AgentMessage, AgentReceipt } from "./super-agent.js";
import { AssessmentProposalSchema, type SuperAgentAssessor, type SuperAgentSourceInstance } from "./super-agent-intake.js";

export interface DurableInboxConfig {
  store: AgentInboxStore;
  options: AgentDurableIntake;
  source: string;
  identity: SuperAgentSourceInstance;
  principalId: string;
  revision: string;
  name: string;
  attention: boolean;
  assessor?: SuperAgentAssessor;
  now(): string;
  check(message: AgentMessage): { revision: string; assessmentEnabled?: boolean } | undefined;
  handle(message: AgentMessage, assessor?: SuperAgentAssessor, beforeSubmit?: () => boolean): Promise<AgentReceipt>;
  /** Only return undefined when neither event key exists. */
  inspect(message: AgentMessage): AgentReceipt | undefined;
}

const maxProbes = 3;
const denied = (): AgentReceipt => ({ disposition: "denied", reason: "no_current_authority" });
const received = (): AgentReceipt => ({ disposition: "unavailable", stage: "received", reason: "request_received" });
const uncertain = (reason: string): AgentReceipt => ({ disposition: "unavailable", stage: "uncertain", reason });

export function createDurableInbox(config: DurableInboxConfig) {
  const { store, options, source, principalId, identity, revision, name, attention, assessor, now, check, handle, inspect } = config;
  const { ttlMs } = options;
  const reconcile = options.reconcile?.bind(options);
  const active = new Set<string>();

  // Re-enter the ordinary admission gate on every resume. This wrapper only
  // supplies a proposal, never a mandate. Both assessment and read-only
  // reconciliation run under the gate's deadline and abort signal.
  async function process(entry: InboxEntry): Promise<AgentReceipt> {
    const { message, policyRevision } = entry;
    const current = () => {
      const policy = check(message);
      return policy?.revision === policyRevision && Date.parse(now()) < entry.expiresAt &&
        (!entry.assessor || policy.assessmentEnabled !== false);
    };
    let supplied = !entry.assessor;
    const wrapped: SuperAgentAssessor | undefined = entry.assessor ? {
      name: entry.assessor,
      async assess(view, signal) {
        if (!current() || view.policyRevision !== policyRevision) throw new Error();
        let raw = entry.proposal;
        if (entry.state === "received") {
          if (!assessor || assessor.name !== entry.assessor) throw new Error();
          entry = store.advance(entry, { state: "assessing", probes: 0 });
          raw = await assessor.assess(view, signal);
        } else if (entry.state === "assessing") {
          // Spend a read before crossing the boundary. An interrupted probe
          // cannot refresh its budget by rebooting or replaying the request.
          const probes = entry.probes;
          if (!reconcile || probes === undefined || !Number.isInteger(probes) ||
              probes < 0 || probes >= maxProbes) throw new Error();
          entry = store.advance(entry, { state: "assessing", probes: probes + 1 });
          const prior = await reconcile(message, signal);
          if (!prior || prior === "unknown") throw new Error();
          raw = prior;
        }
        const proposal = AssessmentProposalSchema.parse(raw);
        if (signal.aborted || !current()) throw new Error();
        if (entry.state === "assessing") entry = store.advance(entry, { state: "decided", proposal });
        supplied = true;
        return proposal;
      },
    } : undefined;

    const result = await handle(message, wrapped, () => {
      // An assessment-disabled policy must not bypass a recorded decision.
      if (!supplied || !current()) return false;
      entry = store.advance(entry, { state: "submitting", proposal: entry.proposal });
      return true;
    });
    if (!current()) return denied();
    if (entry.state === "submitting") {
      const proof = inspect(message);
      if (!proof?.taskId || proof.stage !== "routed" || (result.taskId && result.taskId !== proof.taskId)) {
        return uncertain("submission_outcome_uncertain");
      }
      store.advance(entry, { state: "routed", taskId: proof.taskId });
      return result.taskId ? { ...result, stage: "routed" } : proof;
    }
    if (entry.state === "assessing") return uncertain("assessment_uncertain");
    if (entry.state === "decided" && supplied && entry.proposal?.decision !== "accept") {
      const { disposition, reason } = result;
      store.advance(entry, { state: "closed", outcome: { disposition, reason } });
    }
    return { ...result, stage: "received" };
  }

  async function run(input: AgentMessage, mode: "lookup" | "receive" | "recover"): Promise<AgentReceipt> {
    try {
      plain(input);
      const message = structuredClone(input);
      Object.freeze(message.principal);
      Object.freeze(message);
      const policy = check(message);
      if (!policy || message.kind !== "request" || message.principal.actorId !== principalId) return denied();
      const { id } = message;
      let row = store.read(source, id);
      if (row && !isDeepStrictEqual(row.message, message)) {
        return { disposition: "withheld", reason: "conflicting_source_message" };
      }
      if (row && (row.name !== name || row.attention !== attention || row.revision !== revision || !isDeepStrictEqual(row.identity, identity) ||
          row.policyRevision !== policy.revision || !(Date.parse(now()) < row.expiresAt))) return denied();

      // Query historical routing evidence even before the first insert. A
      // request from a previous registration may predate the durable inbox.
      const proof = inspect(message);
      if (proof) {
        if (row && row.state !== "submitting" && (row.state !== "routed" || row.taskId !== proof.taskId)) {
          return uncertain("inconsistent_routing_evidence");
        }
        if (row?.state === "submitting" && proof.stage === "routed" && proof.taskId &&
            mode !== "lookup" && !active.has(id)) {
          store.advance(row, { state: "routed", taskId: proof.taskId });
        }
        return proof;
      }
      if (row?.state === "routed") return uncertain("missing_routing_evidence");
      if (row?.state === "closed") {
        if (!row.outcome) return uncertain("missing_outcome");
        return { disposition: row.outcome.disposition, reason: row.outcome.reason, stage: "received" };
      }
      if (row && active.has(id)) return received();
      if (row && (!["received", "assessing", "decided", "submitting"].includes(row.state) ||
          (!row.assessor && (row.state === "assessing" || row.state === "decided")))) {
        return uncertain("invalid_intake_state");
      }
      if (row?.state === "assessing" && (!reconcile || (row.probes ?? maxProbes) >= maxProbes)) {
        return uncertain("assessment_uncertain");
      }
      if (mode === "lookup") {
        if (!row) return { disposition: "unavailable", reason: "no_receipt" };
        if (row.state === "assessing") return uncertain("assessment_uncertain");
        if (row.state === "submitting") return uncertain("submission_outcome_uncertain");
        return received();
      }
      if (!row) {
        if (mode === "recover") return denied();
        const expiresAt = Math.min(Number.MAX_SAFE_INTEGER, Date.parse(message.occurredAt) + ttlMs);
        if (!Number.isSafeInteger(expiresAt) || !(Date.parse(now()) < expiresAt)) return denied();
        row = store.insert({ source, id, identity, message, name, attention, revision, policyRevision: policy.revision,
          expiresAt, ...(assessor && policy.assessmentEnabled !== false && { assessor: assessor.name }) });
      }
      if (row.state === "received" && row.assessor !==
          (policy.assessmentEnabled === false ? undefined : assessor?.name)) return denied();
      active.add(id);
      try { return await process({ ...row, message }); }
      finally { active.delete(id); }
    } catch {
      return { disposition: "unavailable", reason: "intake_unavailable" };
    }
  }

  return {
    receive: (message: AgentMessage) => run(message, "receive"),
    lookup: (message: AgentMessage) => run(message, "lookup"),
    async recover() {
      // One pass per startup. Keep direct intake independent of held decisions.
      const pending = store.pending(source);
      for (let i = 0; i < pending.length; i += 8) {
        await Promise.allSettled(pending.slice(i, i + 8).map(async id => {
          const row = store.read(source, id);
          if (row?.message.id === id) await run(row.message, "recover");
        }));
      }
    },
  };
}
