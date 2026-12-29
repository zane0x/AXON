import { isDeepStrictEqual } from "node:util";
import type { AgentInboxStore, InboxEntry } from "../core/store/agent-inbox.js";
import type { AgentPorts, ReportRef } from "./agent-access.js";
import type { AgentConversation } from "./agent-conversation.js";
import { conversationTurns } from "./agent-turn.js";
import type { AgentDurableIntake } from "./agent-attention.js";
import type { successorAdmission } from "./agent-successor.js";
import { plain, token } from "./return-keys.js";
import type { AgentAction, AgentMessage, AgentReceipt } from "./super-agent.js";
import { AssessmentProposalSchema, type SuperAgentAssessor, type SuperAgentSourceInstance } from "./super-agent-intake.js";

export interface DurableInboxConfig {
  roles?: import("./agent-allowance.js").RoleGate;
  store: AgentInboxStore;
  options: AgentDurableIntake;
  source: string;
  identity: SuperAgentSourceInstance;
  principalId: string;
  revision: string;
  name: string;
  attention: boolean;
  contract?: string;
  assessor?: SuperAgentAssessor;
  now(): string;
  conversation?: AgentConversation;
  day?: AgentPorts["day"];
  foreground?: AgentPorts["foreground"];
  progress: AgentPorts["progress"];
  describe: AgentPorts["describe"];
  successor?: ReturnType<typeof successorAdmission>;
  check(message: AgentMessage, stage?: "pre_gate" | "pre_effect", scope?: string):
    { revision: string; assessmentEnabled?: boolean; allowedScopes: readonly string[] } | undefined;
  handle(message: AgentMessage, assessor?: SuperAgentAssessor, beforeSubmit?: () => boolean, offset?: number, predecessor?: string): Promise<AgentReceipt>;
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
  const { conversation } = config;
  const turns = conversation && conversationTurns(config, conversation);
  const effective = (entry: InboxEntry) => entry.combined ? { ...entry.message, text: entry.combined } : entry.message;

  // Re-enter the ordinary admission gate on every resume. This wrapper only
  // supplies a proposal, never a mandate. Both assessment and read-only
  // reconciliation run under the gate's deadline and abort signal.
  async function process(entry: InboxEntry): Promise<AgentReceipt> {
    if (entry.amendmentChoice !== undefined) return denied();
    if (entry.successor && (!entry.assessor || entry.proposal?.decision !== "accept" ||
        entry.successor.scope !== entry.proposal.scope)) return denied();
    if (turns && !entry.proposal) {
      const result = await turns.next(entry);
      if ("disposition" in result) return result;
      entry = result;
    }
    if (entry.amendmentPrompt !== undefined) return denied();
    const { message, policyRevision } = entry;
    const current = () => {
      const policy = check(message);
      return policy?.revision === policyRevision && Date.parse(now()) < entry.expiresAt &&
        (!entry.assessor || policy.assessmentEnabled !== false) && (!turns || turns.current(entry));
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

    const result = await handle(effective(entry), wrapped, () => {
      // An assessment-disabled policy must not bypass a recorded decision.
      if (!supplied || !current()) return false;
      entry = store.advance(entry, { state: "submitting", proposal: entry.proposal });
      return true;
    }, entry.combined ? entry.combined.length - message.text.length - 1 : undefined, entry.successor?.binding);
    if (!current()) return denied();
    if (entry.state === "submitting") {
      const proof = inspect(effective(entry));
      if (!proof?.taskId || proof.stage !== "routed" || (result.taskId && result.taskId !== proof.taskId)) {
        return uncertain("submission_outcome_uncertain");
      }
      if (message.follow || entry.follow) {
        // The Router commits this receipt with the root and observation link.
        const saved = store.read(source, message.id);
        if (!proof.following || saved?.state !== "routed" || saved.taskId !== proof.taskId ||
            !isDeepStrictEqual(saved.message, message) ||
            !isDeepStrictEqual(saved.follow, entry.follow)) return uncertain("inconsistent_routing_evidence");
      } else store.advance(entry, { state: "routed", taskId: proof.taskId });
      return result.taskId ? { ...result, stage: "routed", ...(proof.following && { following: true as const }) } : proof;
    }
    if (entry.state === "assessing") return uncertain("assessment_uncertain");
    if (entry.state === "decided" && supplied && entry.proposal?.decision !== "accept") {
      const { disposition, reason } = result;
      store.advance(entry, { state: "closed", outcome: { disposition, reason } });
    }
    return { ...result, stage: "received" };
  }

  async function run(input: AgentMessage, mode: "lookup" | "receive" | "recover", ref?: ReportRef,
      follow?: AgentMessage["follow"]): Promise<AgentReceipt> {
    try {
      plain(input);
      const message = structuredClone(input);
      Object.freeze(message.principal);
      if (message.follow) Object.freeze(message.follow);
      Object.freeze(message);
      const policy = check(message);
      if (!policy || message.kind !== "request" || message.principal.actorId !== principalId) return denied();
      const { id } = message;
      let row = store.read(source, id);
      if (row?.amendmentChoice !== undefined) return denied();
      if (row?.answer) return denied(); // Revisit only on question delivery or Worker confirmation.
      if (ref) {
        const { deliveryId, digestId } = ref;
        if (!config.successor || !token.safeParse(deliveryId).success || message.inReplyTo ||
            attention !== (digestId !== undefined) || (attention && !token.safeParse(digestId).success) ||
            policy.assessmentEnabled === false) return denied();
        if (!row && mode === "receive") row = await config.successor(config, message, ref);
        if (!row?.successor || row.successor.deliveryId !== deliveryId || row.successor.digestId !== digestId) return denied();
      } else if (row?.successor) return denied();
      if (row && (!isDeepStrictEqual(row.message, message) ||
          (mode === "receive" && !isDeepStrictEqual(row.follow, follow)))) {
        return ref?.digestId ? denied() : { disposition: "withheld", reason: "conflicting_source_message" };
      }
      if (row && (row.contract !== config.contract || row.name !== name || row.conversation !== conversation?.name || row.attention !== attention ||
          row.revision !== revision || !isDeepStrictEqual(row.identity, identity) ||
          row.policyRevision !== policy.revision || !(Date.parse(now()) < row.expiresAt))) return denied();

      // Query historical routing evidence even before the first insert. A
      // request from a previous registration may predate the durable inbox.
      const proof = inspect(row ? effective(row) : message);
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
        if (turns && row.turn?.state === "sent") {
          return turns.current(row) ? turns.replied(row, true) : denied();
        }
        if (!row.outcome) return uncertain("missing_outcome");
        return { disposition: row.outcome.disposition, reason: row.outcome.reason, stage: "received" };
      }
      if (row && active.has(id)) return received();
      if (row && (!["received", "assessing", "decided", "submitting"].includes(row.state) ||
          (!row.assessor && (row.state === "assessing" || row.state === "decided")))) {
        return uncertain("invalid_intake_state");
      }
      if (row?.state === "assessing" && (!(conversation ? conversation.reconcile : reconcile) || (row.probes ?? maxProbes) >= maxProbes)) {
        return uncertain("assessment_uncertain");
      }
      if (mode === "lookup") {
        if (!row) return { disposition: "unavailable", reason: "no_receipt" };
        if (row.turn?.state === "unknown") return uncertain("conversation_uncertain");
        if (row.state === "assessing") return uncertain("assessment_uncertain");
        if (row.state === "submitting") return uncertain("submission_outcome_uncertain");
        return received();
      }
      if (!row) {
        if (mode === "recover") return denied();
        const expiresAt = Math.min(Number.MAX_SAFE_INTEGER, Date.parse(message.occurredAt) + ttlMs);
        if (!Number.isSafeInteger(expiresAt) || !(Date.parse(now()) < expiresAt)) return denied();
        if (conversation && policy.assessmentEnabled === false) return denied();
        const input = { source, id, identity, message, name, attention, revision, policyRevision: policy.revision,
          ...(follow && { follow }),
          ...(config.contract && { contract: config.contract }) };
        row = conversation && turns
          ? store.insert({ ...input, ...turns.prepare(message, policy.revision, expiresAt),
            conversation: conversation.name, assessor: conversation.name })
          : store.insert({ ...input, expiresAt, ...(assessor && policy.assessmentEnabled !== false && { assessor: assessor.name }) });
      }
      if (row.state === "received" && row.assessor !==
          (policy.assessmentEnabled === false ? undefined : conversation?.name ?? assessor?.name)) return denied();
      active.add(id);
      try {
        const entry = { ...row, message };
        // Pending turns restored at startup bypass the live source callback.
        return await (mode === "recover" && conversation && config.foreground && !message.principal.isBot
          ? config.foreground(message.conversationRef, () => process(entry)) : process(entry));
      } finally { active.delete(id); }
    } catch {
      return ref?.digestId ? denied() : { disposition: "unavailable", reason: "intake_unavailable" };
    }
  }

  return {
    selectAmendment: turns?.selectAmendment,
    revise(input: Extract<AgentAction, { kind: "revise" }>, lookup: boolean) {
      plain(input);
      const { inReplyTo, item, ...request } = structuredClone(input);
      if (!inReplyTo) return denied();
      const ref = item === undefined ? { deliveryId: inReplyTo } : { deliveryId: item, digestId: inReplyTo };
      return run({ ...request, kind: "request" }, lookup ? "lookup" : "receive", ref);
    },
    receive: (message: AgentMessage, follow?: AgentMessage["follow"]) => run(message, "receive", undefined, follow),
    lookup: (message: AgentMessage) => run(message, "lookup"),
    async recover() {
      // One pass per startup. Keep direct intake independent of held decisions.
      const pending = store.pending(source);
      for (let i = 0; i < pending.length; i += 8) {
        await Promise.allSettled(pending.slice(i, i + 8).map(async id => {
          const row = store.read(source, id);
          if (row?.message.id === id) await run(row.message, "recover", row.successor);
        }));
      }
    },
  };
}
