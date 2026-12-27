import { isDeepStrictEqual } from "node:util";
import { describeAgentOverview, type AgentOverview } from "./agent-day.js";
import type { AgentProgressItem } from "../core/router/agent-progress.js";
import type { InboxEntry } from "../core/store/agent-inbox.js";
import { probeDue } from "../core/store/agent-digests.js";
import { conversationDigest as digest, conversationScopeKey } from "./conversation-reference.js";
import { conversationProposal, type AgentConversation, type AgentConversationView,
  type AgentConversationProposal, type AgentTurn } from "./agent-conversation.js";
import type { DurableInboxConfig } from "./agent-inbox.js";
import { plain } from "./return-keys.js";
import type { AgentMessage, AgentReceipt } from "./super-agent.js";
import { AssessmentProposalSchema, runWithTimeout } from "./super-agent-intake.js";

type ReplyProposal = AgentTurn["proposal"];
const withheld = (): AgentReceipt => ({ disposition: "withheld", reason: "conversation_unavailable" });
const uncertain = (): AgentReceipt => ({ disposition: "unavailable", reason: "conversation_uncertain", stage: "uncertain" });

function template(catalog: Readonly<Record<string, string>>, key: string) {
  if (!Object.hasOwn(catalog, key)) throw new Error("Unknown conversation template");
  return catalog[key];
}

export function conversationTurns(config: DurableInboxConfig, provider: AgentConversation) {
  const { store, roles, source, principalId, revision, identity, attention, name, check, now, progress, describe } = config;
  const refs = store.references(() => Date.parse(now()));
  const scopeFor = (m: AgentMessage, policy: string) => conversationScopeKey({ actorId: principalId,
    conversationId: digest(["axon.agent.turn.v1", name, source, revision, identity.kind, identity.instanceId,
      identity.selfActorId, provider.name, policy, m.conversationRef, m.principal.isBot ? "bot" : "human"]) });
  const address = (entry: InboxEntry) => {
    const scope = scopeFor(entry.message, entry.policyRevision);
    return { scope, deliveryId: digest(["axon.conversation.reply.v1", scope, entry.id]) };
  };
  const slot = (scope: string, item: AgentProgressItem) =>
    digest([scope, item.taskId, String(item.inputVersion), item.question?.deliveryId ?? ""]);

  function valid(entry: InboxEntry) {
    const p = check(entry.message, "pre_effect");
    return entry.contract === config.contract && entry.name === name && entry.conversation === provider.name && entry.attention === attention &&
      entry.revision === revision && isDeepStrictEqual(entry.identity, identity) && p?.revision === entry.policyRevision &&
      p.assessmentEnabled !== false && (!roles || p.allowedScopes.includes(roles.scope)) && entry.expiresAt > Date.parse(now());
  }

  // References are transport metadata. Neither an ordinal on its own nor a
  // text fragment is evidence of which options the reader actually saw.
  function link(message: AgentMessage, policyRevision: string) {
    if (!message.inReplyTo) return;
    const scope = scopeFor(message, policyRevision);
    const proof = refs.resolve(scope, message.inReplyTo);
    const parent = proof?.source === source && store.read(source, proof.id);
    if (!parent || parent.state !== "closed" || parent.turn?.state !== "sent" ||
        address(parent).deliveryId !== message.inReplyTo || !valid(parent) ||
        !isDeepStrictEqual(parent.turn.hashes, proof.hashes) ||
        Date.parse(message.occurredAt) < Date.parse(parent.message.occurredAt)) throw new Error("Invalid reference");
    const { proposal } = parent.turn;
    if (proposal.kind === "clarify") {
      const question = template(provider.questions, proposal.key);
      if (parent.message.inReplyTo || !isDeepStrictEqual(proof.hashes, [digest([scope, "clarify", question])])) {
        throw new Error("Changed question");
      }
      const winner = refs.consumedBy(scope, message.inReplyTo);
      if (winner && (winner.source !== source || winner.id !== message.id)) throw new Error("Already answered");
      const request = parent.message.text;
      const combined = request + "\n" + message.text;
      if (combined.length > 4000) throw new Error("Combined input too long");
      return { parent, combined, clarification: Object.freeze({ request, question }) };
    }
    if (proposal.kind !== "progress" || proof.hashes.length < 2) throw new Error("No displayed choice");
    return { parent, slots: proof.hashes };
  }

  function prepare(message: AgentMessage, policy: string, expiresAt: number) {
    const ref = link(message, policy);
    return { expiresAt: Math.min(expiresAt, ref?.parent.expiresAt ?? expiresAt),
      ...(ref?.clarification && { combined: ref.combined, clarificationId: ref.parent.id }) };
  }

  function current(entry: InboxEntry) {
    if (!valid(entry)) return false;
    if (!entry.message.inReplyTo) return !entry.combined;
    const ref = link(entry.message, entry.policyRevision);
    if (ref?.slots) return !entry.combined;
    return !!ref && ref.parent.id === entry.clarificationId && ref.combined === entry.combined &&
      refs.consumedBy(address(entry).scope, entry.message.inReplyTo)?.id === entry.id;
  }

  function prepareDay(entry: InboxEntry) {
    const { principal, conversationRef } = entry.message;
    return config.day?.prepare({ principal, conversationRef }, address(entry).deliveryId);
  }

  function render(entry: InboxEntry, proposal: ReplyProposal, day?: () => AgentOverview, allowed?: AgentProgressItem[]) {
    const { scope, deliveryId } = address(entry);
    const { conversationRef } = entry.message;
    let result: { kind: "reply" | "clarify" | "progress" | "choose"; text: string };
    let hashes: string[];
    if (proposal.kind === "overview") {
      const view = day?.();
      if (!view || view.state === "unavailable") throw Error("Overview unavailable");
      result = { kind: "progress", text: describeAgentOverview(view, provider.language) };
      hashes = [digest([scope, "overview", result.text])];
    } else if (proposal.kind === "progress") {
      let items = progress(conversationRef);
      if (!items) throw new Error("Incomplete work scope");
      if (config.day) items = items.filter(item => allowed?.some(a => isDeepStrictEqual(item, a)));
      const slots = link(entry.message, entry.policyRevision)?.slots;
      if (slots) {
        if (!proposal.position) throw new Error("Missing selection");
        items = items.filter(item => slot(scope, item) === slots[proposal.position! - 1]);
        if (items.length !== 1) throw new Error("Stale selection");
      } else if (proposal.position !== undefined) throw new Error("Unbound selection");
      result = describe(items, provider.language);
      hashes = items.length ? items.map(item => slot(scope, item)) : [digest([scope, "empty"])];
    } else {
      const { kind } = proposal;
      const text = "answer" in proposal ? proposal.answer :
        template(kind === "reply" ? provider.replies : provider.questions, proposal.key);
      if ("answer" in proposal && provider.checkAnswer?.(entry.message.text, text) !== true) {
        throw new Error("Unchecked answer");
      }
      result = { kind, text };
      hashes = [digest([scope, kind, text])];
    }
    const target = Object.freeze({ source, principalId, revision, conversationRef, deliveryId, kind: result.kind });
    const fingerprint = digest([scope, deliveryId, result.kind, result.text, ...hashes]);
    return { target, hashes, fingerprint, text: result.text };
  }

  function replied(entry: InboxEntry, duplicate: boolean): AgentReceipt {
    const { scope, deliveryId } = address(entry);
    const proof = refs.resolve(scope, deliveryId);
    if (proof?.source !== source || proof.id !== entry.id ||
        !isDeepStrictEqual(proof.hashes, entry.turn?.hashes)) return uncertain();
    const clarify = entry.turn?.proposal.kind === "clarify" || (entry.turn?.hashes.length ?? 0) > 1;
    return { disposition: duplicate ? "duplicate" : clarify ? "ambiguous" : "observed",
      reason: "conversation_sent", stage: "replied", deliveryId };
  }

  async function send(entry: InboxEntry, turn: AgentTurn, day?: () => AgentOverview, allowed?: AgentProgressItem[]): Promise<AgentReceipt> {
    const { scope, deliveryId } = address(entry);
    const probe = turn.state === "unknown";
    if (probe && (!provider.receipt || !probeDue(turn.checks, turn.updatedAt, now()))) return uncertain();
    if (!day && turn.proposal.kind === "overview") day = await prepareDay(entry);
    const ref = entry.message.conversationRef;
    if (!allowed && config.day && turn.proposal.kind === "progress") allowed = await config.day.visible(ref, progress(ref) ?? []);
    const initial = render(entry, turn.proposal, day, allowed);
    if (initial.fingerprint !== turn.fingerprint || !current(entry) ||
        (!day && await runWithTimeout(5000, () => provider.authorize(initial.target), "authorize") !== true) ||
        !current(entry)) return probe ? uncertain() : withheld();
    if (config.day && turn.proposal.kind === "progress") allowed = await config.day.visible(ref, progress(ref) ?? []);
    const live = render(entry, turn.proposal, day, allowed);
    if (!isDeepStrictEqual(initial, live) || !isDeepStrictEqual(live.hashes, turn.hashes)) return withheld();
    const reserved: AgentTurn = { ...turn, state: "unknown", checks: probe ? turn.checks + 1 : 0, updatedAt: now() };
    const held = store.advance(entry, { state: "decided", turn: reserved });
    // Commit uncertainty first. Never repeat an effect on missing proof.
    const outcome = await runWithTimeout(5000, () => {
      if (!current(held) || render(held, turn.proposal, day, allowed).fingerprint !== turn.fingerprint) return "unknown" as const;
      return probe ? provider.receipt!(live.target) :
        provider.deliver(Object.freeze({ ...live.target, text: live.text }));
    }, "conversation transport");
    if (outcome === "not_sent") {
      store.advance(held, { state: "decided", turn: { ...reserved, state: "ready", checks: 0 } });
      return { disposition: "unavailable", reason: "not_sent", stage: "received" };
    }
    if (outcome !== "sent") return uncertain();
    const sent = store.transaction(() => {
      refs.confirm(scope, deliveryId, turn.sequence, turn.hashes);
      return store.advance(held, { state: "closed", turn: { ...reserved, state: "sent" } });
    });
    return current(sent) ? replied(sent, false) : withheld();
  }

  async function next(entry: InboxEntry): Promise<InboxEntry | AgentReceipt> {
    const { message, policyRevision } = entry;
    try {
      if (!valid(entry)) return withheld();
      const ref = link(message, policyRevision);
      const { scope, deliveryId } = address(entry);
      if (ref?.clarification && !refs.consume(scope, message.inReplyTo!, source, entry.id)) return withheld();
      if (!current(entry)) return withheld();
      if (entry.turn) return await send(entry, entry.turn);
      if (entry.state !== "received" && entry.state !== "assessing") return uncertain();
      let items = progress(message.conversationRef);
      if (config.day && items?.length) items = await config.day.visible(message.conversationRef, items);
      const policy = check(message);
      if ((!items && !config.day) || !policy || policy.revision !== policyRevision || policy.assessmentEnabled === false) return withheld();
      const view: AgentConversationView = Object.freeze({
        text: message.text, openCandidateCount: items?.length ?? 0, permittedScopes: Object.freeze(roles ? [roles.scope] : [...policy.allowedScopes]),
        ...(ref?.clarification && { clarification: ref.clarification }),
        ...(ref?.slots && { selectionCount: ref.slots.length }),
      });
      const probe = entry.state === "assessing";
      if (probe && (!provider.reconcile || !Number.isInteger(entry.probes) || entry.probes! >= 3)) return uncertain();
      entry = store.advance(entry, { state: "assessing", probes: probe ? entry.probes! + 1 : 0 });
      const raw = await runWithTimeout<AgentConversationProposal | "unknown">(5000, signal => {
        if (!current(entry)) return "unknown";
        if (probe) return provider.reconcile!(message, signal);
        if (!roles) return provider.propose(view, signal);
        // Only the projected view crosses this boundary. The private reference,
        // exact event identity and policy stay in the trusted admission path.
        return roles.invoke("assessment", { key: deliveryId, inputVersion: 1, scope: roles.scope,
          input: [view, message.occurredAt] }, signal, id => provider.propose(view, signal, id));
      }, "conversation proposal");
      if (!current(entry)) return withheld();
      if (raw === "unknown") return uncertain();
      plain(raw);
      const parsed = conversationProposal.safeParse(raw);
      if (!parsed.success || (ref?.clarification && parsed.data.kind !== "delegate") ||
          (ref?.slots && parsed.data.kind !== "progress")) {
        store.advance(entry, { state: "closed", outcome: withheld() });
        return withheld();
      }
      const proposal = parsed.data;
      if (proposal.kind === "delegate") {
        const decision = AssessmentProposalSchema.parse({ decision: "accept", scope: proposal.scope, summary: proposal.summary });
        if (!view.permittedScopes.includes(proposal.scope)) {
          store.advance(entry, { state: "closed", outcome: withheld() });
          return withheld();
        }
        return store.advance(entry, { state: "decided", proposal: decision });
      }
      let rendered;
      const day = proposal.kind === "overview" ? await prepareDay(entry) : undefined;
      try { rendered = render(entry, proposal, day, items); }
      catch {
        store.advance(entry, { state: "closed", outcome: withheld() });
        return withheld();
      }
      const { hashes, fingerprint } = rendered;
      const ready = store.transaction(() => {
        const sequence = refs.claim(scope, deliveryId, source, entry.id, fingerprint);
        const turn: AgentTurn = { proposal, sequence, hashes, fingerprint, checks: 0, state: "ready", updatedAt: now() };
        return store.advance(entry, { state: "decided", turn });
      });
      return await send(ready, ready.turn!, day, items);
    } catch { return uncertain(); }
  }
  return { prepare, current, next, replied };
}
