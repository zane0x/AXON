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

/** Authenticated transport metadata. The label must exactly match a delivered line. */
export type AmendmentAction = Pick<AgentMessage, "id" | "principal" | "conversationRef" | "occurredAt"> & {
  readonly kind: "amend";
  readonly inReplyTo: string;
  readonly label: string;
  readonly confirmed: true;
  readonly replyTo?: never;
};

type Choice = NonNullable<InboxEntry["amendmentChoice"]>;
export type AmendmentSelection = {
  readonly message: AgentMessage;
  readonly binding: Readonly<Choice>;
} & ({ readonly mode: "lookup" } | { readonly mode: "claimed"; readonly live: () => boolean;
  readonly reauthorize: () => Promise<boolean> });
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

  const direct = (m: AgentMessage) => m.kind === "request" && m.principal.verified === true &&
    m.principal.actorId === principalId && !m.principal.isBot && m.inReplyTo === undefined && m.replyTo === undefined;

  function valid(entry: InboxEntry) {
    if (entry.amendmentChoice !== undefined) return false;
    const amend = entry.amendmentPrompt !== undefined;
    if (entry.turn && (entry.turn.proposal.kind === "amend") !== amend) return false;
    if (amend && (!provider.amendmentIntent || !config.day || roles || !direct(entry.message) ||
        (entry.turn && !isDeepStrictEqual(entry.amendmentPrompt, entry.turn.hashes)) ||
        entry.answer || entry.successor || entry.proposal || entry.combined)) return false;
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

  function candidates(m: AgentMessage, policy: string, items = progress(m.conversationRef)) {
    if (!items?.length || items.length > 20 || !store.controls || !store.work ||
        new Set(items.map(i => i.taskId)).size !== items.length) throw Error("Incomplete choices");
    const order = store.work(source, revision, principalId, m.conversationRef, Date.parse(now())).reverse();
    const byRoot = new Map(items.map(i => [i.localWorkKey, i]));
    const roots = order.filter(id => byRoot.has(id));
    if (roots.length !== items.length) throw Error("Missing original");
    const intent = digest(["axon.amend.v1", scopeFor(m, policy), m.id, m.occurredAt, m.text]);
    return roots.map((id, index) => {
      const item = byRoot.get(id)!;
      const row = store.read(source, id);
      if (!row || row.state !== "routed" || !row.taskId || row.taskId !== item.taskId || row.policyRevision !== policy ||
          row.message.id !== id || !direct(row.message) || row.message.conversationRef !== m.conversationRef ||
          row.successor || row.answer || row.combined || row.amendmentPrompt || !valid(row) ||
          !(Date.parse(row.message.occurredAt) <= Date.parse(m.occurredAt)) ||
          !Number.isSafeInteger(item.inputVersion) || item.inputVersion < 1 ||
          (!item.parkedObservation && !["OPEN", "RUNNING", "WAITING_INPUT"].includes(item.status)) ||
          (item.status !== "OPEN" && !item.attemptId) ||
          (item.status === "WAITING_INPUT" && !item.question) ||
          store.controls!.withdrawn(item.taskId)) throw Error("Unavailable original");
      const proof = config.inspect(row.message);
      if (proof?.stage !== "routed" || proof.taskId !== item.taskId) throw Error("Missing evidence");
      const hash = digest([intent, String(index), id, row.message.occurredAt, row.message.text,
        item.taskId, String(item.inputVersion), item.phase, item.status, item.title, item.attemptId ?? "",
        item.question?.deliveryId ?? "", item.question?.requestId ?? "", item.question?.prompt ?? ""]);
      return { hash, version: item.inputVersion, item };
    });
  }

  function prepare(message: AgentMessage, policy: string, expiresAt: number) {
    if (provider.amendmentIntent && direct(message)) {
      let amendmentPrompt: string[] = [];
      try {
        const intent = provider.amendmentIntent(message);
        if (intent === "ordinary") return { expiresAt };
        if (intent === "amend") amendmentPrompt = candidates(message, policy).map(c => c.hash);
      } catch { /* Preserve an inert request even when classification or evidence fails. */ }
      return { amendmentPrompt, expiresAt: Math.min(expiresAt, Date.parse(message.occurredAt) + 300_000) };
    }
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
    let amendmentChoices: readonly string[] | undefined;
    if (proposal.kind === "amend") {
      if (!allowed?.length) throw Error("No authorized choices");
      const choices = candidates(entry.message, entry.policyRevision, allowed);
      hashes = choices.map(c => c.hash);
      if (!isDeepStrictEqual(entry.amendmentPrompt, hashes) ||
          !isDeepStrictEqual(progress(conversationRef), allowed)) throw Error("Choices changed");
      const zh = provider.language === "zh-CN";
      const lines = choices.map((c, i) => (zh ? "请求 " : "Request ") + String.fromCharCode(65 + i) + " · v" + c.version);
      amendmentChoices = Object.freeze(lines);
      result = { kind: "choose", text: [zh ? "想更正哪项请求？按接收顺序列出，尚未修改。" :
        "Which request should change? Listed in order received. Nothing has changed.", ...lines].join("\n") };
    } else if (proposal.kind === "overview") {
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
    return { target, hashes, fingerprint, text: result.text, amendmentChoices };
  }

  function replied(entry: InboxEntry, duplicate: boolean): AgentReceipt {
    const { scope, deliveryId } = address(entry);
    const proof = refs.resolve(scope, deliveryId);
    if (proof?.source !== source || proof.id !== entry.id ||
        !isDeepStrictEqual(proof.hashes, entry.turn?.hashes)) return uncertain();
    const clarify = entry.turn?.proposal.kind === "amend" || entry.turn?.proposal.kind === "clarify" || (entry.turn?.hashes.length ?? 0) > 1;
    return { disposition: duplicate ? "duplicate" : clarify ? "ambiguous" : "observed",
      reason: "conversation_sent", stage: "replied", deliveryId };
  }

  async function send(entry: InboxEntry, turn: AgentTurn, day?: () => AgentOverview, allowed?: AgentProgressItem[]): Promise<AgentReceipt> {
    const { scope, deliveryId } = address(entry);
    const probe = turn.state === "unknown";
    if (probe && (!provider.receipt || !probeDue(turn.checks, turn.updatedAt, now()))) return uncertain();
    if (!day && turn.proposal.kind === "overview") day = await prepareDay(entry);
    const ref = entry.message.conversationRef;
    const list = turn.proposal.kind === "progress" || turn.proposal.kind === "amend";
    if (!allowed && config.day && list) allowed = await config.day.visible(ref, progress(ref) ?? []);
    const initial = render(entry, turn.proposal, day, allowed);
    if (initial.fingerprint !== turn.fingerprint || !current(entry) ||
        (!day && await runWithTimeout(5000, () => provider.authorize(initial.target), "authorize") !== true) ||
        !current(entry)) return probe ? uncertain() : withheld();
    if (config.day && list) allowed = await config.day.visible(ref, progress(ref) ?? []);
    const live = render(entry, turn.proposal, day, allowed);
    if (!isDeepStrictEqual(initial, live) || !isDeepStrictEqual(live.hashes, turn.hashes)) return withheld();
    const reserved: AgentTurn = { ...turn, state: "unknown", checks: probe ? turn.checks + 1 : 0, updatedAt: now() };
    const held = store.advance(entry, { state: "decided", turn: reserved });
    // Commit uncertainty first. Never repeat an effect on missing proof.
    const outcome = await runWithTimeout(5000, () => {
      if (!current(held) || render(held, turn.proposal, day, allowed).fingerprint !== turn.fingerprint) return "unknown" as const;
      if (probe) return provider.receipt!(live.target);
      const deliver = () => provider.deliver(Object.freeze({ ...live.target, text: live.text,
        ...(live.amendmentChoices && { amendmentChoices: live.amendmentChoices }) }));
      // The bounded wait can expire before the transport actually settles.
      // Keep that live send ahead of background results on this Router.
      return config.foreground && !entry.message.principal.isBot ? config.foreground(ref, deliver) : deliver();
    }, "conversation transport");
    if (outcome === "not_sent") {
      store.advance(held, { state: "decided", turn: { ...reserved, state: "ready", checks: 0 } });
      return { disposition: "unavailable", reason: "not_sent", stage: "received" };
    }
    if (outcome !== "sent") return uncertain();
    const sent = store.transaction(() => {
      refs.confirm(scope, deliveryId, turn.sequence, turn.hashes);
      return store.advance(held, { state: "closed", turn: { ...reserved, state: "sent", ...(turn.proposal.kind === "amend" && { updatedAt: now() }) } });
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
      if (entry.amendmentPrompt?.length === 0) {
        store.advance(entry, { state: "closed", outcome: withheld() });
        return withheld();
      }
      let items = progress(message.conversationRef);
      if (config.day && items?.length) items = await config.day.visible(message.conversationRef, items);
      const policy = check(message);
      if ((!items && !config.day) || !policy || policy.revision !== policyRevision || policy.assessmentEnabled === false) return withheld();
      if (entry.amendmentPrompt !== undefined) {
        if (entry.state !== "received" || !current(entry)) return withheld();
        return await offer(entry, { kind: "amend" }, items);
      }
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
      return await offer(entry, proposal, items);
    } catch { return uncertain(); }
  }

  async function offer(entry: InboxEntry, proposal: ReplyProposal, items?: AgentProgressItem[]) {
      const { scope, deliveryId } = address(entry);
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
  }
  // Internal only. A positive claim reserves the action before any possible
  // submission. Every subsequent call can obtain evidence for lookup only.
  async function selectAmendment(raw: AmendmentAction, lookup: boolean,
      unused: (message: AgentMessage) => boolean | InboxEntry["amendmentEvent"]): Promise<AmendmentSelection | undefined> {
    try {
      plain(raw);
      const input = structuredClone(raw);
      const { id, principal, conversationRef, occurredAt, inReplyTo, label } = input;
      if (!provider.amendmentIntent || !config.day || roles || !store.controls ||
          !isDeepStrictEqual(input, { kind: "amend", id, principal, conversationRef, occurredAt,
            inReplyTo, label, confirmed: true }) || typeof label !== "string" || !label.trim() ||
          typeof inReplyTo !== "string" || !/^[a-f0-9]{64}$/.test(inReplyTo) ||
          typeof id !== "string" || !id || typeof occurredAt !== "string") return;
      Object.freeze(principal);
      Object.freeze(input);
      const request: AgentMessage = Object.freeze({ id, principal, conversationRef, occurredAt,
        kind: "request", text: label });
      if (!direct(request)) return;
      const grant = check(request, "pre_effect");
      if (!grant || grant.assessmentEnabled === false) return;
      const policy = grant.revision;
      const scope = scopeFor(request, policy);

      function menu() {
        const p = check(request, "pre_effect");
        if (!p || p.revision !== policy || p.assessmentEnabled === false ||
            !(Date.parse(occurredAt) <= Date.parse(now())) || store.controls?.read(source, id)) return;
        const proof = refs.resolve(scope, inReplyTo);
        if (!proof || proof.source !== source || proof.id === id) return;
        const parent = store.read(source, proof.id);
        if (!parent || parent.source !== source || parent.id !== parent.message.id ||
            parent.state !== "closed" || parent.turn?.state !== "sent" ||
            parent.turn.proposal.kind !== "amend" || !parent.amendmentPrompt?.length ||
            parent.policyRevision !== policy || parent.message.conversationRef !== conversationRef ||
            !isDeepStrictEqual(parent.message.principal, principal) || !current(parent) ||
            address(parent).deliveryId !== inReplyTo || !isDeepStrictEqual(proof.hashes, parent.turn.hashes) ||
            !(Date.parse(occurredAt) >= Date.parse(parent.turn.updatedAt)) ||
            !(Date.parse(occurredAt) >= Date.parse(parent.message.occurredAt))) return;
        return parent;
      }

      const parent = menu();
      if (!parent) return;
      const correction = (root: string): AgentMessage => Object.freeze({ kind: "correction", id,
        principal, conversationRef, replyTo: root, text: parent.message.text,
        occurredAt: parent.message.occurredAt });
      const winner = () => refs.consumedBy(scope, inReplyTo);

      function recorded(row: InboxEntry) {
        const b = row.amendmentChoice;
        const consumed = winner();
        if (!b || row.state !== "closed" || row.source !== source || row.id !== id ||
            row.name !== name || row.revision !== revision || row.contract !== config.contract ||
            row.attention !== attention || row.conversation !== provider.name ||
            row.policyRevision !== policy || !isDeepStrictEqual(row.identity, identity) ||
            row.expiresAt !== parent!.expiresAt || row.answer || row.successor ||
            row.amendmentPrompt || row.proposal || row.turn || row.taskId ||
            consumed?.source !== source || consumed.id !== id || b.prompt !== parent!.id ||
            b.deliveryId !== inReplyTo || b.label !== label || b.confirmedAt !== occurredAt ||
            b.confirmed !== true || !Number.isSafeInteger(b.slot) || b.slot < 0 ||
            typeof b.hash !== "string" || parent!.turn!.hashes[b.slot] !== b.hash ||
            !isDeepStrictEqual(row.message, correction(b.root))) return;
        return b;
      }

      function replay(row: InboxEntry): AmendmentSelection | undefined {
        const b = recorded(row);
        if (!b) return;
        return { mode: "lookup", message: correction(b.root), binding: structuredClone(b) };
      }

      const prior = store.read(source, id);
      if (prior) return replay(prior);
      if (lookup || winner()) return;

      function selection(allowed: AgentProgressItem[]) {
        const liveParent = menu();
        if (!liveParent || !isDeepStrictEqual(liveParent, parent)) return;
        const shown = render(liveParent, { kind: "amend" }, undefined, allowed);
        if (shown.fingerprint !== liveParent.turn!.fingerprint ||
            !isDeepStrictEqual(shown.hashes, liveParent.turn!.hashes)) return;
        const lines = shown.amendmentChoices;
        if (!lines) return;
        const index = lines.indexOf(label);
        if (index < 0 || lines.lastIndexOf(label) !== index || lines.length !== shown.hashes.length) return;
        const choices = candidates(liveParent.message, policy, allowed);
        if (!isDeepStrictEqual(choices.map(c => c.hash), shown.hashes)) return;
        const { item, hash } = choices[index];
        const binding: Choice = { prompt: liveParent.id, deliveryId: inReplyTo, label,
          confirmed: true, confirmedAt: occurredAt, slot: index, hash, root: item.localWorkKey,
          taskId: item.taskId, inputVersion: item.inputVersion, phase: item.phase,
          // Keep the displayed wait in the menu hash. The underlying task is still running.
          status: item.parkedObservation ? "RUNNING" : item.status,
          ...(item.attemptId && { attemptId: item.attemptId }),
          ...(item.question && { question: { deliveryId: item.question.deliveryId,
            requestId: item.question.requestId } }) };
        return { target: shown.target, binding };
      }

      const visible = () => config.day!.visible(conversationRef, progress(conversationRef) ?? []);
      const initial = selection(await visible());
      if (!initial || await runWithTimeout(5000, () => provider.authorize(initial.target), "authorize") !== true) return;
      const allowed = structuredClone(await visible());
      return store.transaction((): AmendmentSelection | undefined => {
        const existing = store.read(source, id);
        if (existing) return menu() ? replay(existing) : undefined;
        const chosen = selection(allowed);
        if (!chosen || !isDeepStrictEqual(chosen, initial) || winner()) return;
        const binding = chosen.binding;
        const message = correction(binding.root);
        // The Router checks all event aliases and other source-local action
        // namespaces here while the same SQLite write transaction is held.
        const reservation = unused(message);
        if (!reservation || store.controls?.read(source, id) || store.read(source, id) || winner() ||
            !isDeepStrictEqual(selection(allowed), chosen)) return;
        const pair = reservation === true ? undefined : structuredClone(reservation);
        if (pair && (!store.amendmentEvent || !pair.eventId || !pair.dedupKey ||
            store.amendmentEvent(pair.eventId, pair.dedupKey))) return;
        const row = store.insert({ source, id, identity, message, name, attention, revision,
          policyRevision: policy, conversation: provider.name, expiresAt: parent.expiresAt,
          ...(config.contract && { contract: config.contract }), amendmentChoice: binding,
          ...(pair && { amendmentEvent: pair }) });
        if (!refs.consume(scope, inReplyTo, source, id)) throw Error("Amendment already claimed");
        const saved = store.advance(row, { state: "closed", outcome: {
          disposition: "unavailable", reason: "submission_outcome_uncertain" } });
        if (!isDeepStrictEqual(recorded(saved), binding)) throw Error("Invalid amendment claim");
        const live = () => {
          try {
            const held = store.read(source, id);
            return !!held && held.generation === saved.generation &&
              isDeepStrictEqual(held.amendmentEvent, pair) &&
              (!pair || isDeepStrictEqual(store.amendmentEvent?.(pair.eventId, pair.dedupKey), held)) &&
              isDeepStrictEqual(recorded(held), binding) && isDeepStrictEqual(selection(allowed), chosen);
          } catch { return false; }
        };
        const reauthorize = async () => {
          try {
            if (!live() || await runWithTimeout(5000, () => provider.authorize(chosen.target), "authorize") !== true) return false;
            const fresh = await visible();
            return isDeepStrictEqual(fresh, allowed) && isDeepStrictEqual(selection(fresh), chosen) && live();
          } catch { return false; }
        };
        return { mode: "claimed", message, binding: structuredClone(binding), live, reauthorize };
      });
    } catch { return; }
  }
  return { prepare, current, next, replied, selectAmendment };
}
