import { isDeepStrictEqual } from "node:util";
import { z } from "zod";
import { AttemptAcceptMessageSchema, AttemptQueryResponseMessageSchema } from "../../protocol/index.js";
import { observationsSchema, stateSchema, type AgentState } from "../../sdk/agent-planning.js";
import { followKey, observationSelection as selection } from "../../sdk/agent-access.js";
import type { AgentSubscription } from "../../sdk/agent-sources.js";
import { plain, reservedKey, returnKey, sameEvent, scopedKey, token } from "../../sdk/return-keys.js";
import type { AgentAdapter, AgentMessage } from "../../sdk/super-agent.js";
import type { InboundEvent } from "../../sdk/types.js";
import type { ObservationLink } from "../store/agent-observations.js";
import type { ReturnOrigin } from "../store/return-channels.js";
import type { AttemptRecord, Store } from "../store/types.js";
import { observationReceipt, parked } from "./agent-observation-wait.js";
import { runningAssignment } from "./agent-originals.js";
import { recordPendingEvent, sameOrigin, storedReturnEvent } from "./return-intake.js";

const projection = z.object({ revision: z.number().int().positive().safe(), value: z.string().min(1).max(1024) }).strict();
const observed = "super_agent.observation";

function fingerprint(att: AttemptRecord, event: InboundEvent) {
  return returnKey(["axon.observation.handoff.v1", att.attemptId, att.workerId, att.taskId, att.packetJson,
    JSON.stringify([event.eventId, event.dedupKey, event.source, event.kind, event.subscriptionKey,
      event.groupKey, event.occurredAt, event.rawText, event.payload])]);
}

// A private source grants a relation through the exact original input. Its
// existing subscription and origin remain the only way to address the task.
export class ObservationLinks {
  constructor(private readonly store: Store, private readonly now: () => string,
      private readonly active: (label: string) => AgentAdapter | undefined,
      private readonly ingest: (event: InboundEvent, origin: ReturnOrigin) => Promise<unknown>) {}

  private grant(origin: ReturnOrigin, state: AgentState, link: ObservationLink) {
    const { source, principalId, conversationRef } = origin;
    const { taskId, observer, thread, openedAt } = link;
    const owner = this.active(source), peer = this.active(observer), port = peer?.observer;
    const { scope, surface } = state.route;
    if (!surface || source === observer || !owner || !peer || owner.work !== peer.work || !port?.current()) return;
    const grant = peer.observerGrant?.(thread, scope, openedAt);
    if (!grant || port.authorize(Object.freeze({ source, principalId, conversationRef, scope, observer, thread })) !== true) return;
    return returnKey(["axon.observation.link.v1", taskId, observer, thread, openedAt, grant, port.revision,
      source, principalId, conversationRef, JSON.stringify(state.route)]);
  }

  // Called inside root admission, before any assignment or task-created trigger.
  // A conflict, unavailable observer or changed grant rolls the whole transaction back.
  admit(taskId: string, key: unknown) {
    const returns = this.store.returns!, inbox = returns.inbox;
    const origin = returns.destination(taskId), task = this.store.getTask(taskId);
    if (!origin || !task || !inbox || !returns.links) throw Error("Observation storage unavailable");
    const state = stateSchema.parse(JSON.parse(task.contextJson).agent);
    const root = inbox.read(origin.source, state.route.localWorkKey);
    if (root?.state !== "submitting" || root.message.kind !== "request" || root.message.inReplyTo ||
        root.revision !== origin.revision || root.message.conversationRef !== origin.conversationRef ||
        root.message.principal.actorId !== origin.principalId || root.policyRevision !== state.route.policyRevision ||
        !state.route.surface || state.route.ownership !== "router" || state.version !== 1) {
      throw Error("Missing private follow request");
    }
    const requested = selection.parse(root.follow ?? root.message.follow);
    const link = { taskId, observer: requested.source, thread: requested.thread, openedAt: this.now(), active: 1, binding: "" };
    const binding = this.grant(origin, state, link);
    if (key !== followKey(requested) || !binding || !returns.links.add({ ...link, binding })) {
      throw Error("Requested observation unavailable");
    }
    inbox.advance(root, { state: "routed", taskId });
  }

  subscription(source: string, message: AgentMessage, request: AgentSubscription, drop: boolean): boolean {
    return this.store.transaction(() => {
      const { source: observer, thread } = selection.parse(request);
      const returns = this.store.returns!, links = returns.links;
      const root = returns.inbox?.read(source, message.id);
      if (!links || root?.state !== "routed" || !root.taskId || !isDeepStrictEqual(root.message, message)) return false;
      const { taskId } = root;
      const origin = returns.destination(taskId);
      const task = this.store.getTask(taskId);
      if (!task || !origin || origin.source !== source || origin.conversationRef !== message.conversationRef ||
          origin.principalId !== message.principal.actorId || origin.revision !== root.revision) return false;
      const previous = links.byTask(taskId);
      if (previous && (previous.observer !== observer || previous.thread !== thread)) return false;
      // Removal needs no ongoing cooperation from the observer.
      if (drop) return !!previous && links.drop(taskId, previous.binding);
      if (!this.active(source)?.current(JSON.parse(task.contextJson), taskId, true)) return false;
      const state = stateSchema.parse(JSON.parse(task.contextJson).agent);
      if (state.route.localWorkKey !== message.id || state.route.policyRevision !== root.policyRevision) return false;
      const link = previous ?? { taskId, observer, thread, openedAt: this.now(), active: 1, binding: "" };
      const binding = this.grant(origin, state, link);
      return !!binding && link.active === 1 && (previous ? previous.binding === binding : links.add({ ...link, binding }));
    });
  }

  // Reauthorize use of accepted facts independently of receiving a new one.
  // Called after the ordinary admission checks, without recursing into them.
  permits(origin: ReturnOrigin, taskId: string, state: AgentState, requireLink = false, follow?: unknown) {
    if (!requireLink && !state.observations) return true;
    const link = this.store.returns?.links?.byTask(taskId);
    return link?.active === 1 &&
      (follow === undefined || follow === followKey({ source: link.observer, thread: link.thread })) &&
      link.binding === this.grant(origin, state, link);
  }

  private target(link: ObservationLink, occurredAt: string, receiving = false) {
    const { taskId } = link;
    const task = this.store.getTask(taskId);
    const origin = this.store.returns?.destination(taskId);
    // The whole subscription must still be live. Its start also bounds
    // the age of every accepted event, including one replayed after restart.
    const time = Date.parse(occurredAt);
    if (!origin || link.active !== 1 || !(time >= Date.parse(link.openedAt) && time <= Date.parse(this.now())) ||
        !task || task.pendingInputRequestJson || (!["OPEN", "RUNNING", "NEEDS_RECONCILE"].includes(task.status) &&
          !(receiving && task.status === "DISPATCHING"))) return;
    const att = task.activeAttemptId && this.store.getAttempt(task.activeAttemptId);
    const wait = att && parked(this.store, att);
    if (wait && att && !observationReceipt(this.store, task, att, wait)) return;
    const context = JSON.parse(task.contextJson);
    if (context.reworkPlan || !this.active(origin.source)?.current(context, taskId, true)) return;
    const state = stateSchema.parse(context.agent);
    if (link.binding !== this.grant(origin, state, link)) return;
    return { origin, state, task, att };
  }

  // An interruption leaves the event pending. Never report a failed drain
  // as a failed Worker acknowledgement or infer acceptance from inventory.
  async drain(attemptId: string) {
    try {
      const held = this.store.returns?.links?.handoff(attemptId);
      if (!held?.confirmation) return;
      const row = this.store.getEventById(held.eventId);
      const origin = this.store.returns?.origin(held.eventId);
      if (!origin?.agentPlugin || origin.rootTaskId || !row || row.taskId || row.routingStatus !== "PENDING" ||
          row.kind !== observed || !row.dedupKey || this.store.getEventByDedupKey(row.dedupKey)?.eventId !== row.eventId) return;
      const event = storedReturnEvent(row);
      if (event.payload.handoff === attemptId && this.accepts(event, origin)) await this.ingest(event, origin);
    } catch { /* The next confirmed reconnect or source selection rechecks the journal. */ }
  }

  async selected(observer: string) {
    for (const id of this.store.returns?.links?.pending(observer) ?? []) await this.drain(id);
  }

  private fits(state: AgentState, event: InboundEvent) {
    return observationsSchema.safeParse([...(state.observations ?? []),
      { inputVersion: state.version + 1, revision: event.payload.revision, value: event.rawText }]).success;
  }

  // Recheck the event inside the same transaction that advances the input
  // version. A pending event cannot cross a stop, a human answer or revocation.
  accepts(event: InboundEvent, origin: ReturnOrigin) {
    const { binding, version, route, handoff } = event.payload;
    const taskId = token.parse((route as { taskId: unknown }).taskId);
    const link = this.store.returns?.links?.byTask(taskId);
    if (!link || link.binding !== binding) return false;
    const target = this.target(link, event.occurredAt);
    if (!target || !sameOrigin(target.origin, origin) || target.origin.agentPlugin !== origin.agentPlugin ||
        target.state.version !== version || !isDeepStrictEqual(route, { ...target.state.route, taskId }) ||
        !this.fits(target.state, event)) return false;
    if (handoff === undefined) return true;
    const { task, att } = target;
    if (!att || att.attemptId !== handoff || !runningAssignment(this.store, task, handoff, version)) return false;
    const held = this.store.returns?.links?.handoff(handoff);
    const receipt = held?.confirmation && this.store.getMessage(held.confirmation);
    if (!receipt || receipt.direction !== "inbound" || receipt.deliveryState !== "processed" ||
        receipt.workerId !== att.workerId || receipt.attemptId !== handoff || receipt.taskId !== taskId ||
        held.eventId !== event.eventId || held.fingerprint !== fingerprint(att, event)) return false;
    const msg = (receipt.msgType === "attempt.accept" ? AttemptAcceptMessageSchema : AttemptQueryResponseMessageSchema)
      .strict().parse(JSON.parse(receipt.payloadJson));
    const request = this.store.getMessage(msg.inReplyTo);
    if (msg.type !== receipt.msgType || msg.messageId !== held.confirmation || msg.executionHandle !== handoff ||
        msg.attemptId !== handoff || request?.direction !== "outbound" || request.deliveryState !== "processed" ||
        request.attemptId !== handoff || request.taskId !== taskId || request.workerId !== att.workerId) return false;
    return msg.type === "attempt.accept"
      ? msg.accepted && msg.taskId === taskId && request.msgType === "attempt.assign" &&
        isDeepStrictEqual(JSON.parse(request.payloadJson).packet, JSON.parse(att.packetJson))
      : msg.querySupported && msg.found && msg.state === "running" && msg.inputVersion === version &&
        request.msgType === "attempt.query" && JSON.parse(request.payloadJson).queryId === msg.queryId;
  }

  async publish(observer: string, input: InboundEvent): Promise<void> {
    // The SourceHost has already snapshotted and authenticated the selected
    // adapter. Withhold unrelated, stale or invalid observations uniformly.
    const prepared = this.store.transaction(() => {
      const port = this.active(observer)?.observer;
      if (!port || observer !== input.source || input.groupKey || !input.subscriptionKey ||
          [input.eventId, input.dedupKey, input.subscriptionKey].some(reservedKey)) return;
      const links = this.store.returns?.links;
      const link = links?.resolve(observer, input.subscriptionKey);
      if (!link || !links) return;
      const eventId = returnKey(["axon.observation.event.v1", observer, input.eventId]);
      const dedupKey = returnKey(["axon.observation.dedup.v1", observer, input.dedupKey ?? input.eventId]);
      const prior = this.store.getEventById(eventId) ?? this.store.getEventByDedupKey(dedupKey);
      if (prior && (prior.eventId !== eventId || prior.routingStatus !== "PENDING")) return;
      const target = this.target(link, input.occurredAt, true);
      if (!target) return;
      const { origin, state, task, att } = target;
      const early = task.status === "DISPATCHING";
      if (early && (!att || prior || links.handoff(att.attemptId))) return;
      const raw = port.project(structuredClone(input));
      if (!raw) return;
      plain(raw);
      const fact = projection.safeParse(raw);
      if (!fact.success) return;
      const { revision, value } = fact.data;
      const event: InboundEvent = {
        eventId, dedupKey, source: origin.source, occurredAt: input.occurredAt, kind: observed,
        subscriptionKey: scopedKey(origin, state.route.relationKey), rawText: value,
        payload: { route: { ...state.route, taskId: link.taskId }, binding: link.binding, revision, version: state.version },
      };
      if (early && att) {
        // Only the bounded projection crosses this boundary. Leave the task,
        // assignment, input index and Worker entirely untouched until confirmed.
        const current = links.resolve(observer, input.subscriptionKey);
        const fresh = current && this.target(current, input.occurredAt, true);
        if (!fresh || current.binding !== link.binding || fresh.task.status !== "DISPATCHING" ||
            fresh.task.activeAttemptId !== att.attemptId || !isDeepStrictEqual(fresh.state, state) ||
            !this.fits(state, event) ||
            !this.active(origin.source)?.access(event, origin.conversationRef, this.store.returns?.inbox, this.now())) return;
        event.payload.handoff = att.attemptId;
        recordPendingEvent(this.store, event, this.now(), origin);
        links.hold(att.attemptId, eventId, fingerprint(att, event));
        return;
      }
      // A crash between durable receipt and routing can leave a pending row.
      // Only an identical projection from the reselected source may resume it.
      if (prior && (!sameOrigin(origin, this.store.returns?.origin(eventId)) ||
          !sameEvent(event, storedReturnEvent(prior)))) return;
      if (this.accepts(event, origin)) return { event, origin };
    });
    if (prepared) await this.ingest(prepared.event, prepared.origin);
  }
}
