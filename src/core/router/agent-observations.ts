import { isDeepStrictEqual } from "node:util";
import { z } from "zod";
import { observationsSchema, stateSchema, type AgentState } from "../../sdk/agent-planning.js";
import type { AgentSubscription } from "../../sdk/agent-sources.js";
import { plain, reservedKey, returnKey, sameEvent, scopedKey, token } from "../../sdk/return-keys.js";
import type { AgentAdapter, AgentMessage } from "../../sdk/super-agent.js";
import type { InboundEvent } from "../../sdk/types.js";
import type { ObservationLink } from "../store/agent-observations.js";
import type { ReturnOrigin } from "../store/return-channels.js";
import type { Store } from "../store/types.js";
import { observationReceipt, parked } from "./agent-observation-wait.js";
import { sameOrigin, storedReturnEvent } from "./return-intake.js";

const selection = z.object({ source: token, thread: token }).strict();
const projection = z.object({ revision: z.number().int().positive().safe(), value: z.string().min(1).max(1024) }).strict();
const observed = "super_agent.observation";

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
  permits(origin: ReturnOrigin, taskId: string, state: AgentState, requireLink = false) {
    if (!requireLink && !state.observations) return true;
    const link = this.store.returns?.links?.byTask(taskId);
    return link?.active === 1 && link.binding === this.grant(origin, state, link);
  }

  private target(link: ObservationLink, occurredAt: string) {
    const { taskId } = link;
    const task = this.store.getTask(taskId);
    const origin = this.store.returns?.destination(taskId);
    // The whole subscription must still be live. Its start also bounds
    // the age of every accepted event, including one replayed after restart.
    const time = Date.parse(occurredAt);
    if (!origin || link.active !== 1 || !(time >= Date.parse(link.openedAt) && time <= Date.parse(this.now())) ||
        !task || task.pendingInputRequestJson || !["OPEN", "RUNNING", "NEEDS_RECONCILE"].includes(task.status)) return;
    const att = task.activeAttemptId && this.store.getAttempt(task.activeAttemptId);
    const wait = att && parked(this.store, att);
    if (wait && att && !observationReceipt(this.store, task, att, wait)) return;
    const context = JSON.parse(task.contextJson);
    if (!this.active(origin.source)?.current(context, taskId, true)) return;
    const state = stateSchema.parse(context.agent);
    if (link.binding !== this.grant(origin, state, link)) return;
    return { origin, state };
  }

  // Recheck the event inside the same transaction that advances the input
  // version. A pending event cannot cross a stop, a human answer or revocation.
  accepts(event: InboundEvent, origin: ReturnOrigin) {
    const { binding, revision, version, route } = event.payload;
    const taskId = token.parse((route as { taskId: unknown }).taskId);
    const link = this.store.returns?.links?.byTask(taskId);
    if (!link || link.binding !== binding) return false;
    const target = this.target(link, event.occurredAt);
    return !!target && sameOrigin(target.origin, origin) &&
      target.state.version === version && isDeepStrictEqual(route, { ...target.state.route, taskId }) &&
      observationsSchema.safeParse([...(target.state.observations ?? []),
        { inputVersion: target.state.version + 1, revision, value: event.rawText }]).success;
  }

  async publish(observer: string, input: InboundEvent): Promise<void> {
    // The SourceHost has already snapshotted and authenticated the selected
    // adapter. Withhold unrelated, stale or invalid observations uniformly.
    const prepared = this.store.transaction(() => {
      const port = this.active(observer)?.observer;
      if (!port || observer !== input.source || input.groupKey || !input.subscriptionKey ||
          [input.eventId, input.dedupKey, input.subscriptionKey].some(reservedKey)) return;
      const link = this.store.returns?.links?.resolve(observer, input.subscriptionKey);
      if (!link) return;
      const eventId = returnKey(["axon.observation.event.v1", observer, input.eventId]);
      const dedupKey = returnKey(["axon.observation.dedup.v1", observer, input.dedupKey ?? input.eventId]);
      const prior = this.store.getEventById(eventId) ?? this.store.getEventByDedupKey(dedupKey);
      if (prior && (prior.eventId !== eventId || prior.routingStatus !== "PENDING")) return;
      const target = this.target(link, input.occurredAt);
      if (!target) return;
      const { origin, state } = target;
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
      // A crash between durable receipt and routing can leave a pending row.
      // Only an identical projection from the reselected source may resume it.
      if (prior && (!sameOrigin(origin, this.store.returns?.origin(eventId)) ||
          !sameEvent(event, storedReturnEvent(prior)))) return;
      if (this.accepts(event, origin)) return { event, origin };
    });
    if (prepared) await this.ingest(prepared.event, prepared.origin);
  }
}
