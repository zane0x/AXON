import type { InboundEvent, ReturnChannel, ReturnEmit, ReturnIdentity, ReturnIntake, ReturnRoutingReceipt,
  ReturnTarget, TaskPlan, WorkPlugin } from "../../sdk/index.js";
import { agentAdapter, type AgentChannel, type AgentAdapter } from "../../sdk/super-agent.js";
import { commandAdapter, type CommandAdapter, type CommandChannel } from "../../sdk/return-commands.js";
import { prepareReturnEvent, sameEvent, scopedKey, token } from "../../sdk/return-keys.js";
import type { PendingReturn, ReturnOrigin, ReturnStore } from "../store/return-channels.js";
import type { Store } from "../store/types.js";
import { privateTask, sameOrigin, storedReturnEvent } from "./return-intake.js";
import { currentReply } from "./return-reply.js";
import type { VerificationFollowUps } from "./verification-follow-up.js";

type Pinned = ReturnChannel & { current(): boolean; commands?: CommandAdapter; agent?: AgentAdapter };
const unknown = (): ReturnRoutingReceipt => ({ routingStatus: "UNKNOWN" });
type Inspection = Exclude<ReturnRoutingReceipt, { routingStatus: "UNKNOWN" }> | "pending" | undefined;

function pin(list: readonly ReturnChannel[], channel: ReturnChannel, index: number): Pinned {
  const { source, principalId, revision, start, stop, authorize, deliver, receipt } = channel;
  const commands = (channel as CommandChannel)[commandAdapter];
  const agent = (channel as AgentChannel)[agentAdapter];
  if (agent && commands) throw new Error();
  [source, principalId, revision].forEach(value => token.parse(value));
  if ([start, authorize, deliver].some(fn => typeof fn !== "function") ||
      [stop, receipt].some(fn => fn !== undefined && typeof fn !== "function")) throw new Error();
  return {
    source, principalId, revision, commands, agent,
    start: start.bind(channel), stop: stop?.bind(channel), authorize: authorize.bind(channel),
    deliver: deliver.bind(channel), receipt: receipt?.bind(channel),
    current: () => list[index] === channel && list.filter(c => c.source === source).length === 1 &&
      source === channel.source && principalId === channel.principalId && revision === channel.revision &&
      start === channel.start && stop === channel.stop && authorize === channel.authorize &&
      deliver === channel.deliver && receipt === channel.receipt &&
      (!commands || commands.current()),
  };
}

export class ReturnHost {
  private readonly channels = new Map<string, Pinned>();
  private readonly started: Pinned[] = [];
  private readonly busy = new Map<string, Promise<void>>();
  private readonly intake = new Set<Promise<unknown>>();
  private readonly outbox: ReturnStore;
  private live = false;
  private failed = false;
  private closing?: Promise<void>;

  constructor(private readonly store: Store, list: readonly ReturnChannel[],
      private readonly ingest: (event: InboundEvent, origin: ReturnOrigin) => Promise<{ duplicate: boolean }>,
      private readonly pluginFor: (name: string) => WorkPlugin | undefined,
      private readonly now: () => string, private readonly followUps: VerificationFollowUps) {
    if (!store.returns) throw new Error("Return channels require durable bindings and receipts");
    this.outbox = store.returns;
    try {
      if (!Array.isArray(list) || !list.length) throw new Error();
      for (const [index, channel] of list.entries()) {
        const pinned = pin(list, channel, index);
        if (!pinned.current()) throw new Error();
        this.channels.set(pinned.source, pinned);
      }
    } catch {
      throw new Error("Invalid or ambiguous return channels");
    }
  }

  configured(identity: ReturnIdentity): boolean {
    const c = this.channels.get(identity.source);
    return !this.closing && !this.failed && !!c && c.principalId === identity.principalId &&
      c.revision === identity.revision && c.current();
  }

  async start(): Promise<void> {
    if (this.started.length || this.closing) throw new Error("Return channels already started or closed");
    try { await this.open(); }
    catch (error) {
      // A channel may already have retained its callbacks before a later
      // channel failed. None of them can admit or read after failed startup.
      this.failed = true;
      this.live = false;
      throw error;
    }
  }

  private async open(): Promise<void> {
    for (const c of this.channels.values()) {
      if (!this.configured(c)) throw new Error("Return channel changed");
      this.started.push(c);
      const track = <T>(work: Promise<T>) => {
        this.intake.add(work);
        const done = () => this.intake.delete(work);
        void work.then(done, done);
        return work;
      };
      const emit: ReturnEmit = (input, ref) => track(this.admit(c, input, ref));
      const intake: ReturnIntake = {
        submit: (input, ref) => track(this.route(c, input, ref, false)),
        lookup: (input, ref) => track(this.route(c, input, ref, true)),
      };
      try {
        Object.freeze(intake);
        if (c.agent) {
          await c.agent.start(intake, (ref, relation) => {
            if (!this.active(c)) return;
            const origin = { ...c, conversationRef: token.parse(ref) };
            const id = this.store.findActiveTaskIdBySubscription("event_key", scopedKey(origin, relation));
            if (!id || !sameOrigin(origin, this.outbox.destination(id))) return;
            const task = this.store.getTask(id);
            if (!task || task.pluginName !== c.agent!.work.name || !["OPEN", "RUNNING", "WAITING_INPUT",
              "DISPATCHING", "NEEDS_RECONCILE"].includes(task.status)) return;
            return { taskId: id, context: JSON.parse(task.contextJson) };
          });
        } else await c.start(emit, intake);
      } catch { throw new Error("Return channel startup failed"); }
    }
    if (![...this.channels.values()].every(c => this.configured(c))) throw new Error("Return channel changed");
    this.live = true;
    await this.flush();
  }

  private async admit(c: Pinned, input: InboundEvent, ref: string): Promise<void> {
    try {
      if (c.commands) {
        if ((await this.route(c, input, ref, false)).routingStatus === "UNKNOWN") throw new Error();
        return;
      }
      const { source, principalId, revision } = c;
      const origin = { source, principalId, revision, conversationRef: token.parse(ref) };
      const event = prepareReturnEvent(input, origin);
      await Promise.resolve();
      if (!this.configured(c)) throw new Error();
      await this.ingest(event, origin);
    } catch {
      throw new Error("Return channel intake failed");
    }
  }

  private active(c: Pinned) {
    return this.started.includes(c) && this.configured(c) &&
      (!c.commands || this.pluginFor(c.commands.work.name) === c.commands.work) &&
      (!c.agent || this.pluginFor(c.agent.work.name) === c.agent.work);
  }

  // Only the selected channel may invoke this planner. Never fall through to
  // ordinary event matching if the paired adapter is missing after a restart.
  agent(origin: ReturnOrigin) {
    const c = this.channels.get(origin.source);
    if (!origin.agentPlugin && !c?.agent) return;
    if (!c?.agent || !this.configured(origin) || !this.active(c) || c.agent.work.name !== origin.agentPlugin) throw new Error("Agent unavailable");
    return c.agent;
  }

  // A queued command can outlive its grant or its selected domain. Reuse
  // the original registration check with the actual durable task binding.
  permitsStart(taskId: string, plugin: WorkPlugin | undefined, scope: TaskPlan["authScope"]): boolean {
    const id = this.outbox.rootEventId(taskId);
    const origin = id && this.outbox.origin(id);
    if (!origin || origin.rootTaskId !== taskId || !this.configured(origin)) return false;
    if (origin.agentPlugin) return this.agent(origin)?.work === plugin;
    if (!origin.commandPlugin) return true;
    const channel = this.channels.get(origin.source);
    const row = this.store.getEventById(id);
    if (!channel?.commands || !row || channel.commands.work !== plugin ||
        !channel.commands.permitsScope(scope)) return false;
    const receipt = this.inspect(channel, storedReturnEvent(row), origin, true);
    return !!receipt && receipt !== "pending" && receipt.routingStatus === "ROUTED" && receipt.taskId === taskId;
  }

  // Use both unique indices, the complete stored event and the actual binding.
  // Neither a successful ingest nor the winner of a concurrent flight is proof.
  private inspect(c: Pinned, event: InboundEvent, origin: ReturnOrigin, duplicate: boolean): Inspection {
    if (!this.active(c)) throw new Error();
    const row = this.store.getEventById(event.eventId);
    const byKey = event.dedupKey ? this.store.getEventByDedupKey(event.dedupKey) : undefined;
    const alias = this.store.getEventByDedupKey(event.eventId);
    if ((alias && alias.eventId !== event.eventId) ||
        (event.dedupKey && event.dedupKey !== event.eventId && this.store.getEventById(event.dedupKey))) throw new Error();
    if (!row && !byKey) return;
    const bound = this.outbox.origin(event.eventId);
    if (!row || !bound || !sameOrigin(origin, bound) || bound.commandPlugin !== origin.commandPlugin ||
        bound.agentPlugin !== origin.agentPlugin ||
        (event.dedupKey && byKey?.eventId !== row.eventId) || !sameEvent(event, storedReturnEvent(row))) throw new Error();
    if (row.routingStatus === "PENDING") {
      if (row.taskId || bound.rootTaskId) throw new Error();
      return "pending";
    }
    const { taskId, routingStatus } = row;
    if (routingStatus === "IGNORED" && !bound.rootTaskId) {
      c.commands?.resolve(event, origin.conversationRef);
      if (this.active(c)) return { routingStatus, duplicate };
    }
    if (routingStatus === "ROUTED" && taskId && privateTask(taskId) && sameOrigin(bound, this.outbox.destination(taskId))) {
      const task = this.store.getTask(taskId);
      if (!task || task.taskId !== taskId || (bound.rootTaskId && bound.rootTaskId !== taskId) ||
          (c.agent && task.pluginName !== c.agent.work.name) ||
          (c.commands && (bound.rootTaskId !== taskId || task.pluginName !== c.commands.work.name))) throw new Error();
      c.commands?.resolve(event, origin.conversationRef, taskId);
      if (this.active(c)) return { routingStatus, taskId, duplicate };
    }
    throw new Error();
  }

  private async route(c: Pinned, input: InboundEvent, ref: string, readOnly: boolean): Promise<ReturnRoutingReceipt> {
    try {
      const { source, principalId, revision } = c;
      const origin = { source, principalId, revision, conversationRef: token.parse(ref), commandPlugin: c.commands?.work.name, agentPlugin: c.agent?.work.name };
      const event = prepareReturnEvent(input, origin, true);
      await Promise.resolve();
      const previous = this.inspect(c, event, origin, true);
      if (previous && previous !== "pending") return previous;
      if (readOnly) return unknown();
      c.commands?.resolve(event, ref);
      if (!this.active(c)) return unknown();
      const result = await this.ingest(structuredClone(event), origin);
      const committed = this.inspect(c, event, origin, result.duplicate);
      return committed && committed !== "pending" ? committed : unknown();
    } catch { return unknown(); }
  }

  // The persisted origin selects a single registered planner. Re-read the
  // host grant before every synchronous domain callback and at commit.
  command(event: InboundEvent, origin: ReturnOrigin) {
    const channel = this.channels.get(origin.source);
    const adapter = channel?.commands;
    if (!adapter && origin.commandPlugin === undefined) return;
    if (!channel || !adapter || adapter.work.name !== origin.commandPlugin) throw new Error();
    const local = () => {
      if (this.inspect(channel, event, origin, true) !== "pending") throw new Error();
      const input = adapter.resolve(event, origin.conversationRef);
      if (!this.active(channel)) throw new Error();
      return input;
    };
    return {
      work: adapter.work, check: local,
      checkPlan: (plan: TaskPlan) =>
        adapter.checkPlan(event, origin.conversationRef, plan),
      matches: () => adapter.domain.matches(local()) === true,
      group: () => adapter.domain.deriveGroupKey(local()),
      plan: () => structuredClone(adapter.domain.createInitialPlan(local())),
    };
  }

  async flush(): Promise<void> {
    if (!this.live) return;
    const work: Promise<void>[] = [];
    for (const row of this.outbox.pending()) {
      const id = row.deliveryId;
      if (this.busy.has(id)) continue;
      // Acquire before calling even the first policy hook. Reentrant flushes
      // skip active calls instead of joining a promise that can depend on them.
      const send = Promise.resolve().then(() => this.send(row))
        .catch(() => { /* Malformed state or adapter failure never selects another path. */ })
        .finally(() => this.busy.delete(id));
      this.busy.set(id, send);
      work.push(send);
    }
    await Promise.all(work);
  }

  private async send(row: PendingReturn): Promise<void> {
    const { source, principalId, revision, conversationRef, taskId, attemptId, inputVersion, kind, deliveryId } = row;
    const target: ReturnTarget = Object.freeze({
      source, principalId, revision, conversationRef, taskId, attemptId, inputVersion, kind, deliveryId,
    });
    const check = () => {
      const reply = currentReply(this.store, row, target, this.followUps);
      if (reply === "expired") this.outbox.resolve(row, reply, this.now());
      return typeof reply === "object" ? reply : undefined;
    };
    if (!this.live || !check() || !this.configured(row)) return;
    const destination = this.outbox.destination(taskId);
    if (!destination) return;
    const agent = this.agent(destination);
    const permitted = () => {
      if (!agent) return true;
      const task = this.store.getTask(taskId);
      return !!task && (!this.followUps.enabled(taskId) || this.followUps.verificationBound(task)) &&
        agent.current(JSON.parse(task.contextJson), taskId);
    };
    if (!permitted()) return;
    const channel = this.channels.get(source)!;
    if (row.state === "unknown" && !channel.receipt) return;
    const authorized = await channel.authorize(target);
    if (!this.live || !this.configured(row)) return;
    if (authorized !== true) {
      if (kind === "review_required" && authorized === false) this.outbox.resolve(row, "expired", this.now());
      return;
    }
    const reply = check();
    if (!reply || !permitted()) return;
    if (row.state === "ready" && !this.outbox.reserve(row)) return;
    const outcome = row.state === "unknown"
      ? await channel.receipt!(target)
      : await channel.deliver(Object.freeze(reply));
    // Only these two literal adapter responses can resolve an uncertain call.
    if (outcome === "sent" || outcome === "not_sent") {
      const generation = row.state === "ready" ? row.generation + 1 : row.generation;
      const stale = kind === "review_required" && outcome === "not_sent" &&
        currentReply(this.store, row, target, this.followUps) === "expired";
      this.outbox.resolve({ ...row, generation, state: "unknown" }, stale ? "expired" : outcome, this.now());
    }
  }

  stop(): Promise<void> {
    this.live = false;
    return this.closing ??= Promise.resolve().then(async () => {
      let failed = false;
      for (const channel of this.started.reverse()) {
        try { await channel.stop?.(); } catch { failed = true; }
      }
      await Promise.allSettled([...this.intake, ...this.busy.values()]);
      if (failed) throw new Error("Return channel shutdown failed");
    });
  }
}
