import { correctionRequest, correctionVersion, correctionAccepted } from "./agent-amendments.js";
import { PrivateAlerts } from "./agent-alerts.js";
import { answerMailbox } from "./agent-answers.js";
import type { AnswerBinding } from "../store/agent-inbox.js";
import { privateDay, type DayHealth } from "./agent-day.js";
import type { AgentAlertAction, AgentAlertEvent } from "../../sdk/agent-alerts.js";
import { observationReceipt, observationVerdict, parked, recordedWait, transferAck, waitingFor, type RecordedTransfer } from "./agent-observation-wait.js";
import { privateTransfers, transferEpoch, type TransferPort } from "./agent-transfers.js";
import { transferMaterial } from "../store/agent-transfers.js";
import { ObservationLinks } from "./agent-observations.js";
import { createHash } from "node:crypto";
import type { PreviousReport, ReportRef } from "../../sdk/agent-access.js";
import { clarifiedWords, digestPreviousSchema, previousSchema, stateSchema, type AgentState } from "../../sdk/agent-planning.js";
import { scanEvidence } from "./agent-scan.js";
import { readerProgress } from "../../sdk/agent-reader-progress.js";
import type { ProgressDetail } from "../../sdk/progress-observer.js";
import { privateActions, type CancelPrivate } from "./agent-withdrawal.js";
import { ownsHistory, routerBinding } from "./agent-ownership.js";
import { failed, rejected, retryPending } from "./agent-day-facts.js";
import { completeOriginals, original, runningAssignment } from "./agent-originals.js";
import { isDeepStrictEqual } from "node:util";
import type { AgentReportRequest, AgentReport } from "../../sdk/agent-attention.js";
import type { AgentMessage, AgentReceipt } from "../../sdk/super-agent.js";
import type { SuperAgentScopedKeys } from "../../sdk/super-agent-intake.js";
import { AgentDigests, readReceipt } from "./agent-digests.js";
import { reportRequest, returnTarget, verifiedReport } from "./agent-reports.js";
import type { InboundEvent, ReturnChannel, ReturnEmit, ReturnIdentity, ReturnIntake, ReturnRoutingReceipt,
  ReturnTarget, TaskPlan, WorkPlugin } from "../../sdk/index.js";
import { agentAdapter, type AgentChannel, type AgentAdapter } from "../../sdk/super-agent.js";
import { commandAdapter, type CommandAdapter, type CommandChannel } from "../../sdk/return-commands.js";
import { deriveReturnEventId, plain, prepareReturnEvent, sameEvent, scopedKey, token } from "../../sdk/return-keys.js";
import type { PendingReturn, ReturnOrigin, ReturnStore } from "../store/return-channels.js";
import type { AttemptAppendInputMessage } from "../../protocol/index.js";
import type { EventRecord, NotificationStatus, Store, TaskRecord } from "../store/types.js";
import { privateTask, sameOrigin, storedReturnEvent } from "./return-intake.js";
import { agentProgress, describeProgress } from "./agent-progress.js";
import { currentReply } from "./return-reply.js";
import type { VerificationFollowUps } from "./verification-follow-up.js";

type Pinned = ReturnChannel & { current(): boolean; commands?: CommandAdapter; agent?: AgentAdapter; alerts?: PrivateAlerts;
  answers?: ReturnType<typeof answerMailbox> };
const unknown = (): ReturnRoutingReceipt => ({ routingStatus: "UNKNOWN" });
type Inspection = Exclude<ReturnRoutingReceipt, { routingStatus: "UNKNOWN" }> | "pending" | undefined;

// Freshness controls disclosure, independently of the original admission,
// actor and artifact checks that are also mandatory for receipt lookups.
function freshResult(agent: AgentAdapter, taskId: string, state: AgentState) {
  return !state.observations?.length || observationVerdict(taskId, state, agent.satisfiesObservation);
}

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
      (!commands || commands.current()) && (!agent || agent.sourceCurrent()),
  };
}

export class ReturnHost {
  private readonly channels = new Map<string, Pinned>();
  private readonly started: Pinned[] = [];
  private readonly busy = new Map<string, Promise<void>>();
  private readonly intake = new Set<Promise<unknown>>();
  private readonly outbox: ReturnStore;
  readonly observations: ObservationLinks;
  private readonly digests?: AgentDigests;
  private live = false;
  private failed = false;
  private closing?: Promise<void>;

  constructor(private readonly store: Store, list: readonly ReturnChannel[],
      private readonly ingest: (event: InboundEvent, origin: ReturnOrigin) => Promise<{ duplicate: boolean }>,
      private readonly pluginFor: (name: string) => WorkPlugin | undefined,
      private readonly now: () => string, private readonly followUps: VerificationFollowUps,
      private readonly cancelPrivate: CancelPrivate, private readonly serverInstanceId: string,
      private readonly health: DayHealth,
      private readonly recheckProgress: (taskId: string, ownerId: string, instanceId: string) => boolean,
      private readonly transferPort: TransferPort,
      private readonly releaseWaitQuery: (taskId: string, attemptId: string, version: number) => void) {
    if (!store.returns) throw new Error("Return channels require durable bindings and receipts");
    this.outbox = store.returns;
    this.observations = new ObservationLinks(store, now, source => {
      const c = this.channels.get(source);
      return c && this.active(c) ? c.agent : undefined;
    }, ingest);
    if (this.outbox.digests) {
      this.digests = new AgentDigests(this.outbox.digests, now, (row, purpose) => this.currentResult(row, "pending", purpose),
        async target => this.channels.get(target.source)!.authorize(target));
    }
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

  private track<T>(work: Promise<T>) {
    this.intake.add(work);
    const done = () => this.intake.delete(work);
    void work.then(done, done);
    return work;
  }

  private async open(): Promise<void> {
    for (const c of this.channels.values()) {
      if (!this.configured(c)) throw new Error("Return channel changed");
      this.started.push(c);
      const track = this.track.bind(this);
      const emit: ReturnEmit = (input, ref) => track(this.admit(c, input, ref));
      const intake: ReturnIntake = {
        submit: (input, ref) => track(this.route(c, input, ref, false)),
        lookup: (input, ref) => track(this.route(c, input, ref, true)),
      };
      try {
        Object.freeze(intake);
        if (c.agent) {
          if (c.agent.boundedReceipts && !this.digests) throw new Error();
          const rules = this.outbox.digests?.alerts;
          const occupied = (id: string, ref: string) => !!this.outbox.inbox?.read(c.source, id) ||
            !!this.outbox.inbox?.controls?.read(c.source, id) ||
            !!this.store.getEventById(deriveReturnEventId(c, c.agent!.eventId(id, ref)));
          if (c.agent.alerts) {
            if (!rules || !c.agent.attention) throw Error("Missing private alert store");
            c.alerts = new PrivateAlerts(rules, c.source, c.agent.alerts, c.agent.attention, {
              now: this.now, active: target => this.active(c) && (!target || this.configured(target)),
              authorize: c.authorize, flush: () => this.flush(),
              occupied,
              evidence: (target, digestId) => this.alertEvidence(c, target, digestId),
            });
          }
          await c.agent.start(intake, (ref, relation) => {
            if (!this.active(c)) return;
            const origin = { ...c, conversationRef: token.parse(ref) };
            const id = this.store.findActiveTaskIdBySubscription("event_key", scopedKey(origin, relation));
            if (!id || !sameOrigin(origin, this.outbox.destination(id)) || !this.permitsAgent(id)) return;
            const task = this.store.getTask(id);
            if (!task || task.pluginName !== c.agent!.work.name || !["OPEN", "RUNNING", "WAITING_INPUT",
              "DISPATCHING", "NEEDS_RECONCILE"].includes(task.status)) return;
            return { taskId: id, context: JSON.parse(task.contextJson) };
          }, {
            recheckProgress: (id, owner, instance) => {
              const origin = this.outbox.destination(id);
              return !!origin && this.active(c) && this.agent(origin) === c.agent &&
                this.recheckProgress(id, owner, instance);
            },
            day: c.agent.day && privateDay(this.store, c, c.agent, this.health, {
              now: this.now, track, active: () => this.active(c), admitted: id => this.admitted(id),
              observe: message => this.observe(c, message),
              linked: (origin, taskId, state) => this.observations.permits(origin, taskId, state, true),
              report: (ref, taskId) => this.readReport(c, ref, taskId, false, true),
            }),
            // Previously consumed IDs remain reserved even after removing the opt-in.
            alertAction: c.alerts || c.agent.transfers || rules?.hasActions(c.source)
              ? id => !!rules?.action(c.source, id) : undefined,
            transfers: c.agent.transfers && privateTransfers(this.store, this, c.agent.transfers,
              this.transferPort, this.now, () => this.active(c), occupied),
            alerts: c.alerts && Object.freeze({
              respond: (input: AgentAlertAction) => track(c.alerts!.respond(input)),
              publish: (event: AgentAlertEvent) => track(c.alerts!.publish(event)),
            }),
            answers: (accepts, submit) => {
              c.answers = answerMailbox(this.store, this, c, c.agent!, this.now, accepts, submit,
                (message, keys, binding) => this.inspectRequest(c, message, keys, binding));
              return c.answers.receive;
            },
            control: c.agent.withdrawal || c.agent.progress?.[readerProgress] ? privateActions(this.store, c, c.agent, {
              now: this.now, active: () => this.active(c), admitted: id => this.admitted(id),
              progress: ref => this.progress(c, ref), cancel: this.cancelPrivate,
              suspendedRoot: input => c.answers?.withdrawalRoot(input),
            }) : undefined,
            subscription: (original, link, drop) => this.observations.subscription(c.source, original, link, drop),
            publish: event => track(this.observations.publish(c.source, event)),
            observerSelected: () => track(this.observations.selected(c.source)),
            store: this.outbox.inbox, now: this.now, active: () => this.active(c), track,
            foreground: c.agent.attention ? (ref, run) => this.digests!.prioritize(c, ref, run) : undefined,
            binding: (query, allowCompleted) => this.store.transaction(() => {
              const { taskId } = query;
              if (!taskId || !this.active(c) || !this.permitsAgent(taskId)) return;
              const origin = this.outbox.destination(taskId);
              if (!origin || origin.conversationRef !== query.conversationRef) return;
              const { route } = JSON.parse(this.store.getTask(taskId)!.contextJson).agent;
              if (route.threadKey !== query.threadKey || route.relationKey !== query.relationKey ||
                  route.localWorkKey !== query.localWorkKey || route.policyRevision !== query.mandatePolicyRevision ||
                  route.scope !== query.scope) return;
              const { source, principalId, revision } = c;
              return routerBinding(this.store, taskId, { source, principalId, revision, agentPlugin: c.agent!.work.name }, allowCompleted);
            }),
            previous: (ref, report, count) => this.store.transaction(() => this.previous(c, ref, report, count)),
            choiceEvents: c.agent?.routerOwned && this.outbox.inbox?.amendmentEvent ? {
              reserve: (message, keys) => {
                if (!this.active(c) || !c.agent || message.kind !== "correction" ||
                    !correctionRequest.safeParse(message).success || keys.sourceLabel !== c.source ||
                    keys.eventId !== c.agent.eventId(message.id, message.conversationRef) ||
                    rules?.action(c.source, message.id) || !message.replyTo) return;
                const root = this.outbox.inbox!.read(c.source, message.replyTo);
                const task = root?.taskId && this.store.getTask(root.taskId);
                if (!task || !this.editableChoice(c, task)) return;
                const eventId = deriveReturnEventId(c, keys.eventId);
                const dedupKey = deriveReturnEventId(c, keys.dedupKey);
                if (!this.freeChoiceKeys(eventId, dedupKey) ||
                    this.outbox.inbox!.amendmentEvent!(eventId, dedupKey)) return;
                return { eventId, dedupKey };
              },
              arm: (message, live) => this.armChoice(c, message, live),
              inspect: (message, keys) => this.store.transaction(() => this.inspectCorrection(c, message, keys, true)),
            } : undefined,
            inspect: (message, keys) => message.kind === "correction"
              ? this.store.transaction(() => this.inspectCorrection(c, message, keys))
              : this.inspectRequest(c, message, keys),
            report: request => track(this.report(c, request)),
            observe: message => this.observe(c, message),
            progress: ref => this.progress(c, ref), describe: describeProgress,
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

  // Bind the live adapter to the original input, not just the current task ID.
  permitsAgent(taskId: string): boolean {
    return !this.outbox.inbox?.controls?.withdrawn(taskId) && this.admitted(taskId);
  }

  // Original admission remains available for authenticated stop receipts only.
  private admitted(taskId: string): boolean {
    try {
      const id = this.outbox.rootEventId(taskId);
      if (!id) return false;
      const origin = this.outbox.origin(id);
      const row = this.store.getEventById(id);
      const task = this.store.getTask(taskId);
      if (!origin?.agentPlugin || origin.rootTaskId !== taskId || !task || task.pluginName !== origin.agentPlugin ||
          !row || row.taskId !== taskId || row.routingStatus !== "ROUTED" || row.kind !== "super_agent.request" ||
          row.source !== origin.source || !sameOrigin(origin, this.outbox.destination(taskId))) return false;
      const event = storedReturnEvent(row);
      const agent = this.agent(origin);
      return !!agent && agent.matchesRoot(event, task.contextJson, task.inputVersion, task.authScopeJson, task.goal) &&
        agent.access(event, origin.conversationRef, this.outbox.inbox, this.now(), taskId) &&
        (!agent.memoryBytes || this.admittedInputs(origin, task, event.payload.follow));
    } catch { return false; }
  }

  permitsTransfer(task: TaskRecord, moved: RecordedTransfer, checkpoint: string, online: boolean) {
    const origin = this.outbox.destination(task.taskId);
    const policy = origin && this.agent(origin)?.transfers;
    const { choice, anchor } = moved;
    if (!origin || !policy || policy.source !== origin.source || policy.principalId !== origin.principalId ||
        task.taskId !== anchor.taskId || !this.agent(origin)?.satisfiesObservation ||
        !transferEpoch(this.store, policy, origin.conversationRef, moved, checkpoint)) return false;
    const worker = this.store.getWorker(choice.target);
    return !!worker && (!online || this.transferPort.compatible(choice.target, task)) &&
      isDeepStrictEqual(transferMaterial(worker.capabilitiesJson), choice.material) &&
      isDeepStrictEqual(this.outbox.links?.transfers.decisions(choice.successor)?.current, choice);
  }

  private admittedInputs(origin: ReturnOrigin, task: TaskRecord, follow: unknown) {
    const state = JSON.parse(task.contextJson).agent;
    if (state.route.surface && (state.repair && !this.followUps.bound(task) ||
        !this.observations.permits(origin, task.taskId, state, follow !== undefined, follow))) return false;
    const transfers = this.outbox.links?.transfers;
    const selected = state.route.surface && transfers?.forTask(task.taskId)?.choice;
    if (selected) {
      const att = this.store.getAttempt(selected.successor), wait = transfers!.wait(selected.successor);
      if (!att || !wait) return false;
      const receipt = recordedWait(this.store, task, att, wait);
      if (!receipt?.transfer || !this.permitsTransfer(task, receipt.transfer, receipt.checkpoint.json, false)) return false;
      if (wait.released && !transferAck(this.store.listMessagesByTask(task.taskId), task.taskId, wait,
          receipt.transfer.choice, task.inputVersion, receipt.current.observations ?? [])) return false;
    }
    return (!state.route.surface && !["COMPLETED", "DISPATCHING"].includes(task.status)) ||
      completeOriginals(this.store, task);
  }

  private memoryAllowed(task: TaskRecord) {
    const origin = this.outbox.destination(task.taskId);
    const agent = origin && this.agent(origin);
    return !!agent?.memoryBytes && this.permitsAgent(task.taskId) &&
      agent.current(JSON.parse(task.contextJson), task.taskId, true);
  }

  // Recheck a queued append at transport egress, including reconnect.
  permitsAppend(msg: AttemptAppendInputMessage) {
    try {
      const task = this.store.getTask(msg.taskId);
      if (!task) return false;
      const context = JSON.parse(task.contextJson);
      const eventId = context.agent?.memory ? this.outbox.inputAt?.(task.taskId, msg.inputVersion)?.eventId :
        context.subscriptionEvents?.[msg.inputVersion - 2]?.eventId;
      const entry = eventId ? this.outbox.inbox?.amendmentEvent?.(eventId) : undefined;
      const binding = entry?.amendmentChoice;
      if (!!binding?.question !== !!msg.agentQuestionCorrection) return false;
      if (binding && (binding.taskId !== task.taskId || binding.inputVersion + 1 !== msg.inputVersion ||
          binding.attemptId !== msg.attemptId || binding.question?.requestId !== msg.inReplyToRequestId ||
          entry?.message.text !== msg.content || !msg.substantive || msg.observationRevision !== undefined)) return false;
      if (msg.agentQuestionCorrection) {
        const attempt = this.store.getAttempt(msg.attemptId);
        const worker = attempt && this.store.getWorker(attempt.workerId);
        if (!worker || JSON.parse(worker.capabilitiesJson).supportsQuestionCorrection !== true) return false;
      }
      if (!context.agent?.memory) {
        const origin = this.outbox.destination(task.taskId);
        const agent = origin && this.agent(origin);
        return !!agent && this.permitsAgent(task.taskId) && agent.current(context, task.taskId) &&
          context.subscriptionEvents[msg.inputVersion - 2]?.summary === msg.content;
      }
      if (!this.memoryAllowed(task)) return false;
      const row = original(this.store, task, msg.inputVersion);
      const fact = stateSchema.parse(context.agent).observations?.find(item => item.inputVersion === msg.inputVersion);
      if (fact) return row.kind === "observation" && !msg.inReplyToRequestId &&
        msg.observationRevision === fact.revision && row.input === msg.content;
      return msg.observationRevision === undefined && row.input === msg.content &&
        row.kind === (msg.inReplyToRequestId && !msg.agentQuestionCorrection ? "answer" : "correction");
    } catch { return false; }
  }

  private readable(taskId: string, attemptId: string, version: number) {
    const task = this.store.getTask(taskId);
    if (!task || !runningAssignment(this.store, task, attemptId, version) ||
        parked(this.store, this.store.getAttempt(attemptId)!) || !this.memoryAllowed(task)) {
      throw new Error("Original input unavailable");
    }
    return task;
  }

  original(taskId: string, attemptId: string, version: number, revision: number) {
    return this.store.transaction(() => original(this.store, this.readable(taskId, attemptId, version), revision));
  }

  complete(taskId: string, attemptId: string, version: number) {
    try {
      return this.store.transaction(() => completeOriginals(this.store, this.readable(taskId, attemptId, version)));
    } catch { return false; }
  }

  // A narrow projection for observeTaskProgress. No state, plan, original
  // text or other conversation is exposed through this source capability.
  private observe(c: Pinned, message: AgentMessage): ProgressDetail | null {
    return this.store.transaction(() => {
      const entry = this.outbox.inbox?.read(c.source, message.id);
      if (!this.active(c) || !c.agent?.routerOwned || entry?.state !== "routed" || entry.successor || !entry.taskId ||
          !isDeepStrictEqual(entry.message, message)) return null;
      const row = this.store.getTask(entry.taskId);
      if (!row || !this.permitsAgent(entry.taskId)) return null;
      const context = JSON.parse(row.contextJson);
      const { taskId, activeAttemptId, inputVersion, phase, status } = row;
      const att = activeAttemptId && this.store.getAttempt(activeAttemptId);
      const deferred = status === "UNKNOWN" && !!c.agent.progress?.recheck;
      if (!deferred && !c.agent.current(context, row.taskId, true)) return null;
      const waiting = att && waitingFor(this.store, row, att, c.agent.satisfiesObservation);
      const pendingTransfer = waiting && att && att.status === "DISPATCHING" && att.acceptedInputVersion === 0;
      const evidence = att ? scanEvidence(this.store, this, row, att, deferred) : undefined;
      // Reader journal steps include reservations, not just completed work.
      const units: number | undefined = evidence?.marker && evidence.domain[readerProgress]
        ? JSON.parse(evidence.marker.json).facts.length : evidence?.marker?.units;
      if (!this.active(c) || !this.permitsAgent(taskId) ||
          !(deferred ? evidence?.marker && evidence.authorized() : c.agent.current(context, taskId, true))) return null;
      return { authorized: true, scope: context.agent.route.scope, serverInstanceId: this.serverInstanceId,
        observedAtMs: Date.parse(this.now()), task: { taskId, activeAttemptId, inputVersion, phase, status },
        pendingInput: !!row.pendingInputRequestJson, ...(waiting && { waitingFor: waiting }),
        ...(pendingTransfer && { pendingTransfer: true as const }), units: typeof units === "number" ? units : null,
        attempt: att ? { taskId, attemptId: att.attemptId, acceptedInputVersion: att.acceptedInputVersion,
          phase: att.phase, status: att.status, lastHeartbeatAt: att.lastHeartbeatAt,
          lastProgressAt: att.lastProgressAt, lastCheckpointId: att.lastCheckpointId } : null };
    });
  }

  private progress(c: Pinned, conversationRef: string) {
    if (!c.agent || !this.active(c)) return;
    const { source, principalId, revision } = c;
    return agentProgress(this.store, { source, principalId, revision, conversationRef, agentPlugin: c.agent.work.name },
      id => this.permitsAgent(id) && c.agent!.current(JSON.parse(this.store.getTask(id)!.contextJson), id, true),
      c.agent.satisfiesObservation);
  }

  // Process-local authorization is deliberately non-recoverable. A replacement
  // Router may inspect an uncertain action but cannot recreate its submission.
  private readonly choiceFlights = new Map<string, {
    channel: Pinned;
    held: import("../store/agent-inbox.js").InboxEntry;
    live: () => boolean;
  }>();

  private editableChoice(c: Pinned, task: TaskRecord) {
    if (!task.activeAttemptId) return task.status === "OPEN" && !task.pendingInputRequestJson;
    if (c.agent?.progress) return false;
    const attempt = this.store.getAttempt(task.activeAttemptId);
    const worker = attempt && this.store.getWorker(attempt.workerId);
    if (!attempt || !worker || attempt.taskId !== task.taskId) return false;
    const wait = this.outbox.links?.transfers.wait(attempt.attemptId);
    if (wait) {
      // Menu selection only records a correction on a dormant successor.
      // The transfer inbox still requires a separate, version-bound action.
      if (!c.agent?.transfers || wait.offer !== null ||
          !observationReceipt(this.store, task, attempt, wait)?.transfer ||
          this.store.listMessagesByTask(task.taskId).some(row => row.attemptId === attempt.attemptId)) return false;
    } else if (attempt.status !== task.status || parked(this.store, attempt)?.offer) return false;
    const caps = JSON.parse(worker.capabilitiesJson);
    return caps.supportsAppendInput === true && (!task.pendingInputRequestJson || caps.supportsQuestionCorrection === true);
  }

  private freeChoiceKeys(eventId: string, dedupKey: string) {
    return !this.store.getEventById(eventId) && !this.store.getEventById(dedupKey) &&
      !this.store.getEventByDedupKey(eventId) && !this.store.getEventByDedupKey(dedupKey);
  }

  private armChoice(c: Pinned, message: AgentMessage, live: () => boolean) {
    const inbox = this.outbox.inbox;
    const held = inbox?.read(c.source, message.id);
    const pair = held?.amendmentEvent;
    if (!inbox?.amendmentEvent || !held?.amendmentChoice || !pair || !c.agent?.routerOwned ||
        held.state !== "closed" || held.revision !== c.revision || held.name !== c.agent.work.name ||
        !this.active(c) || !isDeepStrictEqual(held.message, message) ||
        !isDeepStrictEqual(inbox.amendmentEvent(pair.eventId, pair.dedupKey), held) ||
        !correctionRequest.safeParse(message).success ||
        pair.eventId !== deriveReturnEventId(c, c.agent.eventId(message.id, message.conversationRef)) ||
        inbox.controls?.read(c.source, message.id) || this.outbox.digests?.alerts?.action(c.source, message.id) ||
        this.choiceFlights.has(pair.eventId) || !this.freeChoiceKeys(pair.eventId, pair.dedupKey) || !live()) return;
    const flight = { channel: c, held, live };
    this.choiceFlights.set(pair.eventId, flight);
    return () => {
      if (this.choiceFlights.get(pair.eventId) === flight) this.choiceFlights.delete(pair.eventId);
    };
  }

  private permitsChoice(event: InboundEvent, origin: ReturnOrigin, task: TaskRecord,
      held: import("../store/agent-inbox.js").InboxEntry) {
    const flight = this.choiceFlights.get(event.eventId);
    const c = this.channels.get(origin.source);
    const binding = held.amendmentChoice, pair = held.amendmentEvent, message = held.message;
    const bound = this.outbox.origin(event.eventId);
    if (!flight || !c || flight.channel !== c || !this.active(c) || !c.agent?.routerOwned ||
        !binding || !pair || !isDeepStrictEqual(held, flight.held) ||
        pair.eventId !== event.eventId || pair.dedupKey !== event.dedupKey ||
        event.kind !== "super_agent.correction" || event.source !== c.source ||
        event.rawText !== message.text || event.occurredAt !== message.occurredAt ||
        message.kind !== "correction" || message.replyTo !== binding.root ||
        message.conversationRef !== origin.conversationRef || message.principal.actorId !== c.principalId ||
        !message.principal.verified || message.principal.isBot || !bound || bound.rootTaskId ||
        bound.commandPlugin || !isDeepStrictEqual(bound, origin) ||
        origin.agentPlugin !== c.agent.work.name || !sameOrigin(origin, this.outbox.destination(task.taskId)) ||
        task.taskId !== binding.taskId || task.inputVersion !== binding.inputVersion || !this.editableChoice(c, task) ||
        task.phase !== binding.phase || task.status !== binding.status ||
        (task.activeAttemptId ?? undefined) !== binding.attemptId ||
        this.outbox.inbox?.controls?.withdrawn(task.taskId) ||
        this.outbox.inbox?.controls?.read(c.source, message.id) ||
        this.outbox.digests?.alerts?.action(c.source, message.id)) return false;
    const route = event.payload.route as { answer?: string; taskId?: string; localWorkKey?: string;
      policyRevision?: string; scope?: string; isBot?: boolean };
    const context = JSON.parse(task.contextJson);
    const actual = stateSchema.parse(context.agent).route;
    if (context.reworkPlan || route.answer !== undefined || route.taskId !== task.taskId ||
        route.localWorkKey !== binding.root || actual.localWorkKey !== binding.root ||
        route.scope !== actual.scope || route.policyRevision !== held.policyRevision ||
        actual.policyRevision !== held.policyRevision || route.isBot !== false ||
        !this.permitsAgent(task.taskId) ||
        !ownsHistory(this.store, task.taskId, { ...origin, agentPlugin: c.agent.work.name })) return false;
    if (binding.attemptId &&
        this.outbox.inbox?.answer?.(binding.attemptId, binding.inputVersion)?.state === "received") return false;
    if (!!task.pendingInputRequestJson !== !!binding.question) return false;
    if (binding.question) {
      const current = this.progress(c, origin.conversationRef)?.find(item => item.taskId === task.taskId);
      if (!current || current.inputVersion !== binding.inputVersion || current.attemptId !== binding.attemptId ||
          current.question?.deliveryId !== binding.question.deliveryId ||
          current.question?.requestId !== binding.question.requestId) return false;
    }
    return flight.live() && this.active(c) && isDeepStrictEqual(task, this.store.getTask(task.taskId));
  }

  deferCorrection(origin: ReturnOrigin, task: TaskRecord, event: EventRecord) {
    const mailbox = this.channels.get(origin.source)?.answers;
    // A menu choice can only take effect in the live confirmation call. Never
    // enqueue it for the explicit original-message correction recovery path.
    if (this.outbox.inbox?.amendmentEvent?.(event.eventId)) {
      if (mailbox?.busy(task)) throw Error("Conflicting amendment custody");
      return false;
    }
    return mailbox?.deferCorrection(task, event);
  }

  awaitingQuestionReceipt(task: TaskRecord, deliveryId?: string) {
    const { activeAttemptId: attemptId, inputVersion, taskId } = task;
    if (!attemptId || !task.pendingInputRequestJson) return false;
    const held = this.outbox.inbox?.answer?.(attemptId, inputVersion);
    const id = held?.message.inReplyTo;
    if (!held?.answer?.reservation || !id || (deliveryId && deliveryId !== id) ||
        !this.channels.get(held.source)?.answers || held.answer.taskId !== taskId) return false;
    const delivery = this.outbox.questionReservation?.(id);
    return delivery?.state === "unknown" && delivery.generation === held.answer.reservation.generation &&
      delivery.taskId === taskId && delivery.attemptId === attemptId && delivery.inputVersion === inputVersion &&
      delivery.phase === task.phase && delivery.question === task.pendingInputRequestJson;
  }

  // Both the question delivery and the Worker wait must be confirmed.
  // Whichever commits last revisits the same immutable inbox entry.
  reconcileAnswer(attemptId: string, version: number) {
    try {
      const row = this.outbox.inbox?.answer?.(attemptId, version);
      const c = row && this.channels.get(row.source);
      if (row && c?.answers && this.active(c)) void this.track(c.answers.resume(row, async record => {
        const event = storedReturnEvent(record), origin = this.outbox.origin(record.eventId);
        if (origin && row.answer && sameOrigin(origin, this.outbox.destination(row.answer.taskId)) &&
            origin.agentPlugin === c.agent?.work.name && this.inspect(c, event, origin, true) === "pending") {
          await this.ingest(event, origin);
        }
      }));
    } catch { /* A missing inbox cannot undo an already committed Worker response. */ }
  }

  // A confirmed question may have been answered between proposal and commit,
  // including if a pending correction is recovered after a Router restart.
  permitsAnswer(event: InboundEvent, origin: ReturnOrigin, taskId: string) {
    const answer = (event.payload.route as { answer?: string }).answer;
    const c = this.channels.get(origin.source);
    const task = this.store.getTask(taskId);
    const choice = this.outbox.inbox?.amendmentEvent?.(event.eventId, event.dedupKey ?? undefined);
    if (!choice && this.choiceFlights.has(event.eventId)) return false;
    if (choice && (!task || !this.permitsChoice(event, origin, task, choice))) return false;
    if (answer === undefined) return true;
    const row = task?.activeAttemptId && this.outbox.inbox?.answer?.(task.activeAttemptId, task.inputVersion);
    if (row) return c?.answers?.matches(row, event) === true;
    return !!c && this.progress(c, origin.conversationRef)?.some(t => t.taskId === taskId &&
      t.question?.deliveryId === answer) === true;
  }

  private inspectCorrection(c: Pinned, message: AgentMessage, keys: SuperAgentScopedKeys, selected = false): AgentReceipt | undefined {
    const { source, revision, principalId, agent } = c;
    const { id, principal, replyTo, conversationRef, occurredAt, text } = correctionRequest.parse(message);
    const inbox = this.outbox.inbox;
    const held = inbox?.read(source, id);
    if (!agent?.routerOwned || !inbox || !principal.verified || principal.isBot || principal.actorId !== principalId ||
        (selected ? !held?.amendmentChoice : !!held) || inbox.controls?.read(source, id) ||
        this.outbox.digests?.alerts?.action(source, id)) return;
    if (held && (held.state !== "closed" || held.revision !== revision || held.name !== agent.work.name ||
        held.amendmentChoice?.root !== replyTo || !isDeepStrictEqual(held.message, message) ||
        !isDeepStrictEqual(held.amendmentEvent, { eventId: deriveReturnEventId(c, keys.eventId),
          dedupKey: deriveReturnEventId(c, keys.dedupKey) }) ||
        !isDeepStrictEqual(inbox.amendmentEvent?.(held.amendmentEvent!.eventId, held.amendmentEvent!.dedupKey), held))) return;
    const root = inbox.read(source, replyTo);
    if (root?.state !== "routed" || !root.taskId || root.answer || root.message.kind !== "request" ||
        root.message.conversationRef !== conversationRef || root.revision !== revision ||
        !(Date.parse(occurredAt) >= Date.parse(root.message.occurredAt))) return;
    const { taskId } = root;
    const task = this.store.getTask(taskId);
    const origin = { source, revision, principalId, conversationRef, agentPlugin: agent.work.name };
    if (!task || !sameOrigin(origin, this.outbox.destination(taskId)) || !this.permitsAgent(taskId) ||
        !ownsHistory(this.store, taskId, origin)) return;
    const context = JSON.parse(task.contextJson);
    const { route } = stateSchema.parse(context.agent);
    if (route.localWorkKey !== replyTo || route.relationKey !== keys.relationKey ||
        route.threadKey !== keys.threadKey || keys.sourceLabel !== source) return;
    const { clarificationOffset, predecessor, ...base } = route;
    const event: InboundEvent = {
      eventId: deriveReturnEventId(c, keys.eventId), dedupKey: deriveReturnEventId(c, keys.dedupKey),
      source, occurredAt, rawText: text, kind: "super_agent.correction",
      subscriptionKey: scopedKey(origin, keys.relationKey),
      payload: { route: { ...base, taskId, summary: text.trim().slice(0, 500) } },
    };
    const live = () => this.active(c) && agent.access(event, conversationRef, inbox, this.now(), taskId) &&
      agent.canRead(context, taskId, true) && this.permitsAgent(taskId) && this.active(c);
    if (!live() || this.outbox.origin(event.eventId)?.rootTaskId) return;
    const proof = this.inspect(c, event, origin, true);
    if (proof === "pending") {
      if (!["OPEN", "DISPATCHING", "RUNNING", "WAITING_INPUT", "NEEDS_RECONCILE"].includes(task.status) ||
          context.reworkPlan) return;
      return { disposition: "unavailable", stage: "received", reason: "correction_pending", amendment: "pending" };
    }
    if (proof?.routingStatus !== "ROUTED" || proof.taskId !== taskId) return;
    const inputVersion = correctionVersion(this.store, task, event, !!agent.memoryBytes);
    if (!inputVersion || (held?.amendmentChoice && (held.amendmentChoice.taskId !== taskId ||
        inputVersion !== held.amendmentChoice.inputVersion + 1))) return;
    const accepted = correctionAccepted(this.store, task, inputVersion, text);
    const report = accepted && task.status === "COMPLETED" && task.inputVersion === inputVersion &&
      this.outbox.digests?.report(taskId);
    const verified = report && report.row.taskId === taskId && report.row.inputVersion === inputVersion &&
      sameOrigin(origin, report.row) && this.currentResult(report.row, report.state === "sent" ? "sent" :
        report.state === "available" || report.state === "silent" ? "suppressed" : "pending");
    if (!live() || !isDeepStrictEqual(task, this.store.getTask(taskId))) return;
    return { disposition: "duplicate", stage: "routed", reason: "already_routed", taskId, inputVersion,
      amendment: verified ? "verified" : accepted ? "accepted" : "routed" };
  }

  private inspectRequest(c: Pinned, message: AgentMessage, keys: SuperAgentScopedKeys, answer?: AnswerBinding): AgentReceipt | undefined {
    const eventId = deriveReturnEventId(c, keys.eventId);
    const dedupKey = deriveReturnEventId(c, keys.dedupKey);
    const row = this.store.getEventById(eventId);
    if (!row && !this.store.getEventByDedupKey(dedupKey) && !this.store.getEventByDedupKey(eventId) &&
        !this.store.getEventById(dedupKey)) return;
    if (!row || row.dedupKey !== dedupKey || row.rawText !== message.text || row.occurredAt !== message.occurredAt ||
        row.kind !== (answer ? "super_agent.correction" : "super_agent.request")) throw new Error();
    const { source, principalId, revision } = c;
    const origin = { source, principalId, revision, conversationRef: message.conversationRef, agentPlugin: c.agent!.work.name };
    const proof = this.inspect(c, storedReturnEvent(row), origin, true);
    if (proof === "pending") return { disposition: "unavailable", reason: "routing_pending", stage: "uncertain" };
    if (!proof || proof.routingStatus !== "ROUTED" || !this.permitsAgent(proof.taskId)) throw new Error();
    const task = this.store.getTask(proof.taskId)!;
    if (answer) {
      const route = JSON.parse(row.payloadJson).route;
      const version = answer.inputVersion + 1;
      const context = JSON.parse(task.contextJson);
      const attempt = this.store.getAttempt(answer.attemptId);
      const posted = c.agent!.memoryBytes ? this.outbox.inputAt?.(task.taskId, version) :
        context.subscriptionEvents?.[version - 2];
      if (proof.taskId !== answer.taskId || attempt?.taskId !== task.taskId || attempt.workerId !== answer.workerId ||
          task.inputVersion < version || posted?.eventId !== eventId ||
          (c.agent!.memoryBytes ? posted.kind !== "answer" : posted.summary !== message.text) || route.taskId !== task.taskId ||
          route.localWorkKey !== answer.root || route.answer !== message.inReplyTo ||
          !c.agent!.canRead(context, task.taskId, true)) throw new Error();
    } else if (!c.agent!.current(JSON.parse(task.contextJson), task.taskId, false, true)) {
      // Receipt lookup is private to the original source. A retained route
      // can prove admission without granting an open work binding.
      const prior = this.outbox.inbox?.read(source, message.id);
      const last = this.store.listAttemptsByTask(task.taskId).at(-1);
      if (!c.agent!.day || prior?.state !== "routed" || prior.taskId !== proof.taskId || !last ||
          this.outbox.rootEventId(task.taskId) !== eventId || c.agent!.day.room(message.conversationRef) !== prior.policyRevision ||
          (!failed(task, last) && !rejected(task, last) && !retryPending(task, last)) ||
          !ownsHistory(this.store, task.taskId, origin) ||
          !c.agent!.day.canRead(JSON.parse(task.contextJson), task.taskId, task.status !== "OPEN")) throw new Error();
    }
    const following = !answer && JSON.parse(row.payloadJson).follow !== undefined;
    return { disposition: "duplicate", reason: "already_routed", stage: "routed", taskId: proof.taskId,
      ...(following && { following: true as const }) };
  }

  // A queued command can outlive its grant or its selected domain. Reuse
  // the original registration check with the actual durable task binding.
  permitsStart(taskId: string, plugin: WorkPlugin | undefined, scope: TaskPlan["authScope"]): boolean {
    const id = this.outbox.rootEventId(taskId);
    const origin = id && this.outbox.origin(id);
    if (!origin || origin.rootTaskId !== taskId || !this.configured(origin)) return false;
    if (origin.agentPlugin) return this.agent(origin)?.work === plugin && this.permitsAgent(taskId);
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

  private currentResult(row: PendingReturn, status: NotificationStatus = "pending",
      purpose: "publish" | "receipt" = "publish") {
    try {
      if (!this.configured(row) || !this.permitsAgent(row.taskId)) return;
      const task = this.store.getTask(row.taskId)!;
      const agent = this.channels.get(row.source)?.agent;
      const context = JSON.parse(task.contextJson);
      if (!agent?.current(context, row.taskId, !!agent.attention, true)) return;
      const report = verifiedReport(this.store, row, this.followUps, status);
      if (!report || purpose === "receipt") return report;
      const fresh = freshResult(agent, row.taskId, context.agent);
      return fresh === true ? report : fresh;
    } catch { return; }
  }

  private alertEvidence(c: Pinned, target: ReturnTarget, digestId?: string) {
    if (!this.active(c) || !sameOrigin({ ...c, conversationRef: target.conversationRef }, target)) return;
    const record = digestId ? this.digests?.selected(digestId, target.deliveryId) :
      this.outbox.digests?.report(target.taskId);
    if (!record || record.state !== (digestId ? "sent" : "ready")) return;
    const result = this.currentResult(record.row, digestId ? "sent" : "pending");
    if (!result || !isDeepStrictEqual(target, result.target)) return;
    const task = this.store.getTask(target.taskId)!;
    const { route } = stateSchema.parse(JSON.parse(task.contextJson).agent);
    const entry = this.outbox.inbox?.read(c.source, route.localWorkKey);
    if (entry?.state !== "routed" || entry.taskId !== task.taskId || route.isBot) return;
    const binding = createHash("sha256").update(JSON.stringify([route, result, entry.expiresAt])).digest("hex");
    return { scope: route.scope, binding, expiresAt: entry.expiresAt,
      conclusion: result.conclusion, updatedAt: record.updatedAt };
  }

  private delivered({ deliveryId, digestId }: ReportRef) {
    if (digestId !== undefined) return this.digests?.selected(digestId, deliveryId);
    const taskId = this.outbox.sentReportTask?.(deliveryId);
    return taskId ? this.outbox.digests?.report(taskId) : undefined;
  }

  // Each nested binding replays admission for one fewer predecessor. Check
  // the depth before following a link, including on malformed cyclic data.
  private previous(c: Pinned, conversationRef: string, ref: ReportRef, count?: number): PreviousReport | undefined {
    if (!this.active(c) || !c.agent?.routerOwned || !c.agent.memoryBytes) return;
    const { deliveryId, digestId } = ref;
    if (!!c.agent.attention !== (digestId !== undefined)) return;
    const record = this.delivered(ref);
    if (!record || record.state !== "sent" || record.digestId !== digestId || record.row.deliveryId !== deliveryId ||
        !sameOrigin({ ...c, conversationRef }, record.row)) return;
    const { taskId } = record.row;
    const task = this.store.getTask(taskId);
    if (!task || task.status !== "COMPLETED" || task.inputVersion > 128) return;
    const context = JSON.parse(task.contextJson);
    const state = stateSchema.parse(context.agent);
    const { route, previous: earlier = [] } = state;
    if (earlier.length >= 4 || (count !== undefined && count !== earlier.length + 1)) return;
    const entry = this.outbox.inbox?.read(c.source, route.localWorkKey);
    // Router ownership requires the live binding, including admission,
    // withdrawal, exact original inputs, membership and policy at this hop.
    if (entry?.state !== "routed" || entry.taskId !== taskId || !c.agent.current(context, taskId, true, true) ||
        !freshResult(c.agent, taskId, state)) return;
    const report = verifiedReport(this.store, record.row, this.followUps, "sent");
    if (!report || c.agent.attention?.decide(report.target) === "silent") return;
    const history = Array.from({ length: task.inputVersion }, (_, i) => original(this.store, task, i + 1));
    const schema = route.surface && route.attention && digestId ? digestPreviousSchema : previousSchema;
    const previous = schema.parse([...earlier, { inputVersion: task.inputVersion, history,
      ...clarifiedWords(state.request, route.clarificationOffset) }]);
    const fingerprint = createHash("sha256").update(JSON.stringify([
      "axon.agent.previous.v1", report, route, record.updatedAt, entry.expiresAt, previous,
      ...(digestId ? [digestId] : []),
    ])).digest("hex");
    return { target: report.target, scope: route.scope, policyRevision: route.policyRevision,
      expiresAt: entry.expiresAt, sentAt: record.updatedAt, previous, fingerprint };
  }

  private readReport(c: Pinned, conversationRef: string, taskId: string, bot: boolean, checkDelivery = false) {
    const evidence = this.outbox.digests?.report(taskId);
    if (!evidence || evidence.state === "silent" || !sameOrigin({ ...c, conversationRef }, evidence.row)) return;
    const { row, state, digestId, updatedAt } = evidence;
    const result = this.currentResult(row, state === "sent" ? "sent" : state === "available" ? "suppressed" : "pending");
    if (!result || JSON.parse(this.store.getTask(taskId)!.contextJson).agent.route.isBot !== bot) return;
    const decision = c.agent?.attention?.decide(result.target);
    if (decision === "silent") return;
    // A readable artifact alone does not attest a group delivery.
    const unconfirmed = checkDelivery && state === "sent" && (!!c.agent?.attention !== !!digestId ||
      !isDeepStrictEqual(evidence, this.delivered({ deliveryId: row.deliveryId, digestId })));
    return { ...result, state: unconfirmed ? "unknown" as const : state, digestId, updatedAt, decision };
  }

  private async report(c: Pinned, input: AgentReportRequest): Promise<AgentReport | undefined> {
    try {
      plain(input);
      const { principal, conversationRef, taskId } = reportRequest.parse(input);
      if (!principal.verified || principal.actorId !== c.principalId || !this.active(c)) return;
      const read = () => this.readReport(c, conversationRef, taskId, !!principal.isBot);
      const first = read();
      if (!first || await c.authorize(first.target) !== true) return;
      const latest = read();
      if (!latest || !isDeepStrictEqual(first, latest)) return;
      const { state, digestId, conclusion, target: { deliveryId, inputVersion } } = latest;
      return { taskId, inputVersion, deliveryId, state, conclusion, ...(digestId && { digestId }) };
    } catch { return; }
  }

  async flush(): Promise<void> {
    if (!this.live) return;
    const work: Promise<void>[] = [];
    const groups = new Map<Pinned, PendingReturn[]>();
    for (const row of this.outbox.pending()) {
      const channel = this.channels.get(row.source);
      if (row.kind === "result_ready" && channel?.agent?.attention) {
        if (!groups.has(channel)) groups.set(channel, []);
        groups.get(channel)!.push(row);
        continue;
      }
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
    for (const c of this.channels.values()) if (c.alerts && !groups.has(c)) groups.set(c, []);
    for (const [channel, rows] of groups) {
      const send = this.digests!.flush(rows, channel.agent!.attention!, channel.alerts);
      this.intake.add(send);
      void send.then(() => this.intake.delete(send), () => this.intake.delete(send));
      work.push(send);
    }
    await Promise.all(work);
  }

  private async send(row: PendingReturn): Promise<void> {
    const target = returnTarget(row);
    const { source, taskId, kind } = target;
    const check = () => {
      // A restart may leave both the transport and the Worker uncertain.
      // Allow only a read-only probe of this already reserved question.
      const task = row.kind === "needs_input" && row.state === "unknown" && this.store.getTask(taskId);
      const probeHeld = !!task && this.awaitingQuestionReceipt(task, row.deliveryId);
      const reply = currentReply(this.store, row, target, this.followUps, "pending", probeHeld);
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
      if (!task || !this.permitsAgent(taskId) || (this.followUps.enabled(taskId) && !this.followUps.verificationBound(task))) return false;
      const context = JSON.parse(task.contextJson);
      return agent.current(context, taskId, false, kind === "result_ready") &&
        (kind !== "result_ready" || row.state === "unknown" || freshResult(agent, taskId, context.agent));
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
    let returnBody = reply;
    if (agent?.attention && Array.from(reply.summary).length > agent.attention.maxChars) {
      returnBody = { ...reply, summary: Array.from(reply.summary).slice(0, agent.attention.maxChars - 1).join("") + "…" };
    }
    if (row.state === "ready" && !this.outbox.reserve(row)) return;
    const probe = row.state === "unknown" && agent?.boundedReceipts;
    if (probe && !this.outbox.digests?.reserveProbe(row, this.now())) return;
    const finish = row.state === "ready" && kind === "needs_input" ? channel.answers?.beginDelivery(row) : undefined;
    let outcome;
    try {
      outcome = row.state === "ready" ? await channel.deliver(Object.freeze(returnBody))
        : probe ? await readReceipt(() => channel.receipt!(target)) : await channel.receipt!(target);
    } finally { finish?.(); }
    // Only these two literal adapter responses can resolve an uncertain call.
    if (outcome === "sent" || outcome === "not_sent") {
      const generation = row.state === "ready" || probe ? row.generation + 1 : row.generation;
      const stale = kind === "review_required" && outcome === "not_sent" &&
        currentReply(this.store, row, target, this.followUps) === "expired";
      const resolved = this.outbox.resolve({ ...row, generation, state: "unknown" }, stale ? "expired" : outcome, this.now());
      if (resolved && outcome === "sent" && kind === "needs_input" && channel.answers) {
        if (this.outbox.inbox?.answer?.(row.attemptId, row.inputVersion)?.answer?.reservation) {
          this.releaseWaitQuery(taskId, row.attemptId, row.inputVersion);
        }
        this.reconcileAnswer(row.attemptId, row.inputVersion);
      }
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
