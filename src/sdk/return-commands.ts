import { isDeepStrictEqual } from "node:util";
import type { ReturnChannel } from "./return-channel.js";
import { prepareReturnEvent, sameEvent, token } from "./return-keys.js";
import { AuthScopeSchema, type AuthScope } from "../protocol/index.js";
import type { InboundEvent, TaskPlan, WorkPlugin } from "./types.js";

export interface ReturnCommand {
  readonly event: InboundEvent;
  readonly conversationRef: string;
}

export interface ReturnCommandOptions {
  readonly work: WorkPlugin;
  readonly channel: ReturnChannel;
  readonly commands: readonly ReturnCommand[];
  /** A trusted host may pin one exact, application-defined read-only contract.
   * It must independently attest the complete plan against the local command. */
  readonly readOnlyPlan?: {
    readonly scope: AuthScope;
    authorize(command: ReturnCommand, plan: TaskPlan): boolean;
  };
  /** Synchronous, read-only, current host grant. No taskId means a new root. */
  authorize(command: ReturnCommand, taskId?: string): boolean;
}

// Private configuration on this specific channel instance. No current-event
// pointer, routing history or inverse lookup from a projected key is exported.
export const commandAdapter = Symbol("return commands");
export interface CommandAdapter {
  work: WorkPlugin;
  current(): boolean;
  resolve(event: InboundEvent, ref: string, taskId?: string): InboundEvent;
  checkPlan(event: InboundEvent, ref: string, plan: TaskPlan): void;
  permitsScope(scope: AuthScope): boolean;
  domain: WorkPlugin;
}
export type CommandChannel = ReturnChannel & { [commandAdapter]?: CommandAdapter };

/** Register the returned work plugin and select the returned channel together.
 * Only Router admission at the actual origin can call the domain planner. */
export function defineReturnCommands(options: ReturnCommandOptions): { channel: ReturnChannel; work: WorkPlugin } {
  try {
    const { channel, work: domain, commands, authorize, readOnlyPlan } = options;
    const check = readOnlyPlan?.authorize;
    const pinnedScope = readOnlyPlan && AuthScopeSchema.strict().parse(readOnlyPlan.scope);
    if (readOnlyPlan !== undefined && (!pinnedScope || typeof check !== "function" ||
        !isDeepStrictEqual(pinnedScope, readOnlyPlan.scope))) throw new Error();
    const { source, principalId, revision, start, stop, deliver, receipt, authorize: mayReply } = channel;
    const { name, requiresVerification, matches, deriveGroupKey, createInitialPlan, verifyResult } = domain;
    [source, principalId, revision, name].forEach(s => token.parse(s));
    if (!Array.isArray(commands) || !commands.length || requiresVerification === false ||
        [matches, deriveGroupKey, createInitialPlan, verifyResult, authorize].some(fn => typeof fn !== "function")) throw new Error();
    const ids = new Set<string>();
    const registrations = commands.map((entry, index) => {
      const conversationRef = token.parse(entry.conversationRef);
      const projected = prepareReturnEvent(entry.event, { source, principalId, revision, conversationRef }, true);
      const { eventId, dedupKey } = projected;
      if (ids.has(eventId) || (dedupKey && ids.has(dedupKey))) throw new Error();
      ids.add(eventId);
      if (dedupKey) ids.add(dedupKey);
      return { projected, index, original: { event: structuredClone(entry.event), conversationRef } };
    });
    const work: WorkPlugin = Object.freeze({
      name, requiresVerification,
      matches: () => false,
      deriveGroupKey: () => undefined,
      createInitialPlan() { throw new Error("Private command requires its configured origin"); },
      verifyResult: verifyResult.bind(domain),
      followUpRejected: domain.followUpRejected?.bind(domain),
      recheckAttemptAuthorization: domain.recheckAttemptAuthorization?.bind(domain),
      getAttemptAdvice: domain.getAttemptAdvice?.bind(domain),
    });
    const current = () => options.channel === channel && options.work === domain && options.authorize === authorize &&
      options.readOnlyPlan === readOnlyPlan && readOnlyPlan?.authorize === check &&
      isDeepStrictEqual(readOnlyPlan?.scope, pinnedScope) &&
      channel.source === source && channel.principalId === principalId && channel.revision === revision &&
      channel.start === start && channel.stop === stop && channel.authorize === mayReply &&
      channel.deliver === deliver && channel.receipt === receipt &&
      domain.name === name && domain.requiresVerification === requiresVerification &&
      domain.matches === matches && domain.deriveGroupKey === deriveGroupKey &&
      domain.createInitialPlan === createInitialPlan && domain.verifyResult === verifyResult;
    const adapter: CommandAdapter = {
      work, domain, current,
      permitsScope(scope) {
        return pinnedScope ? isDeepStrictEqual(scope, pinnedScope) : scope.mode === "read_only";
      },
      checkPlan(event, conversationRef, plan) {
        const original = this.resolve(event, conversationRef);
        const scope = AuthScopeSchema.strict().parse(plan.authScope);
        // Reject explicit mutating capabilities even under a custom label.
        // Only the host can attest the semantics of application-defined names.
        const privileged = /(?:^|[^a-z0-9])(?:write|modify|mutate|delete|publish|send|admin|privileged|execute|deploy|approve|grant|update|create|remove|shell)(?:$|[^a-z0-9])/i;
        if (plan.context?.__requiresVerification === false ||
            [scope.mode, ...scope.allowedActions].some(s => privileged.test(s) || s.includes("*"))) throw new Error();
        if (!this.permitsScope(plan.authScope) || (check &&
            check.call(readOnlyPlan, { event: original, conversationRef }, structuredClone(plan)) !== true) ||
            !current()) throw new Error();
      },
      resolve(event, ref, taskId) {
        const found = registrations.find(r => r.projected.eventId === event.eventId);
        if (!found || found.original.conversationRef !== ref || !sameEvent(found.projected, event)) throw new Error();
        const unchanged = () => options.commands === commands && commands.length === registrations.length &&
          isDeepStrictEqual(commands[found.index], found.original) && current();
        if (!unchanged() || authorize.call(options, structuredClone(found.original), taskId) !== true ||
            !unchanged()) throw new Error();
        return structuredClone(found.original.event);
      },
    };
    const pinned: CommandChannel = {
      source, principalId, revision, start: start.bind(channel), stop: stop?.bind(channel),
      authorize: mayReply.bind(channel), deliver: deliver.bind(channel), receipt: receipt?.bind(channel),
    };
    Object.defineProperty(pinned, commandAdapter, { value: Object.freeze(adapter) });
    return { channel: Object.freeze(pinned), work };
  } catch {
    throw new Error("Invalid or ambiguous private command registration");
  }
}
