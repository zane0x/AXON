import { createHash } from "node:crypto";
import { pinTransfers, type AgentTransferPolicy } from "./agent-transfers.js";
import type { AgentObservationWait } from "./agent-observation-snapshot.js";
import type { AgentPorts } from "./agent-access.js";
import { stateSchema } from "./agent-planning.js";
import { token } from "./return-keys.js";
import { agentAdapter, rejectionPolicy, type AgentChannel, type AgentMessage, type SuperAgentHost, type SuperAgentHostOptions } from "./super-agent.js";
import type { AxonPlugin, InboundEvent, SourceAdapter, WorkPlugin } from "./types.js";

export type AgentRequestRef = Pick<AgentMessage, "id" | "principal" | "conversationRef">;

export interface AgentSubscription {
  /** Registered observer name and its own authenticated thread key. */
  readonly source: string;
  readonly thread: string;
}

export interface AgentObservationSource {
  /** The adapter name must equal the eventSource of its own private surface. */
  readonly source: SourceAdapter;
  readonly revision: string;
  /** Pure live policy. Both source policies must independently permit this scope. */
  authorize(link: { readonly source: string; readonly principalId: string; readonly conversationRef: string;
    readonly scope: string; readonly observer: string; readonly thread: string }): boolean;
  /** Pure synchronous extraction of public data from the authenticated event. */
  project(event: InboundEvent): { readonly revision: number; readonly value: string } | null;
}

export interface AgentSurface extends Pick<SuperAgentHostOptions, "source" | "readPolicy" | "authorize" | "deliver" |
    "receipt" | "assessor" | "conversation" | "withdrawal" | "overview" | "attention" | "successor"> {
  readonly durableIntake: NonNullable<SuperAgentHostOptions["durableIntake"]>;
  readonly observationWait?: AgentObservationWait;
  readonly transfers?: AgentTransferPolicy;
}

export interface AgentSourceHostOptions extends Pick<SuperAgentHostOptions,
    "name" | "execution" | "plan" | "verify" | "preflight" | "followUpRejected"> {
  readonly sources: readonly AgentSurface[];
  readonly observations?: readonly AgentObservationSource[];
  readonly ownership: "router";
  readonly memory: NonNullable<SuperAgentHostOptions["memory"]>;
}

export interface ObservationPort extends Pick<AgentObservationSource, "revision" | "authorize" | "project"> {
  current(): boolean;
}

// Only a selected adapter can reach this sink. HTTP event fields and
// ordinary SourceAdapter registrations never select a private projection.
export const privateObservation = Symbol("private observation");
export interface ObservationAdapter extends SourceAdapter {
  start(emit: (event: InboundEvent) => Promise<void>, current?: () => boolean): void | Promise<void>;
  [privateObservation](event: InboundEvent): Promise<void>;
}

function pin(input: AgentObservationSource) {
  const { source } = input;
  const { name, start, stop } = source;
  if (!start) throw Error("Observation source must be runnable");
  let selected: (() => boolean) | undefined;
  let owner: AgentPorts | undefined;
  const port: ObservationPort = Object.freeze({
    revision: token.parse(input.revision), authorize: input.authorize.bind(input), project: input.project.bind(input),
    current: () => selected?.() === true && source.name === name && source.start === start && source.stop === stop,
  });
  const adapter: ObservationAdapter = Object.freeze({
    name: token.parse(name),
    async start(emit: Parameters<typeof start>[0], current?: () => boolean) {
      if (selected || !current?.() || !owner?.active()) throw Error("Inactive observation source");
      selected = current;
      await start.call(source, emit);
      if (port.current()) await owner.observerSelected?.();
    },
    stop() {
      selected = undefined;
      return stop?.call(source);
    },
    async [privateObservation](event: InboundEvent) {
      if (!owner?.publish || !port.current() || event.source !== name) throw Error("Inactive observation source");
      await owner.publish(event);
    },
  });
  return { adapter, port, attach(ports: AgentPorts) {
    if (selected || owner?.active()) throw Error("Observation source already bound");
    owner = ports;
  } };
}

export function sourceHost(options: AgentSourceHostOptions,
    configure: (options: SuperAgentHostOptions, surface: string) => SuperAgentHost): SuperAgentHost {
  if ("source" in options || options.ownership !== "router" || !options.memory ||
      !Array.isArray(options.sources) || options.sources.length < 2) throw Error("Expected private sources and memory");
  // A reused single-source surface can carry extra fields even in typed callers.
  const hasAlerts = (value: object) => "alerts" in value && value.alerts !== undefined;
  if (hasAlerts(options) || options.sources.some(hasAlerts)) throw Error("Alerts require a single private source");
  // Delivery and successor authority belong to a single authenticated surface.
  // Never install a host-wide default or silently ignore a misplaced policy.
  if (("attention" in options && options.attention !== undefined) ||
      ("successor" in options && options.successor !== undefined)) {
    throw Error("Configure attention and successor on the private source");
  }
  const feeds = new Map<string, ReturnType<typeof pin>>();
  for (const input of options.observations ?? []) {
    const feed = pin(input);
    if (feeds.has(feed.adapter.name)) throw Error("Duplicate observation source");
    feeds.set(feed.adapter.name, feed);
  }
  const domains = new Map<string, WorkPlugin>();
  const labels = new Set<string>();
  const { name, execution, memory, ownership, plan } = options;
  const verify = options.verify.bind(options), preflight = options.preflight?.bind(options);
  const followUpRejected = options.followUpRejected?.bind(options);
  const channels = options.sources.map((item: AgentSurface) => {
    const { source, conversation, withdrawal, assessor, durableIntake, attention, successor } = item;
    if (attention !== undefined && !attention) throw Error("Invalid source attention");
    if (successor !== undefined && (!successor || !attention)) throw Error("Multi-source successors require a confirmed digest");
    const label = source.eventSource ?? source.kind + ":" + source.instanceId;
    if (labels.has(label) || !durableIntake) throw Error("Duplicate or incomplete private source");
    if ("followUpRejected" in item && item.followUpRejected !== undefined) throw Error("Use one shared verifier policy");
    labels.add(label);
    const surface = createHash("sha256").update(JSON.stringify(["axon.surface.v1", label])).digest("hex");
    const host = configure({ source, name, execution, ownership, memory, followUpRejected, overview: item.overview, plan: plan?.bind(options), verify, preflight,
      readPolicy: item.readPolicy.bind(item), authorize: item.authorize.bind(item), deliver: item.deliver.bind(item),
      receipt: item.receipt?.bind(item), conversation, withdrawal, assessor, durableIntake, attention, successor }, surface);
    const channel = host.channels[0] as AgentChannel;
    domains.set(surface, channel[agentAdapter].work);
    return channel;
  });
  for (const label of feeds.keys()) if (!labels.has(label)) throw Error("Missing observer surface");

  // The shared WorkPlugin dispatches only to the adapter pinned at admission.
  // Each adapter still checks the actual destination, task and live binding.
  const domain = (context: Readonly<Record<string, unknown>>) => {
    const key = stateSchema.parse(context.agent).route.surface;
    const plugin = key && domains.get(key);
    if (!plugin) throw Error("Unknown private surface");
    return plugin;
  };
  const work: WorkPlugin = {
    name, requiresVerification: true, matches: () => false, deriveGroupKey: () => undefined,
    createInitialPlan() { throw Error("Private source required"); },
    ...(followUpRejected && { followUpRejected: rejectionPolicy(followUpRejected) }),
    recheckAttemptAuthorization(ctx, signal) { return domain(ctx.context).recheckAttemptAuthorization!(ctx, signal); },
    verifyResult(ctx, ...args) { return domain(ctx.context).verifyResult(ctx, ...args); },
  };
  Object.freeze(work);
  const plugin: AxonPlugin = { name, register(ctx) {
    ctx.registerWorkPlugin(work);
    for (const feed of feeds.values()) ctx.registerSource(feed.adapter);
  } };
  const paired: AgentChannel[] = channels.map((channel: AgentChannel, index) => {
    const agent = channel[agentAdapter], feed = feeds.get(channel.source);
    const { observationWait, transfers } = options.sources[index];
    if (transfers !== undefined && (!observationWait || !execution.continuation || !feeds.size || followUpRejected)) {
      throw Error("Transfer requires an observation predicate, subscription and read-only continuation without repair");
    }
    return Object.freeze({ ...channel, [agentAdapter]: Object.freeze({
      ...agent, work, observer: feed?.port,
      satisfiesObservation: observationWait?.satisfies.bind(observationWait),
      transfers: transfers && pinTransfers(channel.source, channel.principalId, transfers),
      start(...args: Parameters<typeof agent.start>) {
        feed?.attach(args[2]);
        return agent.start(...args);
      },
    }) });
  });
  return Object.freeze({ plugin: Object.freeze(plugin), channels: Object.freeze(paired) });
}
