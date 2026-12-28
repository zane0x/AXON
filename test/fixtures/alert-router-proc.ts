import { HttpWsServer, PluginRegistry, RouterService, SqliteStore } from "../../src/core/index.js";
import { defineSuperAgentHost, type AgentAlertAction, type AgentAlertEvent, type AgentDigest,
  type AgentInbox, type AgentJob, type ReturnReceipt } from "../../src/sdk/index.js";

function arg(name: string): string {
  const idx = process.argv.indexOf(name);
  if (idx < 0 || idx + 1 >= process.argv.length) throw new Error(`Missing ${name}`);
  return process.argv[idx + 1];
}

const dbPath = arg("--db");
const config = JSON.parse(arg("--config")) as {
  nowMs: number;
  sourceRevision?: string;
  feed?: string;
  key?: string;
  prompt?: string;
  notice?: string;
  consent?: boolean;
  member?: boolean;
  policy?: string;
  scopes?: string[];
  busy?: boolean;
  silent?: boolean;
  verifyResult?: boolean;
  verifyExpectedRevision?: number;
  verifyExpectedEventId?: string;
  reminderOutcome?: ReturnReceipt;
};

let ms = config.nowMs;
const feed = config.feed ?? "library";
const key = config.key ?? "book-7";
const prompt = config.prompt ?? "Tell you when it is available?";
const notice = config.notice ?? "Blue is available.";
const loan = { available: false, branch: "East" };
const available = { available: true, branch: "East" };
const proposal = { key, revision: 1, value: loan, when: available, prompt, notice };

const gate = {
  consent: config.consent ?? true,
  member: config.member ?? true,
  policy: config.policy ?? "p1",
  scopes: config.scopes ?? ["books"],
  busy: config.busy ?? false,
  silent: config.silent ?? false,
  verifyResult: config.verifyResult ?? true,
  verifyExpectedRevision: config.verifyExpectedRevision,
  verifyExpectedEventId: config.verifyExpectedEventId,
  reminderOutcome: (config.reminderOutcome ?? "sent") as ReturnReceipt,
  armAuthorizeBarrier: false,
  armVerifyBarrier: false,
  releaseAuthorize: undefined as (() => void) | undefined,
};

const stats = {
  authorizeCalls: 0,
  currentCalls: 0,
  verifyCalls: [] as { eventId: string; revision: number; value: unknown }[],
  deliveries: [] as AgentDigest[],
  receiptCalls: 0,
};

let inbox!: AgentInbox;

const host = defineSuperAgentHost({
  name: "catalog",
  ownership: "router",
  execution: { revision: "v1" },
  memory: {},
  source: {
    kind: "library",
    instanceId: "shop",
    eventSource: "chat",
    principalId: "reader",
    selfActorId: "bot",
    revision: config.sourceRevision ?? "s1",
    start(_fn, access) {
      inbox = access!;
    },
  },
  durableIntake: { ttlMs: 600_000, isMember: () => gate.member },
  readPolicy: () => ({
    revision: gate.policy,
    sourceEnabled: true,
    principalAuthorized: true,
    allowedScopes: gate.scopes,
  }),
  conversation: {
    name: "desk",
    questions: {},
    replies: {},
    propose: () => ({ kind: "delegate" as const, scope: "books", summary: "Check a title" }),
    authorize: () => true,
    deliver: () => "sent",
  },
  attention: {
    windowMs: 1000,
    maxChars: 200,
    decide: () => gate.silent ? "silent" : gate.busy ? "hold" : "interrupt",
    receipt: () => {
      stats.receiptCalls += 1;
      return "unknown";
    },
    deliver(digest) {
      stats.deliveries.push(digest);
      return digest.reminder ? gate.reminderOutcome : "sent";
    },
  },
  alerts: {
    revision: "alerts-v1",
    feed,
    ttlMs: 90_000,
    offer: () => proposal,
    current: () => {
      stats.currentCalls += 1;
      return gate.consent;
    },
    verify: async change => {
      stats.verifyCalls.push({ eventId: change.eventId, revision: change.revision, value: change.value });
      if (gate.armVerifyBarrier) {
        gate.armVerifyBarrier = false;
        process.send?.({ type: "verify_barrier", eventId: change.eventId, revision: change.revision });
        await new Promise<void>(() => {});
      }
      if (gate.verifyExpectedRevision !== undefined && change.revision !== gate.verifyExpectedRevision) return false;
      if (gate.verifyExpectedEventId !== undefined && change.eventId !== gate.verifyExpectedEventId) return false;
      return gate.verifyResult;
    },
  },
  verify: (job: AgentJob, text: string) => job.request === "Is Blue available?" && text === "On loan",
  authorize: async () => {
    stats.authorizeCalls += 1;
    if (gate.armAuthorizeBarrier) {
      gate.armAuthorizeBarrier = false;
      process.send?.({ type: "authorize_barrier" });
      await new Promise<void>(resolve => {
        gate.releaseAuthorize = resolve;
      });
    }
    return true;
  },
  deliver: () => "sent",
});

const store = new SqliteStore(dbPath);
const plugins = new PluginRegistry();
await plugins.use(host.plugin);
const router = new RouterService({
  store,
  plugins,
  allowedWorkers: ["reader"],
  returnChannels: host.channels,
  now: () => new Date(ms),
});
const server = new HttpWsServer({ router, host: "127.0.0.1", port: 0, authToken: "fixture" });
const { url } = await server.start();

process.on("message", async (msg: {
  id?: number;
  type: string;
  event?: AgentAlertEvent;
  action?: AgentAlertAction;
  delay?: number;
  patch?: Partial<typeof gate>;
}) => {
  try {
    if (msg.type === "arm_authorize_barrier") {
      gate.armAuthorizeBarrier = true;
      process.send?.({ id: msg.id, ok: true });
    } else if (msg.type === "arm_verify_barrier") {
      gate.armVerifyBarrier = true;
      process.send?.({ id: msg.id, ok: true });
    } else if (msg.type === "publish") {
      void inbox.alerts!.publish(msg.event!);
      process.send?.({ id: msg.id, ok: true });
    } else if (msg.type === "publish_wait") {
      await inbox.alerts!.publish(msg.event!);
      process.send?.({ id: msg.id, ok: true });
    } else if (msg.type === "respond") {
      const ok = await inbox.alerts!.respond(msg.action!);
      process.send?.({ id: msg.id, ok, result: ok });
    } else if (msg.type === "flush") {
      ms += msg.delay ?? 0;
      await router.flushPendingNotifications();
      process.send?.({ id: msg.id, ok: true, stats, nowMs: ms });
    } else if (msg.type === "set_gate") {
      Object.assign(gate, msg.patch);
      process.send?.({ id: msg.id, ok: true });
    } else if (msg.type === "stats") {
      process.send?.({ id: msg.id, ok: true, stats, nowMs: ms });
    } else if (msg.type === "stop") {
      const stopPromise = server.stop();
      // Release any held authorize barrier during teardown so graceful shutdown completes.
      gate.releaseAuthorize?.();
      await stopPromise;
      store.close();
      process.send?.({ id: msg.id, ok: true });
      process.exit(0);
    }
  } catch (err) {
    process.send?.({ id: msg.id, ok: false, error: err instanceof Error ? err.message : String(err) });
  }
});

process.send?.({ type: "ready", url, stats, nowMs: ms });
