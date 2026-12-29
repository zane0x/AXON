#!/usr/bin/env node
import { agentAdapter, type AgentChannel } from "../sdk/super-agent.js";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";
import {
  HttpWsServer,
  type ModuleGoalPrincipal,
  PluginRegistry,
  RouterService,
  submitVerifiedConversationInput,
  SqliteStore,
} from "../core/index.js";
import { panicPlugin } from "../plugins/panic/index.js";
import { definePlugin, type ScopedInputAdapter, type ScopedInputHostHandle } from "../sdk/index.js";
import { runSimulatedWorkerCli } from "./sim-worker.js";
import { selectSources, SourceHost } from "./sources.js";

function parseFlags(argv: string[]): {
  positionals: string[];
  flags: Record<string, string | string[] | boolean>;
} {
  const positionals: string[] = [];
  const flags: Record<string, string | string[] | boolean> = {};
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (!a.startsWith("--")) {
      positionals.push(a);
      continue;
    }
    const key = a.slice(2);
    const next = argv[i + 1];
    if (!next || next.startsWith("--")) {
      flags[key] = true;
    } else {
      i++;
      if (
        key === "allow-worker" ||
        key === "plugin" ||
        key === "resource" ||
        key === "action"
      ) {
        const arr = Array.isArray(flags[key]) ? (flags[key] as string[]) : [];
        arr.push(next);
        flags[key] = arr;
      } else {
        flags[key] = next;
      }
    }
  }
  return { positionals, flags };
}

function getToken(flags: Record<string, string | string[] | boolean>): string {
  return (
    (typeof flags.token === "string" && flags.token) ||
    process.env.AXON_TOKEN ||
    "dev-shared-token"
  );
}

function getRouterUrl(
  flags: Record<string, string | string[] | boolean>,
): string {
  return (
    (typeof flags.url === "string" && flags.url) ||
    process.env.AXON_ROUTER_URL ||
    "http://127.0.0.1:8787"
  );
}

async function apiRequest(
  baseUrl: string,
  token: string,
  method: string,
  pathname: string,
  body?: unknown,
): Promise<unknown> {
  const res = await fetch(`${baseUrl.replace(/\/+$/, "")}${pathname}`, {
    method,
    headers: {
      "Content-Type": "application/json",
      Authorization: `Bearer ${token}`,
    },
    body: body !== undefined ? JSON.stringify(body) : undefined,
  });
  const text = await res.text();
  const data = text ? JSON.parse(text) : null;
  if (!res.ok) {
    throw new Error(`HTTP ${res.status}: ${JSON.stringify(data)}`);
  }
  return data;
}

async function main(): Promise<void> {
  const [group, sub, ...rest] = process.argv.slice(2);

  if (!group || group === "--help" || group === "-h" || group === "help") {
    printHelp();
    return;
  }

  if (group === "router" && sub === "machine-results") {
    const { flags } = parseFlags(rest);
    if (rest.filter(arg => arg === "--db" || arg.startsWith("--db=")).length > 1 ||
        rest.some(arg => arg.startsWith("--db=")) ||
        (flags.db !== undefined && (typeof flags.db !== "string" || !flags.db.trim() || flags.db === ":memory:" ||
          flags.db.includes("\0")))) {
      throw new Error("--db requires one nonempty path to an existing SQLite database");
    }
    const db = flags.db ?? path.join(os.homedir(), ".axon", "axon.db");
    const numericFlag = (name: string, fallback: number) => {
      const value = flags[name];
      if (value === undefined) return fallback;
      if (typeof value !== "string" || !/^\d+$/.test(value)) throw new Error(`--${name} requires an integer`);
      return Number(value);
    };
    console.log(JSON.stringify(SqliteStore.readMachineResults(db, numericFlag("after", 0), numericFlag("limit", 100))));
    return;
  }

  if (group === "router" && sub === "start") {
    const { flags, positionals } = parseFlags(rest);
    if (flags.source !== undefined && (positionals.length || rest.some(arg => arg.startsWith("--plugin=")) ||
        rest.filter(arg => arg === "--plugin").length !== (Array.isArray(flags.plugin) ? flags.plugin.length : 0))) {
      throw new Error("--source requires explicit option values and --plugin paths");
    }
    const option = (name: string): string | undefined => {
      const spellings = rest.filter(arg => arg === "--" + name || arg.startsWith("--" + name + "="));
      const value = flags[name];
      if (spellings.length > 1 || spellings.some(arg => arg.includes("=")) ||
          (value !== undefined && (typeof value !== "string" || !value.trim()))) {
        throw new Error(`--${name} requires one explicit value`);
      }
      return value as string | undefined;
    };
    const timeout = option("decision-timeout-ms");
    const decisionTimeoutMs = timeout === undefined ? undefined : Number(timeout);
    if (timeout !== undefined && (!/^[0-9]+(?![\s\S])/.test(timeout) || !Number.isSafeInteger(decisionTimeoutMs) ||
        decisionTimeoutMs! < 1 || decisionTimeoutMs! > 30_000)) {
      throw new Error("--decision-timeout-ms requires an integer from 1 through 30000");
    }
    const principalFile = option("plugin-principals");
    let bindings: readonly ModuleGoalPrincipal[] | undefined;
    if (principalFile !== undefined) {
      const fd = fs.openSync(principalFile, fs.constants.O_RDONLY | fs.constants.O_NONBLOCK);
      try {
        const stat = fs.fstatSync(fd);
        if (!stat.isFile() || stat.size > 65_536) throw new Error("--plugin-principals requires a regular JSON file up to 64 KiB");
        const contents = Buffer.alloc(65_537);
        let size = 0, bytes = 0;
        while (size < contents.length && (bytes = fs.readSync(fd, contents, size, contents.length - size, null)) > 0) size += bytes;
        if (size > 65_536) throw new Error("--plugin-principals exceeds 64 KiB");
        const value: unknown = JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(contents.subarray(0, size)));
        if (!Array.isArray(value)) throw new Error("--plugin-principals must contain a JSON array of triples");
        bindings = value;
      } finally { fs.closeSync(fd); }
      const pluginCount = rest.filter(arg => arg === "--plugin" || arg.startsWith("--plugin=")).length;
      if (!Array.isArray(flags.plugin) || pluginCount !== flags.plugin.length ||
          rest.some(arg => arg.startsWith("--plugin="))) throw new Error("--plugin-principals requires explicit --plugin paths");
    }
    const adapterPath = option("scoped-input-adapter");
    const returnPath = option("return-channels");
    const agentPath = option("super-agent");
    const principalId = option("super-agent-verifier");
    const revision = option("super-agent-verifier-revision");
    if ((principalId || revision) && (!agentPath || !principalId || !revision)) {
      throw new Error("--super-agent-verifier and --super-agent-verifier-revision require each other and --super-agent");
    }
    let agent: import("../sdk/index.js").SuperAgentHost | undefined;
    if (agentPath) {
      if (returnPath || positionals.length || (!path.isAbsolute(agentPath) && !agentPath.startsWith("./") &&
          !agentPath.startsWith("../"))) throw new Error("--super-agent requires one local module and owns its return channels");
      const file = fs.realpathSync(agentPath);
      if (!fs.statSync(file).isFile()) throw new Error("Expected a regular agent module");
      agent = (await import(pathToFileURL(file).href)).default;
      if (!agent || typeof agent.plugin?.register !== "function" || !Array.isArray(agent.channels) ||
          !agent.channels.length || (!(agent.channels[0] as AgentChannel)[agentAdapter] &&
          (!("worker" in agent) || typeof agent.worker !== "function"))) throw new Error("Expected a Super Agent");
    }
    let returnChannels: readonly import("../sdk/index.js").ReturnChannel[] | undefined;
    if (agent) returnChannels = agent.channels;
    if (returnPath !== undefined) {
      try {
        if (parseFlags(rest).positionals.length ||
            (!path.isAbsolute(returnPath) && !returnPath.startsWith("./") && !returnPath.startsWith("../"))) throw new Error();
        const file = fs.realpathSync(returnPath);
        if (!fs.statSync(file).isFile()) throw new Error();
        const loaded = await import(pathToFileURL(file).href);
        if (!Array.isArray(loaded.default)) throw new Error();
        returnChannels = loaded.default;
      } catch {
        throw new Error("--return-channels requires one local module exporting a default array");
      }
    }
    let scopedAdapter: ScopedInputAdapter | undefined;
    if (adapterPath) {
      if (!path.isAbsolute(adapterPath) && !adapterPath.startsWith("./") && !adapterPath.startsWith("../")) {
        throw new Error("--scoped-input-adapter requires one explicit local module path");
      }
      const adapterFile = fs.realpathSync(adapterPath);
      if (!fs.statSync(adapterFile).isFile()) throw new Error("--scoped-input-adapter requires a regular local module");
      const module = await import(pathToFileURL(adapterFile).href) as {default?: ScopedInputAdapter};
      const candidate = module.default;
      if (!candidate || typeof candidate.authorize !== "function" || typeof candidate.readVisible !== "function" ||
          typeof candidate.connect !== "function" || typeof candidate.journal?.selection !== "function") {
        throw new Error("Scoped input adapter requires an authorized default adapter");
      }
      scopedAdapter = candidate;
    }
    const host = (typeof flags.host === "string" && flags.host) || "127.0.0.1";
    const port = Number(flags.port ?? 8787);
    const dbPath =
      (typeof flags.db === "string" && flags.db) ||
      path.join(os.homedir(), ".axon", "axon.db");
    const token = getToken(flags);
    const allowedWorkers = Array.isArray(flags["allow-worker"])
      ? flags["allow-worker"]
      : ["sim-worker-1", "codex-local", "flower-remote"];

    const plugins = new PluginRegistry();
    await plugins.use(panicPlugin);
    await plugins.use(
      definePlugin({
        name: "cli-stdout-notifier",
        register(ctx) {
          ctx.registerNotifier({
            name: "stdout",
            async notify(payload) {
              console.log(
                JSON.stringify({
                  notification: payload.kind,
                  taskId: payload.taskId,
                  attemptId: payload.attemptId,
                  summary: payload.summary,
                  ...(payload.kind === "review_required" ? { review: payload.review, idempotencyKey: payload.idempotencyKey } : {}),
                }),
              );
            },
          });
        },
      }),
    );

    if (Array.isArray(flags.plugin)) {
      await plugins.loadFromPaths(flags.plugin, bindings);
    }
    if (agent) {
      if (plugins.getWorkPlugin(agent.plugin.name)) throw new Error("Duplicate agent work plugin");
      await plugins.use(agent.plugin, principalId && revision ? { goalPrincipal: { principalId, revision } } : undefined);
    }
    const sources = selectSources(rest, plugins);

    const store = new SqliteStore(dbPath);
    const router = new RouterService({
      store,
      plugins,
      allowedWorkers,
      decisionTimeoutMs,
      returnChannels,
      ...(scopedAdapter ? {scopedGoalInput:{authorize:scopedAdapter.authorize.bind(scopedAdapter)}} : {}),
      recordMachineResults: flags["record-machine-results"] === true,
    });
    const recoveryToken = process.env.AXON_RECOVERY_OPERATOR_TOKEN;
    const recoveryOperator = process.env.AXON_RECOVERY_OPERATOR_ID;
    if ((recoveryToken && !recoveryOperator) || (!recoveryToken && recoveryOperator)) {
      throw new Error("Result recovery requires both AXON_RECOVERY_OPERATOR_ID and AXON_RECOVERY_OPERATOR_TOKEN");
    }
    const dispatchRecoveryToken = process.env.AXON_DISPATCH_RECOVERY_OPERATOR_TOKEN;
    const dispatchRecoveryOperator = process.env.AXON_DISPATCH_RECOVERY_OPERATOR_ID;
    if ((dispatchRecoveryToken !== undefined || dispatchRecoveryOperator !== undefined) &&
        (!dispatchRecoveryToken || !dispatchRecoveryOperator)) {
      throw new Error("Dispatch recovery requires both AXON_DISPATCH_RECOVERY_OPERATOR_ID and AXON_DISPATCH_RECOVERY_OPERATOR_TOKEN");
    }
    const grantToken=process.env.AXON_CAPABILITY_GRANT_OPERATOR_TOKEN;
    const grantOperator=process.env.AXON_CAPABILITY_GRANT_OPERATOR_ID;
    if((grantToken!==undefined || grantOperator!==undefined) && (!grantToken || !grantOperator))
      throw new Error("Capability grants require both AXON_CAPABILITY_GRANT_OPERATOR_ID and AXON_CAPABILITY_GRANT_OPERATOR_TOKEN");
    const monetaryToken = process.env.AXON_MONETARY_BUDGET_OPERATOR_TOKEN;
    const monetaryOperator = process.env.AXON_MONETARY_BUDGET_OPERATOR_ID;
    if ((monetaryToken !== undefined || monetaryOperator !== undefined) && (!monetaryToken || !monetaryOperator)) {
      throw new Error("Monetary budget requires both AXON_MONETARY_BUDGET_OPERATOR_ID and AXON_MONETARY_BUDGET_OPERATOR_TOKEN");
    }
    const server = new HttpWsServer({
      router,
      host,
      port,
      authToken: token,
      ...(recoveryToken && recoveryOperator ? { resultRecovery: { authToken: recoveryToken, operatorId: recoveryOperator } } : {}),
      ...(dispatchRecoveryToken && dispatchRecoveryOperator ? { dispatchRecovery: {authToken:dispatchRecoveryToken,operatorId:dispatchRecoveryOperator} } : {}),
      ...(grantToken && grantOperator ? {capabilityGrants:{authToken:grantToken,operatorId:grantOperator}} : {}),
      ...(monetaryToken && monetaryOperator ? { monetaryBudget: { authToken: monetaryToken, operatorId: monetaryOperator } } : {}),
      supervisorIntervalMs: agent?.channels.some(channel => (channel as AgentChannel)[agentAdapter]?.attention) ? 500 : 5000,
    });

    const adapterShutdown = new AbortController();
    let hostLive = false;
    if (scopedAdapter) {
      const adapter = scopedAdapter;
      const handle: ScopedInputHostHandle = {
        submit: (input, proposal) => !hostLive ? {status:"disabled"} :
          submitVerifiedConversationInput(input,proposal,{journal:adapter.journal,readVisible:adapter.readVisible.bind(adapter),
            append:command=>router.appendScopedGoalInput(command)}),
        receipt: (binding, receiptId) => !hostLive ? {status:"disabled"} :
          router.readScopedGoalInputReceipt(binding.actorId,binding.conversationId,receiptId),
      };
      try { await adapter.connect(Object.freeze(handle),adapterShutdown.signal); } catch {
        adapterShutdown.abort();
        await server.stop();
        store.close();
        throw new Error("Scoped input adapter startup failed");
      }
    }
    // Close both private gates on the signal itself, even during startup or
    // while another adapter is draining. Server.stop awaits the same drain.
    let closingReturns = false;
    const closeReturns = () => {
      if (closingReturns) return;
      closingReturns = true;
      setTimeout(() => process.exit(1), 5000);
      void router.stopReturnChannels().catch(() => process.exit(1));
    };
    if (returnChannels) {
      process.once("SIGINT", closeReturns);
      process.once("SIGTERM", closeReturns);
    }
    // The adapter must hydrate authoritative local grants before recovery or any Worker can access the Router.
    const info = await server.start().catch(async err => {
      if (returnChannels && !closingReturns) setTimeout(() => process.exit(1), 5000);
      await server.stop();
      adapterShutdown.abort();
      store.close();
      throw err;
    });
    const sourceHost = new SourceHost();
    let stopping = false;
    const shutdown = async (code: number) => {
      if (stopping) return;
      stopping = true;
      hostLive = false;
      // Never close SQLite under an unfinished source delivery. A stuck plugin
      // forces process termination and normal durable recovery on the next boot.
      if (sources.length) setTimeout(() => {
        console.error("Source shutdown timed out");
        process.exit(1);
      }, 5000);
      try { await sourceHost.stop(); } catch {
        console.error("Source shutdown failed");
        code = 1;
      }
      await server.stop();
      adapterShutdown.abort();
      store.close();
      process.exit(code);
    };
    process.on("SIGINT", () => void shutdown(0));
    process.on("SIGTERM", () => void shutdown(0));
    try {
      await sourceHost.start(sources, event => router.ingestEvent(event));
    } catch {
      if (!stopping) console.error("Source startup failed");
      return shutdown(1);
    }
    if (stopping) return;
    hostLive = true;
    console.log(
      JSON.stringify({
        event: "router_started",
        url: info.url,
        wsUrl: info.wsUrl,
        dbPath,
        allowedWorkers,
      }),
    );

    return;
  }

  if (group === "worker" && sub === "sim") {
    await runSimulatedWorkerCli(rest);
    return;
  }

  if (group === "event" && sub === "send") {
    const { positionals, flags } = parseFlags(rest);
    const file = positionals[0];
    if (!file) throw new Error("Usage: axon event send <file> --url <url>");
    const raw = JSON.parse(fs.readFileSync(file, "utf8"));
    const out = await apiRequest(
      getRouterUrl(flags),
      getToken(flags),
      "POST",
      "/api/v1/events",
      raw,
    );
    console.log(JSON.stringify(out, null, 2));
    return;
  }

  if (group === "task") {
    const { positionals, flags } = parseFlags(rest);
    const url = getRouterUrl(flags);
    const token = getToken(flags);

    if (sub === "list") {
      const out = await apiRequest(url, token, "GET", "/api/v1/tasks");
      console.log(JSON.stringify(out, null, 2));
      return;
    }
    if (sub === "show") {
      const taskId = positionals[0];
      if (!taskId) throw new Error("Usage: axon task show <taskId>");
      const out = await apiRequest(
        url,
        token,
        "GET",
        `/api/v1/tasks/${encodeURIComponent(taskId)}`,
      );
      console.log(JSON.stringify(out, null, 2));
      return;
    }
    if (sub === "input") {
      const [taskId, ...textParts] = positionals;
      const content = textParts.join(" ");
      if (!taskId || !content) {
        throw new Error(
          "Usage: axon task input <taskId> <text> [--non-substantive] [--reply-to <reqId>]",
        );
      }
      const out = await apiRequest(
        url,
        token,
        "POST",
        `/api/v1/tasks/${encodeURIComponent(taskId)}/input`,
        {
          content,
          substantive: !flags["non-substantive"],
          replyToRequestId:
            typeof flags["reply-to"] === "string"
              ? flags["reply-to"]
              : undefined,
        },
      );
      console.log(JSON.stringify(out, null, 2));
      return;
    }
    if (sub === "cancel") {
      const taskId = positionals[0];
      if (!taskId) throw new Error("Usage: axon task cancel <taskId>");
      const out = await apiRequest(
        url,
        token,
        "POST",
        `/api/v1/tasks/${encodeURIComponent(taskId)}/cancel`,
        {
          reason:
            typeof flags.reason === "string"
              ? flags.reason
              : "cancelled via CLI",
        },
      );
      console.log(JSON.stringify(out, null, 2));
      return;
    }
    if (sub === "reverify") {
      const taskId = positionals[0];
      const attemptId =
        typeof flags.attempt === "string" ? flags.attempt : undefined;
      const expectedInputVersion =
        typeof flags["input-version"] === "string"
          ? Number(flags["input-version"])
          : NaN;
      if (
        !taskId ||
        !attemptId ||
        !Number.isInteger(expectedInputVersion) ||
        expectedInputVersion <= 0
      ) {
        throw new Error(
          "Usage: axon task reverify <taskId> --attempt <attemptId> --input-version <n> --url <url>",
        );
      }
      const out = await apiRequest(
        url,
        token,
        "POST",
        `/api/v1/tasks/${encodeURIComponent(taskId)}/reverify`,
        {
          attemptId,
          expectedInputVersion,
        },
      );
      console.log(JSON.stringify(out, null, 2));
      return;
    }
    if (sub === "approve") {
      const taskId = positionals[0];
      const approvalKey =
        typeof flags.key === "string" ? flags.key : undefined;
      if (!taskId || !approvalKey) {
        throw new Error(
          "Usage: axon task approve <taskId> --key <approvalKey> [--by <actor>] [--note <text>] --url <url>",
        );
      }
      const out = await apiRequest(
        url,
        token,
        "POST",
        `/api/v1/tasks/${encodeURIComponent(taskId)}/approve`,
        {
          approvalKey,
          approvedBy: typeof flags.by === "string" ? flags.by : undefined,
          note: typeof flags.note === "string" ? flags.note : undefined,
        },
      );
      console.log(JSON.stringify(out, null, 2));
      return;
    }
    if (sub === "revoke") {
      const taskId = positionals[0];
      const actions = Array.isArray(flags.action)
        ? flags.action
        : typeof flags.action === "string"
          ? [flags.action]
          : undefined;
      const approvalKeys =
        typeof flags.key === "string" ? [flags.key] : undefined;
      if (!taskId || (!actions && !approvalKeys)) {
        throw new Error(
          "Usage: axon task revoke <taskId> [--action <action> ...] [--key <approvalKey>] [--reason <text>] --url <url>",
        );
      }
      const out = await apiRequest(
        url,
        token,
        "POST",
        `/api/v1/tasks/${encodeURIComponent(taskId)}/revoke`,
        {
          actions,
          approvalKeys,
          reason:
            typeof flags.reason === "string" ? flags.reason : "revoked via CLI",
        },
      );
      console.log(JSON.stringify(out, null, 2));
      return;
    }
    if (sub === "grant-starts") {
      const taskId = positionals[0];
      const num = (name: string) => typeof flags[name] === "string" ? Number(flags[name]) : NaN;
      const expectedInputVersion = num("input-version");
      const childPlanVersion = num("plan-version");
      const expectedStartsUsed = num("starts-used");
      const maxStarts = num("max-starts");
      const maxConcurrent = flags["max-concurrent"] === undefined ? undefined : num("max-concurrent");
      const idempotencyKey = typeof flags.key === "string" ? flags.key : undefined;
      const expectedPlanSha256 = typeof flags["plan-sha256"] === "string" ? flags["plan-sha256"] : undefined;
      if (!taskId || !idempotencyKey || !expectedPlanSha256 ||
          ![expectedInputVersion, childPlanVersion, expectedStartsUsed, maxStarts].every(Number.isInteger) ||
          (maxConcurrent !== undefined && !Number.isInteger(maxConcurrent))) {
        throw new Error(
          "Usage: axon task grant-starts <taskId> --key <idempotencyKey> --input-version <n> --plan-version <n> --plan-sha256 <sha256> --starts-used <n> --max-starts <n> [--max-concurrent <n>] [--start-before <rfc3339>] [--reason <text>] --url <url>",
        );
      }
      const out = await apiRequest(
        url,
        token,
        "POST",
        `/api/v1/tasks/${encodeURIComponent(taskId)}/child-plan/start-grants`,
        {
          idempotencyKey,
          expectedInputVersion,
          childPlanVersion,
          expectedPlanSha256,
          expectedStartsUsed,
          maxStarts,
          maxConcurrent,
          startBefore: typeof flags["start-before"] === "string" ? flags["start-before"] : undefined,
          reason: typeof flags.reason === "string" ? flags.reason : undefined,
        },
      );
      console.log(JSON.stringify(out, null, 2));
      return;
    }
    if (sub === "retry") {
      const taskId = positionals[0];
      if (!taskId) {
        throw new Error(
          "Usage: axon task retry <taskId> [--reason <text>] --url <url>",
        );
      }
      const out = await apiRequest(
        url,
        token,
        "POST",
        `/api/v1/tasks/${encodeURIComponent(taskId)}/retry`,
        {
          reason:
            typeof flags.reason === "string"
              ? flags.reason
              : "retried via CLI",
        },
      );
      console.log(JSON.stringify(out, null, 2));
      return;
    }
    if (sub === "rebind") {
      const taskId = positionals[0];
      const idempotencyKey = typeof flags.key === "string" ? flags.key : undefined;
      const expectedInputVersion =
        typeof flags["input-version"] === "string" ? Number(flags["input-version"]) : NaN;
      const expectedPriorAttemptId =
        typeof flags["prior-attempt"] === "string" ? flags["prior-attempt"] : undefined;
      const mode = typeof flags.mode === "string" ? flags.mode : "release_worker_pin";
      const reason = typeof flags.reason === "string" ? flags.reason : "rebound via CLI";
      if (
        !taskId ||
        !idempotencyKey ||
        !expectedPriorAttemptId ||
        !Number.isInteger(expectedInputVersion) ||
        expectedInputVersion <= 0
      ) {
        throw new Error(
          "Usage: axon task rebind <taskId> --key <idempotencyKey> --input-version <n> --prior-attempt <attemptId> [--mode release_worker_pin|reconfirm_same_worker] [--reason <text>] --url <url>",
        );
      }
      const out = await apiRequest(
        url,
        token,
        "POST",
        `/api/v1/tasks/${encodeURIComponent(taskId)}/rebind`,
        {
          idempotencyKey,
          expectedInputVersion,
          expectedPriorAttemptId,
          mode,
          reason,
        },
      );
      console.log(JSON.stringify(out, null, 2));
      return;
    }
  }

  printHelp();
  process.exit(1);
}

function printHelp(): void {
  console.log(`AXON — SPA Task Router & Control Plane

Usage:
  axon router start [--host 127.0.0.1] [--port 8787] [--db ~/.axon/axon.db] [--token <token>] [--allow-worker <id> ...] [--plugin <path> ...] [--source <name> ...] [--plugin-principals <json-file>] [--scoped-input-adapter <local-module>] [--decision-timeout-ms <1..30000>] [--record-machine-results]
  axon router machine-results [--db ~/.axon/axon.db] [--after 0] [--limit 100]
  axon worker sim [--url http://127.0.0.1:8787] [--worker-id sim-worker-1] [--token <token>] [--no-append] [--no-query] [--no-cancel] [--no-resume] [--resource <res> ...]
  axon event send <json-file> --url <url> [--token <token>]
  axon task list --url <url> [--token <token>]
  axon task show <taskId> --url <url> [--token <token>]
  axon task input <taskId> <text> --url <url> [--token <token>] [--non-substantive] [--reply-to <reqId>]
  axon task cancel <taskId> --url <url> [--token <token>] [--reason <text>]
  axon task reverify <taskId> --attempt <attemptId> --input-version <n> --url <url> [--token <token>]
  axon task approve <taskId> --key <approvalKey> [--by <actor>] [--note <text>] --url <url> [--token <token>]
  axon task revoke <taskId> [--action <action> ...] [--key <approvalKey>] [--reason <text>] --url <url> [--token <token>]
  axon task retry <taskId> [--reason <text>] --url <url> [--token <token>]
  axon task rebind <taskId> --key <idempotencyKey> --input-version <n> --prior-attempt <attemptId> [--mode release_worker_pin|reconfirm_same_worker] [--reason <text>] --url <url> [--token <token>]
  axon task grant-starts <taskId> --key <idempotencyKey> --input-version <n> --plan-version <n> --plan-sha256 <sha256> --starts-used <n> --max-starts <n> [--max-concurrent <n>] [--start-before <rfc3339>] [--reason <text>] --url <url> [--token <token>]

Optional private return adapters
  axon router start --super-agent ./agent.mjs [--super-agent-verifier <id> --super-agent-verifier-revision <revision>] [other router options]
  axon router start --return-channels <local-module> [other router options]
`);
}

main().catch((err) => {
  console.error(err instanceof Error ? err.message : String(err));
  process.exit(1);
});
