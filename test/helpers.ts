import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import {
  HttpWsServer,
  PluginRegistry,
  RouterService,
  SqliteStore,
} from "../src/core/index.js";
import { panicPlugin } from "../src/plugins/panic/index.js";
import { type NotificationPayload, definePlugin } from "../src/sdk/index.js";

export async function waitUntil(
  predicate: () => boolean | Promise<boolean>,
  timeoutMs = 5000,
  intervalMs = 20,
  label = "condition",
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await new Promise((r) => setTimeout(r, intervalMs));
  }
  throw new Error(`Timed out after ${timeoutMs}ms waiting for ${label}`);
}

export function createTempDbPath(prefix = "axon-test-"): {
  dir: string;
  dbPath: string;
  cleanup: () => void;
} {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), prefix));
  const dbPath = path.join(dir, "axon.db");
  return {
    dir,
    dbPath,
    cleanup: () => {
      fs.rmSync(dir, { recursive: true, force: true });
    },
  };
}

export async function startTestRouter(opts: {
  dbPath: string;
  authToken?: string;
  dispatchRecovery?: {operatorId:string;authToken:string};
  allowedWorkers?: string[];
  heartbeatIntervalMs?: number;
  heartbeatTimeoutMs?: number;
  progressStallTimeoutMs?: number;
  reconcileTimeoutMs?: number;
  decisionTimeoutMs?: number;
  now?: () => Date;
}) {
  const notifications: NotificationPayload[] = [];
  const store = new SqliteStore(opts.dbPath);
  const plugins = new PluginRegistry();
  await plugins.use(panicPlugin);
  await plugins.use(
    definePlugin({
      name: "test-notifier",
      register(ctx) {
        ctx.registerNotifier({
          name: "memory",
          async notify(payload) {
            notifications.push(payload);
          },
        });
      },
    }),
  );

  const router = new RouterService({
    store,
    plugins,
    allowedWorkers: opts.allowedWorkers ?? ["w-1", "w-2", "w-gpu"],
    heartbeatIntervalMs: opts.heartbeatIntervalMs ?? 200,
    heartbeatTimeoutMs: opts.heartbeatTimeoutMs ?? 5000,
    progressStallTimeoutMs: opts.progressStallTimeoutMs ?? 30000,
    reconcileTimeoutMs: opts.reconcileTimeoutMs ?? 30000,
    decisionTimeoutMs: opts.decisionTimeoutMs,
    now: opts.now,
  });

  const server = new HttpWsServer({
    router,
    host: "127.0.0.1",
    port: 0,
    authToken: opts.authToken ?? "test-secret-token",
    dispatchRecovery: opts.dispatchRecovery,
  });

  const addr = await server.start();

  return {
    store,
    plugins,
    router,
    server,
    addr,
    notifications,
    async close() {
      await server.stop();
      store.close();
    },
  };
}
