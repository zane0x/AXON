import { type ChildProcess, spawn } from "node:child_process";
import fs from "node:fs";
import path from "node:path";
import { describe, expect, it } from "vitest";
import { SimulatedWorkerAdapter } from "../examples/sim-worker/simulated-worker.js";
import { FileWorkerStateStore, WorkerClient } from "../src/worker-sdk/index.js";
import { createTempDbPath, startTestRouter, waitUntil } from "./helpers.js";

function spawnQueryableWorker(opts: {
  url: string;
  workerId: string;
  token: string;
  runtimeFile: string;
  dropAccept?: boolean;
  queryMode?: "normal" | "unknown" | "unsupported";
}): { child: ChildProcess; logs: () => string } {
  const script = path.resolve(
    process.cwd(),
    "test/fixtures/queryable-worker-proc.ts",
  );
  const argv = [
    "--import",
    "tsx",
    script,
    "--url",
    opts.url,
    "--worker-id",
    opts.workerId,
    "--token",
    opts.token,
    "--runtime-file",
    opts.runtimeFile,
  ];
  if (opts.dropAccept) argv.push("--drop-accept");
  if (opts.queryMode) argv.push("--query-mode", opts.queryMode);

  const child = spawn(process.execPath, argv, {
    stdio: ["ignore", "pipe", "pipe"],
  });
  let buf = "";
  child.stdout?.on("data", (d) => {
    buf += d.toString();
  });
  child.stderr?.on("data", (d) => {
    buf += d.toString();
  });
  return { child, logs: () => buf };
}

async function killAndWait(child: ChildProcess, signal: NodeJS.Signals): Promise<void> {
  if (child.exitCode !== null || child.signalCode !== null) return;
  await new Promise<void>((resolve) => {
    child.once("exit", () => resolve());
    child.kill(signal);
  });
}

describe("P0 worker process crash recovery (SIGKILL & restart)", () => {
  it("2A. recovers same Attempt via attempt.query after accept-ack loss + SIGKILL + worker process restart", async () => {
    const tmp = createTempDbPath("axon-wcrash-");
    const runtimeFile = path.join(tmp.dir, "external-runtime.json");
    const env = await startTestRouter({
      dbPath: tmp.dbPath,
      authToken: "crash-tok",
      allowedWorkers: ["w-crash"],
    });

    const p1 = spawnQueryableWorker({
      url: env.addr.url,
      workerId: "w-crash",
      token: "crash-tok",
      runtimeFile,
      dropAccept: true,
    });
    let p2: ReturnType<typeof spawnQueryableWorker> | null = null;

    try {
      await waitUntil(() => p1.logs().includes("worker_ready"), 10000);

      const { taskId } = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: { service: "billing", panicType: "panic", topFrame: "b.go:7" },
      });

      // Wait until Process #1 started execution in external runtime (with accept-ack dropped)
      await waitUntil(() => {
        if (!fs.existsSync(runtimeFile)) return false;
        const ledger = JSON.parse(fs.readFileSync(runtimeFile, "utf8"));
        return ledger.startCount === 1;
      }, 5000);

      const attemptId = env.store.getTask(taskId!)!.activeAttemptId!;
      expect(env.store.getAttempt(attemptId)!.status).toBe("DISPATCHING");

      // SIGKILL Worker Process #1 abruptly!
      await killAndWait(p1.child, "SIGKILL");
      await waitUntil(
        () => env.store.getAttempt(attemptId)!.status === "NEEDS_RECONCILE",
        3000,
      );

      // Start fresh Worker Process #2 (zero shared memory, same external runtime)
      p2 = spawnQueryableWorker({
        url: env.addr.url,
        workerId: "w-crash",
        token: "crash-tok",
        runtimeFile,
      });
      await waitUntil(() => p2!.logs().includes("worker_ready"), 10000);

      // Router reconciles same Attempt via attempt.query -> RUNNING with zero relaunch!
      await waitUntil(
        () => env.store.getAttempt(attemptId)!.status === "RUNNING",
        5000,
      );
      expect(env.store.listAttemptsByTask(taskId!)).toHaveLength(1);
      const ledgerMid = JSON.parse(fs.readFileSync(runtimeFile, "utf8"));
      expect(ledgerMid.startCount).toBe(1);
      expect(env.store.getAttempt(attemptId)!.executionHandle).toBe(
        ledgerMid.executions[attemptId].executionHandle,
      );

      // Trigger completion in external runtime -> Process #2 delivers result via attachAttempt callbacks
      ledgerMid.executions[attemptId].shouldComplete = true;
      fs.writeFileSync(runtimeFile, JSON.stringify(ledgerMid, null, 2));

      await waitUntil(
        () => env.store.getTask(taskId!)!.status === "COMPLETED",
        5000,
      );
      expect(env.store.listAttemptsByTask(taskId!)).toHaveLength(1);
    } finally {
      await killAndWait(p1.child, "SIGKILL");
      if (p2) await killAndWait(p2.child, "SIGTERM");
      await env.close();
      tmp.cleanup();
    }
  });

  it("2B. enters UNKNOWN without relaunch when restarted worker cannot confirm execution", async () => {
    const tmp = createTempDbPath("axon-wunk-");
    const runtimeFile = path.join(tmp.dir, "external-runtime.json");
    const env = await startTestRouter({
      dbPath: tmp.dbPath,
      authToken: "crash-tok",
      allowedWorkers: ["w-crash"],
    });

    const p1 = spawnQueryableWorker({
      url: env.addr.url,
      workerId: "w-crash",
      token: "crash-tok",
      runtimeFile,
      dropAccept: true,
    });
    let p2: ReturnType<typeof spawnQueryableWorker> | null = null;

    try {
      await waitUntil(() => p1.logs().includes("worker_ready"), 10000);
      const { taskId } = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: { service: "unk", panicType: "panic", topFrame: "u.go:3" },
      });

      await waitUntil(() => {
        if (!fs.existsSync(runtimeFile)) return false;
        const ledger = JSON.parse(fs.readFileSync(runtimeFile, "utf8"));
        return ledger.startCount === 1;
      }, 5000);
      const attemptId = env.store.getTask(taskId!)!.activeAttemptId!;

      await killAndWait(p1.child, "SIGKILL");
      await waitUntil(
        () => env.store.getAttempt(attemptId)!.status === "NEEDS_RECONCILE",
        3000,
      );

      // Process #2 cannot determine state -> returns unknown -> Router enters UNKNOWN without relaunch
      p2 = spawnQueryableWorker({
        url: env.addr.url,
        workerId: "w-crash",
        token: "crash-tok",
        runtimeFile,
        queryMode: "unknown",
      });
      await waitUntil(() => p2!.logs().includes("worker_ready"), 10000);

      await waitUntil(
        () => env.store.getAttempt(attemptId)!.status === "UNKNOWN",
        5000,
      );
      expect(env.store.getTask(taskId!)!.status).toBe("UNKNOWN");
      expect(env.store.listAttemptsByTask(taskId!)).toHaveLength(1);
      const ledger = JSON.parse(fs.readFileSync(runtimeFile, "utf8"));
      expect(ledger.startCount).toBe(1);
      expect(
        env.notifications.some((n) => n.taskId === taskId && n.kind === "unknown_state"),
      ).toBe(true);
    } finally {
      await killAndWait(p1.child, "SIGKILL");
      if (p2) await killAndWait(p2.child, "SIGTERM");
      await env.close();
      tmp.cleanup();
    }
  });

  it("2C. FileWorkerStateStore persists unacked outbox across WorkerClient restart", async () => {
    const tmp = createTempDbPath("axon-wstore-");
    const stateFile = path.join(tmp.dir, "worker-state.json");
    const env = await startTestRouter({ dbPath: tmp.dbPath });

    const adapter1 = new SimulatedWorkerAdapter({ mode: "controlled" });
    const client1 = new WorkerClient({
      workerId: "w-1",
      routerUrl: env.addr.url,
      authToken: "test-secret-token",
      adapter: adapter1,
      stateStore: new FileWorkerStateStore(stateFile),
      autoReconnect: false,
    });
    let client2: WorkerClient | null = null;

    try {
      await client1.connect();
      const { taskId } = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: { service: "outbox", panicType: "panic", topFrame: "o.go:5" },
      });
      await waitUntil(() => env.store.getTask(taskId!)?.status === "RUNNING", 5000);
      const attemptId = env.store.getTask(taskId!)!.activeAttemptId!;

      // Disconnect client1, then deliver result -> persisted in FileWorkerStateStore outbox
      await client1.disconnect({ disableAutoReconnect: true });
      await adapter1.finishAttempt(attemptId, {
        conclusion: "Delivered while offline and flushed after restart",
      });
      await client1.stop();

      // Fresh WorkerClient instance loads FileWorkerStateStore and flushes unacked result
      const adapter2 = new SimulatedWorkerAdapter({ mode: "controlled" });
      client2 = new WorkerClient({
        workerId: "w-1",
        routerUrl: env.addr.url,
        authToken: "test-secret-token",
        adapter: adapter2,
        stateStore: new FileWorkerStateStore(stateFile),
        autoReconnect: false,
      });
      await client2.connect();

      await waitUntil(
        () => env.store.getTask(taskId!)!.status === "COMPLETED",
        5000,
      );
      expect(adapter2.totalStarts).toBe(0);
    } finally {
      if (client2) await client2.stop();
      await client1.stop();
      await env.close();
      tmp.cleanup();
    }
  });
});
