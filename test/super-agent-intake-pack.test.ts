import { type ChildProcess, execFileSync, spawn } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { describe, expect, it } from "vitest";
import { waitUntil } from "./helpers.js";

function findTarball(dir: string): string {
  const files = fs.readdirSync(dir).filter((f) => f.endsWith(".tgz"));
  if (files.length === 0) {
    throw new Error(`No .tgz tarball generated in ${dir}`);
  }
  return path.join(dir, files[0]);
}

async function stopProc(child: ChildProcess | null): Promise<void> {
  if (!child || child.exitCode !== null || child.signalCode !== null) return;
  await new Promise<void>((resolve) => {
    child.once("exit", () => resolve());
    child.kill("SIGTERM");
    setTimeout(() => {
      if (child.exitCode === null && child.signalCode === null) {
        child.kill("SIGKILL");
      }
      resolve();
    }, 2000);
  });
}

describe("Issue #185 packed public consumer E2E", () => {
  it("runs portable Super Agent intake with real public WorkPlugin, WorkerClient, restart, replay, and policy contrasts", async () => {
    const tmpRoot = fs.mkdtempSync(path.join(os.tmpdir(), "axon-sai-pack-"));
    const packDir = path.join(tmpRoot, "pack");
    const consumerDir = path.join(tmpRoot, "consumer");
    fs.mkdirSync(packDir, { recursive: true });
    fs.mkdirSync(consumerDir, { recursive: true });

    let routerProc: ChildProcess | null = null;
    try {
      const repoRoot = process.cwd();
      execFileSync("pnpm", ["build"], { cwd: repoRoot, stdio: "pipe" });
      execFileSync("pnpm", ["pack", "--pack-destination", packDir], { cwd: repoRoot, stdio: "pipe" });

      const tarball = findTarball(packDir);
      fs.writeFileSync(
        path.join(consumerDir, "package.json"),
        JSON.stringify(
          {
            name: "axon-sai-consumer",
            version: "0.0.0",
            private: true,
            type: "module",
            dependencies: { axon: `file:${tarball}` },
          },
          null,
          2,
        ),
      );
      fs.writeFileSync(
        path.join(consumerDir, "pnpm-workspace.yaml"),
        "allowBuilds:\n  better-sqlite3: true\n",
      );
      execFileSync("pnpm", ["install", "--prod", "--prefer-offline"], {
        cwd: consumerDir,
        stdio: "pipe",
      });
      expect(fs.existsSync(path.join(consumerDir, "node_modules/tsx"))).toBe(false);

      const pluginPath = path.join(consumerDir, "catalog-plugin.mjs");
      fs.writeFileSync(
        pluginPath,
        `import { definePlugin, readSuperAgentInboundEnvelope } from "axon/sdk";
export default definePlugin({
  name: "catalog-plugin-pkg",
  register(ctx) {
    ctx.registerWorkPlugin({
      name: "catalog-work",
      matches: (event) => {
        const env = readSuperAgentInboundEnvelope(event);
        return env !== null && env.action === "start_work" && env.mandate !== undefined;
      },
      deriveGroupKey: () => undefined,
      createInitialPlan(event) {
        const env = readSuperAgentInboundEnvelope(event);
        return {
          title: env.summary,
          goal: env.sourceInstanceId + ": " + env.summary,
          phase: "execute",
          authScope: {
            mode: "read_only",
            allowedResources: [env.mandate.scope],
            allowedActions: [],
            forbiddenActions: [],
          },
          deliverableSpec: {},
          context: {
            sourceInstanceId: env.sourceInstanceId,
            threadKey: env.threadKey,
            scope: env.mandate.scope,
            strength: env.mandate.strength,
          },
          requiredCapabilities: { supportsAppendInput: true },
        };
      },
      onEvent(_ctx, event) {
        const env = readSuperAgentInboundEnvelope(event);
        if (!env || env.action === "start_work") return { action: "ignore" };
        return { action: "update_input", substantive: env.substantive, summary: env.summary };
      },
      verifyResult(_ctx, result) {
        return {
          status: result.conclusion.includes("verified-ok") ? "verified" : "rejected",
          summary: result.conclusion,
          reasons: [],
        };
      },
    });
  },
});`,
      );

      const axonBin = path.join(consumerDir, "node_modules/.bin/axon");
      const dbPath = path.join(consumerDir, "sai.db");
      const startRouter = async () => {
        const proc = spawn(
          axonBin,
          [
            "router",
            "start",
            "--port",
            "0",
            "--db",
            dbPath,
            "--token",
            "sai-tok",
            "--allow-worker",
            "sai-worker-1",
            "--plugin",
            pluginPath,
          ],
          { cwd: consumerDir, stdio: ["ignore", "pipe", "pipe"] },
        );
        let stdout = "";
        let stderr = "";
        proc.stdout?.on("data", (d) => {
          stdout += d.toString();
        });
        proc.stderr?.on("data", (d) => {
          stderr += d.toString();
        });
        await waitUntil(
          () => stdout.includes("router_started") || proc.exitCode !== null,
          10_000,
          50,
          `router_started (stderr: ${stderr})`,
        );
        const line = stdout.split("\n").find((l) => l.includes("router_started"));
        if (!line) throw new Error(`Router failed to start: ${stderr}`);
        return { proc, url: (JSON.parse(line) as { url: string }).url };
      };

      const started1 = await startRouter();
      routerProc = started1.proc;

      const driverScript = path.join(consumerDir, "driver.mjs");
      fs.writeFileSync(
        driverScript,
        `import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { createSuperAgentIntake } from "axon/sdk";
import { WorkerClient, FileWorkerStateStore } from "axon/worker-sdk";

const mode = process.argv[2];
const url = process.argv[3];
const token = "sai-tok";
const auth = { authorization: "Bearer " + token, "content-type": "application/json" };
const postEvent = async (event) => {
  const res = await fetch(url + "/api/v1/events", { method: "POST", headers: auth, body: JSON.stringify(event) });
  assert.ok(res.ok, "POST /api/v1/events failed: " + res.status);
  return res.json();
};
const listTasks = async () => {
  const res = await fetch(url + "/api/v1/tasks", { headers: auth });
  assert.ok(res.ok);
  return (await res.json()).tasks;
};

const sourceA = { kind: "catalog", instanceId: "catalog-a", selfActorId: "bot-a" };
const sourceB = { kind: "catalog", instanceId: "catalog-b", selfActorId: "bot-b" };
const stateFile = path.resolve("./driver-state.json");

if (mode === "phase1") {
  const seen = new Map();
  let assessorCalls = 0;
  const intake = createSuperAgentIntake({
    readPolicy: ({ triggerKind }) => ({
      revision: "r1",
      sourceEnabled: true,
      principalAuthorized: true,
      allowedScopes: ["catalog.fix"],
      ...(triggerKind === "observation"
        ? { proactiveRules: { "obs-watch": { ruleId: "obs-watch", mode: "observe" }, "obs-act": { ruleId: "obs-act", mode: "opt_in_action", allowedScopes: ["catalog.fix"] } } }
        : {}),
    }),
    submitEvent: (event) => postEvent(event),
    assessor: {
      name: "pkg-assessor",
      assess: (view) => {
        assessorCalls++;
        return { decision: "accept", scope: "catalog.fix", summary: view.text ?? "work" };
      },
    },
  });

  const workerState = new FileWorkerStateStore(path.resolve("./worker-state.json"));
  const client = new WorkerClient({
    routerUrl: url,
    workerId: "sai-worker-1",
    authToken: token,
    stateStore: workerState,
    adapter: {
      capabilities: {
        runtime: "pkg-fixture",
        resources: [],
        supportsAppendInput: true,
        supportsQuery: true,
        supportsCancel: false,
        supportsResume: false,
        inputAckGranularity: "processed",
        maxConcurrency: 4,
      },
      async startAttempt(packet, ctx) {
        const entry = { taskId: packet.taskId, attemptId: packet.attemptId, inputs: [], resolved: null };
        seen.set(packet.taskId, entry);
        void (async () => {
          await ctx.reportStarted("h-" + packet.attemptId);
          await new Promise((resolve) => {
            entry.resolved = resolve;
            if (entry.inputs.length > 0) resolve();
          });
          await ctx.deliverResult({
            inputVersion: entry.inputs[0].inputVersion,
            conclusion: "verified-ok for " + packet.context.sourceInstanceId,
            evidence: [],
            artifacts: [],
            unresolved: [],
          });
        })();
        return { accepted: true, executionHandle: "h-" + packet.attemptId };
      },
      async appendInput(input) {
        const entry = seen.get(input.taskId);
        assert.ok(entry, "missing original attempt for " + input.taskId);
        assert.equal(entry.attemptId, input.attemptId);
        entry.inputs.push({ inputVersion: input.inputVersion, content: input.content });
        if (entry.resolved) entry.resolved();
        return { stage: "processed" };
      },
    },
  });

  await client.connect();
  try {
    // Same local request "7" and local thread "3" on two independent sources
    const a = await intake.handle({
      source: sourceA,
      localEventId: "7",
      thread: { localThreadId: "3" },
      principal: { actorId: "alice", verified: true },
      kind: "direct_request",
      occurredAt: "2026-12-27T07:00:00.000Z",
      text: "Request 7 from A",
    });
    const b = await intake.handle({
      source: sourceB,
      localEventId: "7",
      thread: { localThreadId: "3" },
      principal: { actorId: "alice", verified: true },
      kind: "direct_request",
      occurredAt: "2026-12-27T07:00:01.000Z",
      text: "Request 7 from B",
    });
    assert.equal(a.disposition, "accepted");
    assert.equal(b.disposition, "accepted");
    assert.notEqual(a.taskId, b.taskId);
    assert.equal(assessorCalls, 2);

    const waitForAttempt = async (taskId) => {
      const end = Date.now() + 5000;
      while (!seen.has(taskId) && Date.now() < end) await new Promise((r) => setTimeout(r, 25));
      assert.ok(seen.has(taskId), "timed out waiting for attempt of " + taskId);
    };
    await waitForAttempt(a.taskId);
    await waitForAttempt(b.taskId);

    // Fast attributed corrections reach each original assignment at v2 (0 assessor calls)
    const corrA = await intake.handle({
      source: sourceA,
      localEventId: "8",
      thread: { localThreadId: "3" },
      principal: { actorId: "alice", verified: true },
      kind: "follow_up",
      correction: true,
      occurredAt: "2026-12-27T07:00:02.000Z",
      text: "Correction A",
      attributedWork: { localWorkKey: "7", status: "open", ownedByPrincipal: true },
    });
    const corrB = await intake.handle({
      source: sourceB,
      localEventId: "8",
      thread: { localThreadId: "3" },
      principal: { actorId: "alice", verified: true },
      kind: "follow_up",
      correction: true,
      occurredAt: "2026-12-27T07:00:03.000Z",
      text: "Correction B",
      attributedWork: { localWorkKey: "7", status: "open", ownedByPrincipal: true },
    });
    assert.equal(corrA.disposition, "accepted_follow_up");
    assert.equal(corrB.disposition, "accepted_follow_up");
    assert.equal(corrA.taskId, a.taskId);
    assert.equal(corrB.taskId, b.taskId);
    assert.equal(assessorCalls, 2);

    // Wait for both tasks to complete
    const waitCompleted = async (taskId) => {
      const end = Date.now() + 5000;
      while (Date.now() < end) {
        const tasks = await listTasks();
        if (tasks.some((t) => t.taskId === taskId && t.status === "COMPLETED")) return;
        await new Promise((r) => setTimeout(r, 30));
      }
      throw new Error("timed out waiting for COMPLETED on " + taskId);
    };
    await waitCompleted(a.taskId);
    await waitCompleted(b.taskId);

    // Verify exact correction delivery to each original attempt
    assert.deepEqual(seen.get(a.taskId).inputs, [{ inputVersion: 2, content: "Correction A" }]);
    assert.deepEqual(seen.get(b.taskId).inputs, [{ inputVersion: 2, content: "Correction B" }]);

    // Stale reply to completed task A -> withheld, 0 new tasks
    const stale = await intake.handle({
      source: sourceA,
      localEventId: "9",
      thread: { localThreadId: "3" },
      principal: { actorId: "alice", verified: true },
      kind: "follow_up",
      correction: true,
      occurredAt: "2026-12-27T07:00:04.000Z",
      text: "Late reply A",
      attributedWork: { localWorkKey: "7", status: "open", ownedByPrincipal: true },
    });
    assert.equal(stale.disposition, "withheld");
    assert.equal(stale.reason, "stale_or_ignored_follow_up");

    // Unsolicited & observe-only traffic -> observed, 0 new tasks
    const unsolicited = await intake.handle({
      source: sourceA,
      localEventId: "10",
      thread: { localThreadId: "9" },
      principal: { actorId: "alice", verified: true },
      kind: "observation",
      occurredAt: "2026-12-27T07:00:05.000Z",
      text: "random status ping",
    });
    const observed = await intake.handle({
      source: sourceA,
      localEventId: "11",
      thread: { localThreadId: "9" },
      principal: { actorId: "alice", verified: true },
      kind: "observation",
      ruleId: "obs-watch",
      occurredAt: "2026-12-27T07:00:06.000Z",
      text: "watched signal",
    });
    assert.equal(unsolicited.disposition, "observed");
    assert.equal(observed.disposition, "observed");

    // Opt-in proactive rule -> accepted
    const optIn = await intake.handle({
      source: sourceA,
      localEventId: "12",
      thread: { localThreadId: "9" },
      principal: { actorId: "alice", verified: true },
      kind: "observation",
      ruleId: "obs-act",
      occurredAt: "2026-12-27T07:00:07.000Z",
      text: "actionable signal",
    });
    assert.equal(optIn.disposition, "accepted");
    assert.equal(optIn.mandate.strength, "inferred");

    // Revocation during assessment -> denied, 0 new tasks
    const revokedIntake = createSuperAgentIntake({
      readPolicy: ({ stage }) => ({
        revision: "r1",
        sourceEnabled: true,
        principalAuthorized: stage === "pre_gate",
        allowedScopes: ["catalog.fix"],
      }),
      submitEvent: (event) => postEvent(event),
      assessor: {
        name: "revoke-check",
        assess: () => ({ decision: "accept", scope: "catalog.fix", summary: "should be denied" }),
      },
    });
    const revOut = await revokedIntake.handle({
      source: sourceA,
      localEventId: "13",
      thread: { localThreadId: "10" },
      principal: { actorId: "alice", verified: true },
      kind: "direct_request",
      occurredAt: "2026-12-27T07:00:08.000Z",
      text: "revoked mid-flight",
    });
    assert.equal(revOut.disposition, "denied");
    assert.equal(revOut.reason, "authorization_revoked_during_assessment");

    // Timeout during assessment -> unavailable, 0 new tasks
    const slowIntake = createSuperAgentIntake({
      readPolicy: () => ({
        revision: "r1",
        sourceEnabled: true,
        principalAuthorized: true,
        allowedScopes: ["catalog.fix"],
      }),
      submitEvent: (event) => postEvent(event),
      assessmentTimeoutMs: 40,
      assessor: {
        name: "slow-check",
        assess: () => new Promise((r) => setTimeout(() => r({ decision: "accept", scope: "catalog.fix", summary: "late" }), 500)),
      },
    });
    const slowOut = await slowIntake.handle({
      source: sourceA,
      localEventId: "14",
      thread: { localThreadId: "11" },
      principal: { actorId: "alice", verified: true },
      kind: "direct_request",
      occurredAt: "2026-12-27T07:00:09.000Z",
      text: "slow assess",
    });
    assert.equal(slowOut.disposition, "unavailable");
    assert.equal(slowOut.reason, "assessment_timeout");

    const tasksAfter = await listTasks();
    assert.equal(tasksAfter.length, 3);
    fs.writeFileSync(stateFile, JSON.stringify({ taskA: a.taskId, taskB: b.taskId, taskOptIn: optIn.taskId, taskCount: tasksAfter.length }));
    console.log("phase1 ok");
  } finally {
    await client.stop();
  }
} else if (mode === "phase2") {
  const saved = JSON.parse(fs.readFileSync(stateFile, "utf8"));
  const intake = createSuperAgentIntake({
    readPolicy: () => ({
      revision: "r1",
      sourceEnabled: true,
      principalAuthorized: true,
      allowedScopes: ["catalog.fix"],
    }),
    submitEvent: (event) => postEvent(event),
  });
  const replayA = await intake.handle({
    source: sourceA,
    localEventId: "7",
    thread: { localThreadId: "3" },
    principal: { actorId: "alice", verified: true },
    kind: "direct_request",
    occurredAt: "2026-12-27T07:00:00.000Z",
    text: "Request 7 from A",
  });
  const replayB = await intake.handle({
    source: sourceB,
    localEventId: "7",
    thread: { localThreadId: "3" },
    principal: { actorId: "alice", verified: true },
    kind: "direct_request",
    occurredAt: "2026-12-27T07:00:01.000Z",
    text: "Request 7 from B",
  });
  assert.equal(replayA.disposition, "duplicate");
  assert.equal(replayB.disposition, "duplicate");
  assert.equal(replayA.taskId, saved.taskA);
  assert.equal(replayB.taskId, saved.taskB);
  const tasksAfter = await listTasks();
  assert.equal(tasksAfter.length, saved.taskCount);
  console.log("phase2 ok");
}
`,
      );

      const out1 = execFileSync(process.execPath, [driverScript, "phase1", started1.url], {
        cwd: consumerDir,
        encoding: "utf8",
        timeout: 20_000,
      });
      expect(out1.trim()).toBe("phase1 ok");

      // Restart Router on the same SQLite database and replay identical events
      await stopProc(routerProc);
      const started2 = await startRouter();
      routerProc = started2.proc;

      const out2 = execFileSync(process.execPath, [driverScript, "phase2", started2.url], {
        cwd: consumerDir,
        encoding: "utf8",
        timeout: 15_000,
      });
      expect(out2.trim()).toBe("phase2 ok");
    } finally {
      await stopProc(routerProc);
      fs.rmSync(tmpRoot, { recursive: true, force: true });
    }
  }, 60_000);
});
