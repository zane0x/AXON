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
  it("runs portable Super Agent intake with live work binding, scope/bot/dedup gates, Worker acceptedInputVersion, restart, and replay", async () => {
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
const getTaskDetail = async (taskId) => {
  const res = await fetch(url + "/api/v1/tasks/" + encodeURIComponent(taskId), { headers: auth });
  assert.ok(res.ok);
  return res.json();
};

const sourceA = { kind: "catalog", instanceId: "catalog-a", selfActorId: "bot-a" };
const sourceB = { kind: "catalog", instanceId: "catalog-b", selfActorId: "bot-b" };
const stateFile = path.resolve("./driver-state.json");

if (mode === "phase1") {
  const seen = new Map();
  let assessorCalls = 0;
  let allowedScopes = ["catalog.fix"];
  let allowBotActors = false;
  let policyRevision = "r1";
  const bindings = new Map();

  const readBinding = async (query) => {
    const record = bindings.get(query.relationKey) ?? (query.taskId ? bindings.get(query.taskId) : undefined);
    if (!record) return null;
    const detail = await getTaskDetail(record.taskId);
    const terminal = ["COMPLETED", "FAILED", "CANCELLED"].includes(detail.task.status);
    return {
      taskId: record.taskId,
      localWorkKey: record.localWorkKey,
      status: terminal ? "terminal" : "open",
      ownedByPrincipal: record.principalId === query.principalId,
      mandateScope: record.scope,
      mandatePolicyRevision: record.policyRevision,
    };
  };

  const intake = createSuperAgentIntake({
    readPolicy: async (query) => ({
      revision: policyRevision,
      sourceEnabled: true,
      principalAuthorized: true,
      allowBotActors,
      allowedScopes,
      ...(query.triggerKind === "follow_up" && query.stage === "pre_effect"
        ? { workBinding: await readBinding(query) }
        : {}),
      ...(query.triggerKind === "observation"
        ? {
            proactiveRules: {
              "obs-watch": { ruleId: "obs-watch", mode: "observe" },
              "obs-act": { ruleId: "obs-act", mode: "opt_in_action", allowedScopes: ["catalog.fix"] },
            },
          }
        : {}),
    }),
    resolveWorkBinding: (query) => readBinding(query),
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

    const recordBinding = (out, localWorkKey) => {
      const rec = {
        taskId: out.taskId,
        localWorkKey,
        principalId: out.mandate.principalId,
        scope: out.mandate.scope,
        policyRevision: out.mandate.policyRevision,
      };
      bindings.set(out.relationKey, rec);
      bindings.set(out.taskId, rec);
    };
    recordBinding(a, "7");
    recordBinding(b, "7");

    const waitForAttempt = async (taskId) => {
      const end = Date.now() + 5000;
      while (!seen.has(taskId) && Date.now() < end) await new Promise((r) => setTimeout(r, 25));
      assert.ok(seen.has(taskId), "timed out waiting for attempt of " + taskId);
    };
    await waitForAttempt(a.taskId);
    await waitForAttempt(b.taskId);

    // #187 check 1: Empty allowedScopes while principal remains chat-authorized -> denied, stays at v1!
    allowedScopes = [];
    const deniedEmpty = await intake.handle({
      source: sourceA,
      localEventId: "8-empty",
      thread: { localThreadId: "3" },
      principal: { actorId: "alice", verified: true },
      kind: "follow_up",
      correction: true,
      occurredAt: "2026-12-27T07:00:01.500Z",
      text: "Should be denied empty scope",
      attributedWork: { localWorkKey: "7" },
    });
    assert.equal(deniedEmpty.disposition, "denied");
    assert.equal(deniedEmpty.reason, "scope_not_authorized");

    // #187 check 2: Scope switched from catalog.fix to summary -> denied, stays at v1!
    allowedScopes = ["summary"];
    const deniedDiff = await intake.handle({
      source: sourceA,
      localEventId: "8-diff",
      thread: { localThreadId: "3" },
      principal: { actorId: "alice", verified: true },
      kind: "follow_up",
      correction: true,
      occurredAt: "2026-12-27T07:00:01.600Z",
      text: "Should be denied wrong scope",
      attributedWork: { localWorkKey: "7" },
    });
    assert.equal(deniedDiff.disposition, "denied");
    assert.equal(deniedDiff.reason, "scope_not_authorized");

    const detailBefore = await getTaskDetail(a.taskId);
    assert.equal(detailBefore.task.inputVersion, 1);
    assert.equal(detailBefore.attempts[0].acceptedInputVersion, 1);
    assert.equal(seen.get(a.taskId).inputs.length, 0);

    // Round 3 check 1: Atomic single-call readPolicy.workBinding forwards exact identity; static-only or pre_effect omission fails closed
    const atomicQueries = [];
    let supplyAtomicBindingAtPreGate = false;
    const atomicIntake = createSuperAgentIntake({
      readPolicy: (q) => {
        atomicQueries.push({
          stage: q.stage,
          relationKey: q.relationKey,
          taskId: q.taskId,
          localWorkKey: q.localWorkKey,
          scope: q.scope,
          mandatePolicyRevision: q.mandatePolicyRevision,
        });
        return {
          revision: "r1",
          sourceEnabled: true,
          principalAuthorized: true,
          allowedScopes: ["catalog.fix"],
          ...(supplyAtomicBindingAtPreGate && q.stage === "pre_gate"
            ? {
                workBinding: {
                  taskId: a.taskId,
                  localWorkKey: "7",
                  status: "open",
                  ownedByPrincipal: true,
                  mandateScope: "catalog.fix",
                  mandatePolicyRevision: "r1",
                },
              }
            : {}),
        };
      },
      submitEvent: (event) => postEvent(event),
    });
    const staticRejected = await atomicIntake.handle({
      source: sourceA,
      localEventId: "8-static-only",
      thread: { localThreadId: "3" },
      principal: { actorId: "alice", verified: true },
      kind: "follow_up",
      correction: true,
      occurredAt: "2026-12-27T07:00:01.700Z",
      text: "Static only",
      attributedWork: { taskId: a.taskId, localWorkKey: "7" },
    });
    assert.equal(staticRejected.disposition, "withheld");
    assert.equal(staticRejected.reason, "live_work_binding_required");
    assert.equal(atomicQueries[0].relationKey, a.relationKey);
    assert.equal(atomicQueries[0].taskId, a.taskId);
    assert.equal(atomicQueries[0].localWorkKey, "7");

    supplyAtomicBindingAtPreGate = true;
    atomicQueries.length = 0;
    const omitPreEffectRejected = await atomicIntake.handle({
      source: sourceA,
      localEventId: "8-omit-pre-effect",
      thread: { localThreadId: "3" },
      principal: { actorId: "alice", verified: true },
      kind: "follow_up",
      correction: true,
      occurredAt: "2026-12-27T07:00:01.750Z",
      text: "Omitted at pre_effect",
      attributedWork: { taskId: a.taskId, localWorkKey: "7" },
    });
    assert.equal(omitPreEffectRejected.disposition, "withheld");
    assert.equal(omitPreEffectRejected.reason, "live_work_binding_required");
    assert.equal(atomicQueries.length, 2);
    assert.equal(atomicQueries[1].stage, "pre_effect");
    assert.equal(atomicQueries[1].relationKey, a.relationKey);
    assert.equal(atomicQueries[1].taskId, a.taskId);
    assert.equal(atomicQueries[1].localWorkKey, "7");
    assert.equal(atomicQueries[1].scope, "catalog.fix");
    assert.equal(atomicQueries[1].mandatePolicyRevision, "r1");

    // Round 3/4 check 2: Single final authoritative pre_effect policy+workBinding snapshot
    // (resolveWorkBinding is preliminary at pre_gate only and never awaited after pre_effect policy read)
    const driftOrder = [];
    let driftScopes = ["catalog.fix"];
    let driftStatus = "open";
    const noAtomicPreEffect = createSuperAgentIntake({
      readPolicy: async (q) => {
        driftOrder.push("policy:" + q.stage);
        return {
          revision: "r1",
          sourceEnabled: true,
          principalAuthorized: true,
          allowedScopes: driftScopes,
        };
      },
      resolveWorkBinding: async (q) => {
        driftOrder.push("binding:" + q.stage);
        await new Promise((r) => setTimeout(r, 10));
        return {
          taskId: a.taskId,
          localWorkKey: "7",
          status: "open",
          ownedByPrincipal: true,
          mandateScope: "catalog.fix",
          mandatePolicyRevision: "r1",
        };
      },
      submitEvent: (event) => postEvent(event),
    });
    const noAtomicOut = await noAtomicPreEffect.handle({
      source: sourceA,
      localEventId: "8-no-atomic",
      thread: { localThreadId: "3" },
      principal: { actorId: "alice", verified: true },
      kind: "follow_up",
      correction: true,
      occurredAt: "2026-12-27T07:00:01.790Z",
      text: "No atomic pre_effect workBinding",
      attributedWork: { taskId: a.taskId, localWorkKey: "7" },
    });
    assert.equal(noAtomicOut.disposition, "withheld");
    assert.equal(noAtomicOut.reason, "live_work_binding_required");
    assert.deepEqual(driftOrder, [
      "binding:pre_gate",
      "policy:pre_gate",
      "policy:pre_effect",
    ]);

    driftOrder.length = 0;
    const driftIntake = createSuperAgentIntake({
      readPolicy: async (q) => {
        driftOrder.push("policy:" + q.stage);
        if (q.stage === "pre_effect") {
          assert.equal(q.relationKey, a.relationKey);
          assert.equal(q.taskId, a.taskId);
          assert.equal(q.localWorkKey, "7");
          assert.equal(q.scope, "catalog.fix");
          assert.equal(q.mandatePolicyRevision, "r1");
          await new Promise((r) => setTimeout(r, 10));
          driftStatus = "terminal";
          driftScopes = [];
        }
        return {
          revision: "r1",
          sourceEnabled: true,
          principalAuthorized: true,
          allowedScopes: driftScopes,
          ...(q.stage === "pre_effect"
            ? {
                workBinding: {
                  taskId: a.taskId,
                  localWorkKey: "7",
                  status: driftStatus,
                  ownedByPrincipal: true,
                  mandateScope: "catalog.fix",
                  mandatePolicyRevision: "r1",
                },
              }
            : {}),
        };
      },
      resolveWorkBinding: (q) => {
        driftOrder.push("binding:" + q.stage);
        return {
          taskId: a.taskId,
          localWorkKey: "7",
          status: "open",
          ownedByPrincipal: true,
          mandateScope: "catalog.fix",
          mandatePolicyRevision: "r1",
        };
      },
      submitEvent: (event) => postEvent(event),
    });
    const driftOut = await driftIntake.handle({
      source: sourceA,
      localEventId: "8-drift",
      thread: { localThreadId: "3" },
      principal: { actorId: "alice", verified: true },
      kind: "follow_up",
      correction: true,
      occurredAt: "2026-12-27T07:00:01.800Z",
      text: "Drifted during final policy read",
      attributedWork: { taskId: a.taskId, localWorkKey: "7" },
    });
    assert.equal(driftOut.disposition, "withheld");
    assert.equal(driftOut.reason, "target_terminal");
    assert.deepEqual(driftOrder, [
      "binding:pre_gate",
      "policy:pre_gate",
      "policy:pre_effect",
    ]);

    const detailAfterDrift = await getTaskDetail(a.taskId);
    assert.equal(detailAfterDrift.task.inputVersion, 1);
    assert.equal(detailAfterDrift.attempts[0].acceptedInputVersion, 1);

    // #187 check 3: Restore exact scope -> fast correction moves task & acceptedInputVersion to 2 (0 assessor calls)
    allowedScopes = ["catalog.fix"];
    const corrA = await intake.handle({
      source: sourceA,
      localEventId: "8",
      thread: { localThreadId: "3" },
      principal: { actorId: "alice", verified: true },
      kind: "follow_up",
      correction: true,
      occurredAt: "2026-12-27T07:00:02.000Z",
      text: "Correction A",
      attributedWork: { localWorkKey: "7" },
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
      attributedWork: { localWorkKey: "7" },
    });
    assert.equal(corrA.disposition, "accepted_follow_up");
    assert.equal(corrB.disposition, "accepted_follow_up");
    assert.equal(corrA.taskId, a.taskId);
    assert.equal(corrB.taskId, b.taskId);
    assert.equal(assessorCalls, 2);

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

    const detailA = await getTaskDetail(a.taskId);
    const detailB = await getTaskDetail(b.taskId);
    assert.equal(detailA.task.inputVersion, 2);
    assert.equal(detailA.attempts[0].acceptedInputVersion, 2);
    assert.equal(detailB.task.inputVersion, 2);
    assert.equal(detailB.attempts[0].acceptedInputVersion, 2);
    assert.deepEqual(seen.get(a.taskId).inputs, [{ inputVersion: 2, content: "Correction A" }]);
    assert.deepEqual(seen.get(b.taskId).inputs, [{ inputVersion: 2, content: "Correction B" }]);

    // Stale reply to completed task A -> withheld (terminal resolved live)
    const stale = await intake.handle({
      source: sourceA,
      localEventId: "9",
      thread: { localThreadId: "3" },
      principal: { actorId: "alice", verified: true },
      kind: "follow_up",
      correction: true,
      occurredAt: "2026-12-27T07:00:04.000Z",
      text: "Late reply A",
      attributedWork: { localWorkKey: "7" },
    });
    assert.equal(stale.disposition, "withheld");
    assert.equal(stale.reason, "target_terminal");

    // Bot actor withdrawn between pre_gate and pre_effect -> denied
    const botRevokeIntake = createSuperAgentIntake({
      readPolicy: ({ stage }) => ({
        revision: "r1",
        sourceEnabled: true,
        principalAuthorized: true,
        allowBotActors: stage === "pre_gate",
        allowedScopes: ["catalog.fix"],
      }),
      submitEvent: (event) => postEvent(event),
      assessor: {
        name: "bot-check",
        assess: () => ({ decision: "accept", scope: "catalog.fix", summary: "bot work" }),
      },
    });
    const botDenied = await botRevokeIntake.handle({
      source: sourceA,
      localEventId: "9b",
      thread: { localThreadId: "8" },
      principal: { actorId: "helper-bot", verified: true, isBot: true },
      kind: "direct_request",
      occurredAt: "2026-12-27T07:00:04.500Z",
      text: "bot work",
    });
    assert.equal(botDenied.disposition, "denied");
    assert.equal(botDenied.reason, "bot_actor_revoked");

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

    // Pre-dedup gate check on concurrent request with same localEventId
    let releaseFirst;
    let enteredFirst;
    const enteredPromise = new Promise((r) => { enteredFirst = r; });
    const gatePromise = new Promise((r) => { releaseFirst = r; });
    const dedupIntake = createSuperAgentIntake({
      readPolicy: ({ principalId }) => ({
        revision: "r1",
        sourceEnabled: true,
        principalAuthorized: principalId === "alice",
        allowedScopes: ["catalog.fix"],
      }),
      submitEvent: (event) => postEvent(event),
      assessor: {
        name: "slow-dedup",
        assess: async () => {
          enteredFirst();
          await gatePromise;
          return { decision: "ignore", reason: "done" };
        },
      },
    });
    const p1 = dedupIntake.handle({
      source: sourceA,
      localEventId: "15",
      thread: { localThreadId: "12" },
      principal: { actorId: "alice", verified: true },
      kind: "direct_request",
      occurredAt: "2026-12-27T07:00:10.000Z",
      text: "concurrent",
    });
    await enteredPromise;
    const malloryConcurrent = await dedupIntake.handle({
      source: sourceA,
      localEventId: "15",
      thread: { localThreadId: "12" },
      principal: { actorId: "mallory", verified: true },
      kind: "direct_request",
      occurredAt: "2026-12-27T07:00:10.000Z",
      text: "concurrent",
    });
    assert.equal(malloryConcurrent.disposition, "denied");
    assert.equal(malloryConcurrent.taskId, undefined);
    const diffContextConcurrent = await dedupIntake.handle({
      source: sourceA,
      localEventId: "15",
      thread: { localThreadId: "12" },
      principal: { actorId: "alice", verified: true },
      kind: "direct_request",
      occurredAt: "2026-12-27T07:00:10.000Z",
      text: "concurrent",
      context: { attributes: { note: "different" } },
    });
    assert.equal(diffContextConcurrent.disposition, "withheld");
    assert.equal(diffContextConcurrent.reason, "conflicting_in_flight_event");
    assert.equal(diffContextConcurrent.taskId, undefined);
    releaseFirst();
    await p1;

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
    readPolicy: ({ principalId }) => ({
      revision: "r1",
      sourceEnabled: true,
      principalAuthorized: principalId === "alice",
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
  const unauthorizedReplay = await intake.handle({
    source: sourceA,
    localEventId: "7",
    thread: { localThreadId: "3" },
    principal: { actorId: "mallory", verified: true },
    kind: "direct_request",
    occurredAt: "2026-12-27T07:00:00.000Z",
    text: "Request 7 from A",
  });
  assert.equal(replayA.disposition, "duplicate");
  assert.equal(replayB.disposition, "duplicate");
  assert.equal(replayA.taskId, saved.taskA);
  assert.equal(replayB.taskId, saved.taskB);
  assert.equal(unauthorizedReplay.disposition, "denied");
  assert.equal(unauthorizedReplay.taskId, undefined);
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
