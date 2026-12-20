import { execFileSync, spawnSync } from "node:child_process";
import { describe, expect, it } from "vitest";
import { PluginRegistry, RouterService, SqliteStore } from "../src/core/index.js";
import { createActionableNotificationPolicy, definePlugin, type NotificationPayload } from "../src/sdk/index.js";
import { createTempDbPath } from "./helpers.js";

describe("local machine result journal", () => {
  it.each([["--db"], ["--db", ""], ["--db=/not-supported"], ["--db", "one", "--db", "two"]])(
    "rejects an invalid database selector without falling back (%s)", (...args) => {
      const result = spawnSync(process.execPath, ["--import", "tsx", "src/cli/index.ts", "router", "machine-results", ...args],
        { encoding: "utf8" });
      expect(result.status).not.toBe(0);
      expect(result.stdout).toBe("");
      expect(result.stderr).toContain("--db requires one nonempty path");
    },
  );
  it.each([[false, true], [true, true], [true, false]])(
    "decouples machine result outcomes from human policy (capture=%s, policy=%s)", async (recordMachineResults, withPolicy) => {
    const { dbPath, cleanup } = createTempDbPath();
    const notices: NotificationPayload[] = [];
    const plugins = new PluginRegistry();
    let verdict: "verified" | "needs_review" | "rejected" = "rejected";
    await plugins.use(definePlugin({
      name: "synthetic-results",
      register(ctx) {
        ctx.registerWorkPlugin({
          name: "synthetic-results", matches: () => true, deriveGroupKey: () => undefined,
          createInitialPlan: () => ({
            title: "Synthetic", goal: "Collect evidence", phase: "test", context: {},
            authScope: { mode: "read_only", allowedResources: [], allowedActions: [], forbiddenActions: [] },
            deliverableSpec: { requiredEvidenceKinds: [], outputFormat: "text" },
          }),
          verifyResult: () => ({ status: verdict, summary: "private diagnostic", reasons: ["private reason"] }),
        });
        if (withPolicy) ctx.registerNotificationPolicy?.(createActionableNotificationPolicy({ graceMs: 0, stallGraceMs: 0 }));
        ctx.registerNotifier({ name: "human", async notify(n) { notices.push(n); } });
      },
    }));
    let store = new SqliteStore(dbPath);
    const build = () => new RouterService({ store, plugins, allowedWorkers: ["worker"], recordMachineResults });
    let router = build();
    const timestamp = new Date().toISOString();
    const register = () => router.registerWorker({
      type: "worker.register", messageId: "register", timestamp, workerId: "worker", activeExecutions: [],
      capabilities: { runtime: "custom", resources: [], supportsAppendInput: false, supportsQuery: false,
        supportsCancel: true, supportsResume: false, inputAckGranularity: "received", maxConcurrency: 5 },
    });
    const admit = async (label: string) => {
      const { taskId } = await router.ingestEvent({ source: "synthetic", kind: label, payload: {} });
      const aid = store.getTask(taskId!)!.activeAttemptId!;
      const assignment = store.listMessagesByTask(taskId!).find(m => m.msgType === "attempt.assign")!;
      const ids = { taskId: taskId!, attemptId: aid };
      await router.handleWorkerMessage("worker", {
        type: "attempt.accept", ...ids, messageId: "accept-" + label, timestamp,
        inReplyTo: assignment.messageId, accepted: true,
      });
      return {
        type: "attempt.result" as const, ...ids, messageId: "result-" + label, timestamp,
        inputVersion: store.getTask(taskId!)!.inputVersion, conclusion: "not for the machine journal",
        evidence: [], artifacts: [], unresolved: [],
      };
    };
    try {
      await register();
      const rejected = await admit("rejected");
      expect((await router.handleWorkerMessage("worker", rejected))?.stage).toBe("processed");
      expect(store.getTask(rejected.taskId)?.status).toBe("VERIFYING");
      expect(store.listNotificationsByTask(rejected.taskId)).toMatchObject([{ status: withPolicy ? "suppressed" : "sent", kind: "anomaly" }]);
      expect(notices).toHaveLength(withPolicy ? 0 : 1);
      notices.length = 0;
      const first = SqliteStore.readMachineResults(dbPath, 0, 1);
      if (recordMachineResults) {
        expect(first.events).toEqual([{
          cursor: first.nextCursor, taskId: rejected.taskId, attemptId: rejected.attemptId,
          inputVersion: rejected.inputVersion, verificationStatus: "rejected", recordedAt: expect.any(String),
          eventId: `result:${rejected.attemptId}:rejected:v${rejected.inputVersion}`,
        }]);
      } else expect(first).toEqual({ events: [], nextCursor: 0 });

      store.close();
      store = new SqliteStore(dbPath);
      router = build();
      await register();
      expect((await router.handleWorkerMessage("worker", rejected))?.stage).toBe("duplicate");
      expect((await router.handleWorkerMessage("worker", { ...rejected, messageId: "new-wire-id" }))?.stage).toBe("duplicate");
      expect(SqliteStore.readMachineResults(dbPath, first.nextCursor)).toEqual({ events: [], nextCursor: first.nextCursor });

      verdict = "needs_review";
      const needs = await admit("needs-review");
      expect((await router.handleWorkerMessage("worker", needs))?.stage).toBe("processed");
      await router.reverifyAttempt(needs.taskId, { attemptId: needs.attemptId, expectedInputVersion: needs.inputVersion });
      verdict = "verified";
      await router.reverifyAttempt(needs.taskId, { attemptId: needs.attemptId, expectedInputVersion: needs.inputVersion });
      const verified = await admit("verified");
      expect((await router.handleWorkerMessage("worker", verified))?.stage).toBe("processed");
      expect(notices.map(n => [n.kind, n.details?.verificationStatus])).toEqual([
        ["result_ready", "needs_review"], ["result_ready", "verified"], ["result_ready", "verified"],
      ]);

      const future = await admit("future");
      expect((await router.handleWorkerMessage("worker", { ...future, inputVersion: future.inputVersion + 1 }))?.stage)
        .toBe("processed");

      const rest = SqliteStore.readMachineResults(dbPath, first.nextCursor);
      expect(rest.events.map(e => [e.attemptId, e.verificationStatus])).toEqual(recordMachineResults ? [
        [needs.attemptId, "needs_review"], [needs.attemptId, "verified"], [verified.attemptId, "verified"],
      ] : []);
      const cli = execFileSync(process.execPath, ["--import", "tsx", "src/cli/index.ts", "router", "machine-results",
        "--db", dbPath, "--after", String(first.nextCursor)], { encoding: "utf8" });
      expect(JSON.parse(cli)).toEqual(rest);
      expect(SqliteStore.readMachineResults(dbPath, rest.nextCursor)).toEqual({ events: [], nextCursor: rest.nextCursor });
      expect(() => SqliteStore.readMachineResults(dbPath, 0, 1001)).toThrow(RangeError);
    } finally {
      store.close();
      cleanup();
    }
  });
});
