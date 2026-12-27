import { createServer } from "node:http";
import { describe, expect, it, vi } from "vitest";
import { WebSocketServer, type WebSocket } from "ws";
import { AgentProgressMarkerSchema, RouterToWorkerMessageSchema, WorkerToRouterMessageSchema,
  type WorkerToRouterMessage } from "../src/protocol/index.js";
import { WorkerClient, type WorkerExecutionCallbacks } from "../src/worker-sdk/index.js";
import { waitUntil } from "./helpers.js";

const taskId = "tsk_ret_files", attemptId = "scan", workerId = "reader";
const timestamp = "2026-01-01T00:00:00Z";
const marker = { revision: "v1", dataVersion: "catalog:1", instanceId: "first", units: 5,
  json: '{"index":5}', binding: "a".repeat(64) };
const checkpointId = "agent-progress:" + marker.binding;
const packet = { taskId, attemptId, inputVersion: 1, phase: "execute", goal: "Read files", context: {},
  authScope: { mode: "read_only", allowedResources: ["files"], allowedActions: [], forbiddenActions: [] },
  deliverableSpec: { outputFormat: "text" } };
const query = { type: "attempt.query", timestamp, messageId: "query1", queryId: "q1", taskId, attemptId,
  executionHandle: attemptId, agentProgress: { packet, marker, ownerId: "second" } };

async function open(syncCopy = false) {
  const server = createServer((_, res) => res.end(JSON.stringify({ workerId, serverInstanceId: "router",
    pendingMessages: syncCopy ? [query] : [], reconcileAttemptIds: [] })));
  const wss = new WebSocketServer({ server });
  const frames: WorkerToRouterMessage[] = [];
  const finish = vi.fn();
  const prepareProgress = vi.fn(() => ({ instanceId: "third", finish }));
  let socket!: WebSocket, callbacks!: WorkerExecutionCallbacks;
  const send = (value: unknown) => socket.send(JSON.stringify(value));
  const ack = (targetMessageId: string, stage: string) =>
    send({ type: "message.ack", timestamp, messageId: "ack-" + targetMessageId, targetMessageId, stage });
  wss.on("connection", ws => {
    socket = ws;
    ws.on("message", raw => {
      const frame = WorkerToRouterMessageSchema.parse(JSON.parse(raw.toString()));
      if (frame.type === "worker.register") send({ type: "worker.registered", messageId: "reg", timestamp,
        workerId, serverInstanceId: "router", heartbeatIntervalMs: 30000, reconcileAttemptIds: [] });
      else frames.push(frame);
    });
  });
  await new Promise<void>(done => server.listen(0, "127.0.0.1", done));
  const { port } = server.address() as { port: number };
  const client = new WorkerClient({
    workerId, routerUrl: "http://127.0.0.1:" + port, authToken: "fixture", autoReconnect: false,
    adapter: {
      capabilities: { runtime: "test", resources: ["files"], supportsAppendInput: false, supportsQuery: true,
        supportsResume: true, supportsCancel: true, maxConcurrency: 1, inputAckGranularity: "processed" },
      async startAttempt(_, control) { callbacks = control; return { accepted: true, executionHandle: attemptId }; },
      async queryAttempt() { return { found: false, querySupported: true }; },
      async cancelAttempt() { return { status: "not_found" }; }, prepareProgress,
    },
  });
  await client.connect();
  return { client, send, ack, frames, prepareProgress, finish,
    commit: (signal: AbortSignal) => callbacks.commitAgentProgress!(marker, signal),
    async close() {
      await client.stop();
      wss.close();
      await new Promise<void>(done => server.close(() => done()));
    },
  };
}

describe("Worker progress handoff", () => {
  it("bounds markers in UTF-8 bytes and links each envelope to one execution", () => {
    expect(AgentProgressMarkerSchema.safeParse({ ...marker, json: "界".repeat(3000) }).success).toBe(false);
    for (const change of [{ extra: true }, { units: 0 }, { units: Number.MAX_SAFE_INTEGER + 1 },
      { revision: "" }, { binding: "X".repeat(64) }]) {
      expect(AgentProgressMarkerSchema.safeParse({ ...marker, ...change }).success).toBe(false);
    }
    expect(RouterToWorkerMessageSchema.safeParse({ ...query, taskId: "other" }).success).toBe(false);
    const status = { type: "attempt.status", messageId: "marker", timestamp, taskId, attemptId,
      kind: "progress", checkpointId, agentProgress: marker, executionHandle: attemptId };
    expect(WorkerToRouterMessageSchema.safeParse(status).success).toBe(true);
    for (const change of [{ executionHandle: "other" }, { kind: "waiting" }, { checkpointId: "other" }]) {
      expect(WorkerToRouterMessageSchema.safeParse({ ...status, ...change }).success).toBe(false);
    }
  });

  it.each(["processed", "duplicate", "received", "rejected", "abort", "disconnect"])(
    "requires the exact durable marker receipt (%s)", async mode => {
      const h = await open();
      try {
        h.send({ type: "attempt.assign", timestamp, messageId: "assign", packet });
        await waitUntil(() => h.frames.length === 1);
        const controller = new AbortController();
        const result = h.commit(controller.signal).then(() => true, () => false);
        await waitUntil(() => h.frames.length === 2);
        const frame = h.frames[1];
        expect(frame).toMatchObject({ type: "attempt.status", kind: "progress", taskId, attemptId,
          executionHandle: attemptId, agentProgress: marker, checkpointId });
        h.ack("other", "processed");
        if (mode === "abort") controller.abort();
        else if (mode === "disconnect") await h.client.disconnect();
        else h.ack(frame.messageId, mode);
        expect(await result).toBe(mode === "processed" || mode === "duplicate");
        expect(h.client["progressAcks"].size).toBe(0);
      } finally { await h.close(); }
    });

  it.each(["processed", "duplicate", "received", "rejected", "disconnect", "cancel", "collision"])(
    "reserves once and requires the live socket's processed response receipt (%s)", async mode => {
      const h = await open(true);
      try {
        expect(h.prepareProgress).not.toHaveBeenCalled();
        h.send(query);
        await waitUntil(() => h.frames.length === 1);
        const frame = h.frames[0];
        expect(frame).toMatchObject({ type: "attempt.query_response", queryId: query.queryId, inReplyTo: query.messageId,
          state: "running", inputVersion: 1, executionHandle: attemptId, lastCheckpointId: checkpointId,
          agentResume: { ownerId: "second", instanceId: "third", checkpointId } });
        expect(h.finish).not.toHaveBeenCalled();
        h.ack("other", "processed");
        if (mode === "disconnect") {
          await h.client.disconnect();
          await h.client.connect();
        } else if (mode === "cancel") {
          h.send({ type: "attempt.cancel", messageId: "cancel", timestamp, taskId, attemptId, reason: "stop" });
        } else if (mode === "collision") h.send({ ...query, messageId: "query2", queryId: "q2" });
        else h.ack(frame.messageId, mode);
        await waitUntil(() => h.finish.mock.calls.length > 0);
        h.send(query);
        h.ack(frame.messageId, "processed");
        h.send({ type: "attempt.query", timestamp, messageId: "barrier", taskId, attemptId, queryId: "last" });
        await waitUntil(() => h.frames.some(m => m.type === "attempt.query_response" && m.queryId === "last"));
        expect(h.prepareProgress).toHaveBeenCalledOnce();
        expect(h.finish.mock.calls).toEqual([[mode === "processed"]]);
        expect(h.frames.filter(m => m.type === "attempt.query_response" && m.agentResume)).toHaveLength(1);
        expect(h.client["progressAcks"].size).toBe(0);
      } finally { await h.close(); }
    });
});
