import { setImmediate as tick } from "node:timers/promises";
import { describe, expect, it, vi } from "vitest";
import { WebSocket } from "ws";
import { RouterToWorkerMessageSchema, WorkerToRouterMessageSchema, type TaskPacket,
  type WorkerToRouterMessage } from "../src/protocol/index.js";
import { defineSuperAgentWorker, executionResource } from "../src/sdk/agent-execution.js";
import type { AgentExecution, AgentJob } from "../src/sdk/super-agent.js";
import { observationWaitId } from "../src/sdk/super-agent-worker.js";

const ids = { taskId: "tsk_ret_build", attemptId: "attempt" };
const workerId = "build-reader", request = "Check the build";
const memory = { maxBytes: 16384, softFraction: .6, hardFraction: .95 };
const route = { name: "build", scope: "tests", revision: "v1", policyRevision: "p1", isBot: false,
  threadKey: "private-thread", relationKey: "private-relation", localWorkKey: "private-id", summary: "private-summary",
  execution: executionResource("build", "tests", "v1", true, "resume", memory, false),
  ownership: "router", durable: true, surface: "a".repeat(64) };
const plan = { goal: "Read-only report", steps: ["Inspect tests"] };
const agent = { request, input: request, version: 1, route, plan, planVersion: 1, memory, continuationRevision: "resume" };
const saved: TaskPacket = { ...ids, inputVersion: 1, phase: "execute", goal: plan.goal,
  authScope: { mode: "read_only", allowedResources: ["tests"], allowedActions: [], forbiddenActions: [] },
  deliverableSpec: { outputFormat: "text" }, context: { agent } };
const timestamp = "2026-01-01T00:00:00Z";
const fact = { inputVersion: 2, revision: 3, value: "Passed" };
const update = { ...ids, type: "attempt.append_input", messageId: "append", timestamp, substantive: true,
  inputVersion: 2, content: fact.value, observationRevision: fact.revision };
const packet = { ...saved, inputVersion: 2, context: { agent: { ...agent, version: 2, observations: [fact] },
  subscriptionEvents: [{ inputVersion: 2, kind: "observation", input: fact.value }] } };
const checkpoint = { suspended: true as const, json: '"cursor"', revision: "resume", plan: { ...plan, inputVersion: 1 } };
const checkpointId = observationWaitId(workerId, saved, checkpoint);
const release = { ...update, agentObservationResume: { packet, saved, checkpoint, checkpointId } };

function fixture() {
  const frames: WorkerToRouterMessage[] = [];
  const socket = { readyState: WebSocket.OPEN, send(text: string) {
    frames.push(WorkerToRouterMessageSchema.parse(JSON.parse(text)));
  } } as WebSocket;
  const planner = vi.fn(() => plan);
  const resume = vi.fn((_job: AgentJob, cursor: string) => cursor);
  const execute = vi.fn((job: AgentJob, control: AgentExecution<string>) =>
    job.observations ? "active" : control.waitForObservation!("cursor"));
  const worker = defineSuperAgentWorker({ name: "build", revision: "v1", scope: "tests", memory, planner, execute,
    continuation: { revision: "resume", resume, parse(raw) {
      if (raw !== "cursor") throw Error("Unknown state");
      return raw;
    } },
  })({ workerId, routerUrl: "http://127.0.0.1", authToken: "fixture" });
  worker["ws"] = socket;
  worker["registered"] = true;
  const send = (msg: unknown) => worker["onSocketMessage"](socket, JSON.stringify(msg), () => {});
  const ack = (frame: WorkerToRouterMessage, stage = "processed") =>
    send({ type: "message.ack", messageId: "ack", targetMessageId: frame.messageId, timestamp, stage });
  async function park() {
    worker["upsertActiveAttempt"](ids.attemptId, { taskId: ids.taskId, terminal: false,
      executionHandle: ids.attemptId, inputVersion: 1, latestKnownInputVersion: 1 });
    const callbacks = worker["createCallbacks"](ids.taskId, ids.attemptId, 1);
    await worker["adapter"].startAttempt(saved, callbacks);
    await tick();
    expect(frames).toEqual([expect.objectContaining({ type: "attempt.status", kind: "progress", checkpointId,
      executionHandle: ids.attemptId, agentObservationWait: { inputVersion: 1, checkpoint } })]);
  }
  return { worker, frames, send, ack, park, planner, resume, execute };
}

describe("observation checkpoint exchange", () => {
  it("drops all heartbeat and inventory tracking after commit", async () => {
    const h = fixture();
    await h.park();
    await h.ack(h.frames[0]);
    await tick();
    expect(h.worker["activeAttempts"].size).toBe(0);
    expect(await h.worker["adapter"].listActiveExecutions!()).toEqual([]);
    expect(h.worker["outbox"].size).toBe(0);
  });

  it("keeps an ordinary update overtaking a pending save on the active path", async () => {
    const h = fixture();
    await h.park();
    await h.send(update);
    await h.ack(h.frames[0]);
    await tick();
    expect(h.frames[1]).toMatchObject({ type: "message.ack", stage: "processed", inputVersion: 2 });
    expect(h.frames[2]).toMatchObject({ type: "attempt.result", conclusion: "active", inputVersion: 2 });
    expect(h.execute).toHaveBeenCalledTimes(2);
    expect(h.resume).not.toHaveBeenCalled();
    await h.ack(h.frames[2]);
  });

  it("replaces a lost save receipt with a fresh authorized release and restores heartbeat tracking", async () => {
    const h = fixture();
    await h.park();
    const pending = h.send(release);
    await tick();
    expect(h.frames[1]).toMatchObject({ type: "message.ack", stage: "processed" });
    await h.ack(h.frames[1]);
    await pending;
    expect(h.worker["activeAttempts"].get(ids.attemptId)).not.toHaveProperty("observationWaitId");
    expect(h.worker["listNonTerminalTrackedAttempts"]()).toEqual([ids]);
    await tick();
    expect(h.resume).toHaveBeenCalledOnce();
    expect(h.execute).toHaveBeenCalledOnce();
    await h.ack(h.frames[2]);
  });

  it.each(["processed", "duplicate", "rejected", "received"])("requires one fresh processed receipt (%s)", async stage => {
    const h = fixture();
    await h.worker["handleRouterCommand"](RouterToWorkerMessageSchema.parse(release));
    expect(h.frames).toEqual([]);
    const pending = h.send(release);
    await tick();
    expect(h.frames[0]).toMatchObject({ type: "message.ack", targetMessageId: update.messageId, stage: "processed" });
    expect(h.resume).not.toHaveBeenCalled();
    await h.ack(h.frames[0], stage);
    await pending;
    await h.send(release);
    await tick();
    expect(h.execute).not.toHaveBeenCalled();
    expect(h.planner).not.toHaveBeenCalled();
    expect(h.resume).toHaveBeenCalledTimes(stage === "processed" ? 1 : 0);
    if (stage === "processed") {
      expect(h.frames[1]).toMatchObject({ type: "attempt.result", inputVersion: 2, conclusion: "cursor" });
      await h.ack(h.frames[1]);
    }
  });

  it("rejects a changed checkpoint or incompatible parser without generic append", async () => {
    const h = fixture();
    const invalid = { ...checkpoint, json: '"invalid"' };
    for (const id of [checkpointId, observationWaitId(workerId, saved, invalid)]) {
      await h.send({ ...release, messageId: id, agentObservationResume: {
        ...release.agentObservationResume, checkpoint: invalid, checkpointId: id,
      } });
    }
    expect(h.frames).toEqual([checkpointId, observationWaitId(workerId, saved, invalid)].map(targetMessageId =>
      expect.objectContaining({ type: "message.ack", targetMessageId, stage: "rejected" })));
    expect(h.resume).not.toHaveBeenCalled();
    expect(h.execute).not.toHaveBeenCalled();
  });
});
