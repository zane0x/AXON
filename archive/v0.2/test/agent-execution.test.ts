import { describe, expect, it, vi } from "vitest";
import type { TaskPacket } from "../src/protocol/index.js";
import { defineSuperAgentWorker, executionResource, executionWorker,
  type SuperAgentWorkerOptions } from "../src/sdk/agent-execution.js";
import { waitId } from "../src/sdk/super-agent-worker.js";
import type { WorkerClient, WorkerExecutionCallbacks } from "../src/worker-sdk/index.js";
import { waitUntil } from "./helpers.js";

const connection = { workerId: "local", authToken: "fixture", routerUrl: "http://127.0.0.1", resources: ["books"] };
const memory = { maxBytes: 16384, softFraction: .6, hardFraction: .95 };
const resource = executionResource("books", "shelf", "v1", true, "state1", memory, true);
const plan = { goal: "List red books", steps: ["Select by color"] };
const packet = {
  taskId: "tsk_ret_example", attemptId: "attempt", inputVersion: 1, phase: "execute", goal: "Read-only report",
  authScope: { mode: "read_only", allowedResources: ["shelf"], allowedActions: [], forbiddenActions: [] },
  deliverableSpec: { outputFormat: "text" },
  context: { agent: {
    route: { name: "books", scope: "shelf", execution: resource, revision: "source1", policyRevision: "p1",
      threadKey: "thread", relationKey: "relation", localWorkKey: "local-id", summary: "Books", isBot: false },
    plan: { goal: "Read-only report", steps: ["Plan and execute within the assigned scope"] },
    request: "Find books", input: "Find books", version: 1, planVersion: 1, continuationRevision: "state1",
    repair: true, memory,
  } },
} satisfies TaskPacket;

// Exercise the actual pre-start and reattachment gates with targeted packets,
// independently of the Router's normal resource filtering.
const adapter = (worker: WorkerClient) => worker["adapter"];
function fixture() {
  const options = {
    name: "books", scope: "shelf", revision: "v1", memory: { ...memory }, repair: true,
    planner: vi.fn(async () => plan),
    continuation: { revision: "state1", parse: vi.fn(String), resume: vi.fn(() => "Red") },
    execute: vi.fn<SuperAgentWorkerOptions<string>["execute"]>((_, { ask }) => ask("Color?", "pending")),
  } satisfies SuperAgentWorkerOptions<string>;
  const callbacks = {
    resultSubmitter: { taskId: packet.taskId, attemptId: packet.attemptId, inputVersion: 1,
      submit: vi.fn(), withProvenance: vi.fn() },
    reportStarted: vi.fn(), reportFailed: vi.fn(), reportProgress: vi.fn(),
    requestInput: vi.fn<WorkerExecutionCallbacks["requestInput"]>(async () => {}),
    deliverResult: vi.fn<WorkerExecutionCallbacks["deliverResult"]>(async () => {}),
  } satisfies WorkerExecutionCallbacks;
  return { options, callbacks };
}

describe("execution-only Super Agent Worker", () => {
  it("pins every contract dimension and advertises only the normalized execution resource", () => {
    const { options } = fixture();
    const worker = defineSuperAgentWorker(options);
    options.memory.maxBytes *= 2;
    options.revision = "v2";
    options.continuation.revision = "state2";
    expect(adapter(worker(connection)).capabilities.resources).toEqual([resource]);
    const defaults = defineSuperAgentWorker({ ...fixture().options, memory: {} });
    expect(adapter(defaults(connection)).capabilities.resources).toEqual([resource]);
    for (const change of [{ name: "other" }, { scope: "other" }, { revision: "v2" }, { planner: undefined },
      { continuation: undefined }, { memory: undefined }, { memory: { softFraction: .5 } }, { repair: undefined }]) {
      const other = defineSuperAgentWorker({ ...fixture().options, ...change });
      expect(adapter(other(connection)).capabilities.resources).not.toContain(resource);
    }
    expect(() => defineSuperAgentWorker({ ...options, revision: "" })).toThrow();
    expect(() => defineSuperAgentWorker({ ...options, planner: undefined, plannerTimeoutMs: 500 })).toThrow();
  });

  it("rejects incompatible assignments and waits before invoking the planner, executor or state parser", async () => {
    const { options, callbacks } = fixture();
    const split = adapter(defineSuperAgentWorker(options)(connection));
    const combined = adapter(executionWorker(options)(connection));
    const checkpoint = { revision: "state1", json: '"pending"', plan: { ...plan, inputVersion: 1 } };
    const prompt = "Color?";
    const { agent } = packet.context;
    const { route } = agent;
    const variants = [
      { route: { ...route, execution: undefined } }, { route: { ...route, execution: "obsolete" } },
      { route: { ...route, name: "other" } }, { route: { ...route, scope: "other" } },
      { memory: { ...memory, hardFraction: .9 } }, { continuationRevision: "state2" },
      { repair: undefined }, { planVersion: undefined }, { version: 2 },
    ];
    const reject = async (worker: typeof split, candidate: TaskPacket) => {
      expect(await worker.startAttempt(candidate, callbacks)).toEqual({ accepted: false, preExecutionRejected: true });
      const requestId = waitId(connection.workerId, candidate, prompt, checkpoint);
      expect(worker.restoreWaiting!({ packet: candidate, prompt, requestId, checkpoint }, callbacks)).toBe(false);
    };
    for (const change of variants) await reject(split, { ...packet, context: { agent: { ...agent, ...change } } });
    await reject(split, { ...packet, authScope: { ...packet.authScope, allowedActions: ["write"] } });
    await reject(split, { ...packet, inputVersion: 2, context: { agent: { ...agent, version: 2, input: "red" },
      subscriptionEvents: [{ inputVersion: 2, kind: "correction", input: "red" }] } });
    await reject(combined, packet);
    expect(options.planner).not.toHaveBeenCalled();
    expect(options.execute).not.toHaveBeenCalled();
    expect(options.continuation.parse).not.toHaveBeenCalled();
    expect(options.continuation.resume).not.toHaveBeenCalled();
  });

  it("resumes an exact checkpoint on a replacement without a second plan or execution", async () => {
    const { options, callbacks } = fixture();
    const worker = defineSuperAgentWorker(options);
    expect(await adapter(worker(connection)).startAttempt(packet, callbacks)).toMatchObject({ accepted: true });
    await waitUntil(() => callbacks.requestInput.mock.calls.length > 0);
    const [{ requestId, prompt, agentCheckpoint }] = callbacks.requestInput.mock.calls[0];
    const next = adapter(worker(connection));
    expect(next.restoreWaiting!({ packet, requestId: requestId!, prompt, checkpoint: agentCheckpoint! }, callbacks)).toBe(true);
    agentCheckpoint!.plan!.goal = "changed after restore";
    expect(options.continuation.resume).not.toHaveBeenCalled();
    expect(await next.appendInput!({ taskId: packet.taskId, attemptId: packet.attemptId, inputVersion: 2,
      content: "red", substantive: true, inReplyToRequestId: requestId })).toEqual({ stage: "processed" });
    await waitUntil(() => callbacks.deliverResult.mock.calls.length > 0);
    expect(options.planner).toHaveBeenCalledOnce();
    expect(options.execute).toHaveBeenCalledOnce();
    expect(options.continuation.resume).toHaveBeenCalledWith(expect.objectContaining({
      ...plan, inputVersion: 2, input: "red", scope: "shelf" }), "pending", expect.anything());
    expect(callbacks.deliverResult.mock.calls[0][0]).toMatchObject({ conclusion: "Red", inputVersion: 2,
      metadata: { agentPlan: { ...plan, inputVersion: 1 } } });
    expect(JSON.stringify(options.execute.mock.calls[0][0])).not.toContain("local-id");
    expect(callbacks.reportFailed).not.toHaveBeenCalled();
  });
});
