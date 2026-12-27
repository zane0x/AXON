import { defineAgentReader, defineAgentReaderProgress, defineSuperAgentWorker } from "axon/sdk";
import { domain, plan, request, scope } from "./stalls-data.mjs";

const { AXON_TOKEN: authToken, WORKER_INSTANCE: instanceId } = process.env;
if (!authToken || !instanceId || process.env.STALL_COUNTS) throw Error("Expected a supervised Worker");

const reader = defineAgentReader({
  ...domain,
  propose({ instructions, facts, budget, canAsk }) {
    if (instructions.length !== 1 || instructions[0].input !== request || canAsk) throw Error("Unexpected request");
    const refs = facts.map(f => f.ref);
    process.send?.({ event: "proposal", refs, reads: budget.readsUsed, turns: budget.modelTurnsUsed });
    if (facts.length < 4) return { kind: "read", tool: "shortage", args: { stall: facts.length + 1 } };
    const total = facts.reduce((sum, f) => sum + Number(f.value), 0);
    return { kind: "finish", conclusion: String(total), evidence: refs };
  },
  render(_job, text, evidence) {
    if (evidence.length !== 4) throw Error("Incomplete inventory");
    return text;
  },
});

const create = defineSuperAgentWorker({
  ...reader, name: "stalls", scope, revision: "v1",
  progress: { ...defineAgentReaderProgress(domain), instanceId },
  planner({ taskId }) {
    process.send?.({ event: "plan", taskId });
    return plan;
  },
  execute(job, control) {
    process.send?.({ event: "start", taskId: job.taskId, attemptId: control.attemptId, instanceId });
    return reader.execute(job, control);
  },
});

const worker = create({ routerUrl: process.argv[2], workerId: "stalls", authToken, autoReconnect: false });
process.on("message", async command => {
  if (command !== "reconnect") return;
  await worker.disconnect();
  await worker.connect();
  process.send?.({ event: "reconnected" });
});
await worker.connect();
process.send?.({ event: "connected" });
