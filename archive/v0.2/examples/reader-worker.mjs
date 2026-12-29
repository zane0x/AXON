import { createHash } from "node:crypto";
import { once } from "node:events";
import { readFileSync } from "node:fs";
import { isDeepStrictEqual as same } from "node:util";
import { AgentReaderError, defineAgentReader, defineAgentReadTool, defineSuperAgentWorker } from "axon/sdk";
import { propose } from "./reader-provider.mjs";

const { NOTES_WORKER: mode, AXON_TOKEN: authToken } = process.env;
if (!mode || !authToken || process.env.NOTES_READER) throw Error("Worker-only notes module");
const snapshot = readFileSync("catalog.json", "utf8");
const version = createHash("sha256").update(snapshot).digest("hex");
/** @type {import("./reader-data.mjs").Catalog} */
const catalog = JSON.parse(snapshot);
const pages = new Map(Object.entries(catalog.pages));
let enabled = true;
/** @param {import("axon/sdk").AgentJob} job */
const authorized = job => enabled && job.scope === "public";

const list = defineAgentReadTool({
  name: "list", description: "Public metadata for all notes. Takes no arguments.",
  parseArgs(raw) {
    if (!same(raw, {})) throw Error("Unexpected arguments");
    return {};
  },
  parseResult(raw) {
    if (!same(raw, catalog.entries)) throw Error("Unknown index");
    return catalog.entries;
  },
  allow: (job, _args, prior) => authorized(job) && prior.length === 0,
  read() {
    process.send?.({ event: "read", value: "list" });
    return structuredClone(catalog.entries);
  },
  accept: (job, _args, value) => authorized(job) && same(value, catalog.entries),
});

const open = defineAgentReadTool({
  name: "open", description: "Read a public note or a linked review by its observed id.",
  parseArgs(raw) {
    if (!raw || typeof raw !== "object" || !("id" in raw) || typeof raw.id !== "string" ||
        !/^[a-z]+$/.test(raw.id) || !same(raw, { id: raw.id })) throw Error("Invalid note id");
    return { id: raw.id };
  },
  parseResult(raw) {
    const page = [...pages.values()].find(p => same(p, raw));
    if (!page) throw Error("Unknown page");
    return page;
  },
  allow(job, { id }, prior) {
    if (!authorized(job) || !pages.has(id)) return false;
    const row = catalog.entries.find(entry => entry.id === id);
    if (row) return !row.draft && prior.some(f => f.tool === "list") &&
      job.history.every(h => h.kind !== "answer" || h.input === row.area) &&
      (row.field || !job.history.some(h => h.input === "Field notes only."));
    return prior.some(f => f.tool === "open" && pages.get(String(f.args.id))?.next === id);
  },
  async read(_job, { id }, signal) {
    process.send?.({ event: "read", value: id });
    // The demo can delay one read and simulate a stale result after cancellation.
    if (id === process.env.SLOW_NOTE) {
      if (!signal.aborted) await once(signal, "abort");
      process.send?.({ event: "aborted" });
    }
    if (mode === "revoked" && id === "cove") {
      await once(process, "message");
      enabled = false;
    }
    return structuredClone(pages.get(id));
  },
  accept: (job, { id }, value) => authorized(job) && same(value, pages.get(id)),
});

const reader = defineAgentReader({
  revision: "notes1", tools: [list, open], dataVersion: () => version, authorize: authorized,
  propose(view) {
    if (mode === "spurious") return { kind: "read", tool: "publish", args: {} };
    const action = propose(view);
    // Cite real facts but omit the final approval. The verifier must reject it.
    if (mode === "proof" && action.kind === "finish") return { ...action, evidence: action.evidence.slice(0, -1) };
    return action;
  },
  render(_job, conclusion, evidence) {
    const citations = evidence.map(f => f.tool === "list" ? "list" : f.args.id);
    return conclusion + " [" + citations.join(", ") + "]";
  },
});

const createWorker = defineSuperAgentWorker({
  name: "notes", scope: "public", revision: "v1", memory: {}, ...reader,
  async execute(job, control) {
    try { return await reader.execute(job, control); }
    catch (error) {
      if (error instanceof AgentReaderError) process.send?.({ event: "blocked", value: error.code });
      throw error;
    }
  },
});
const worker = createWorker({ workerId: "notes", routerUrl: process.argv[2], authToken, autoReconnect: false });
await worker.connect();
process.send?.({ event: "connected" });
