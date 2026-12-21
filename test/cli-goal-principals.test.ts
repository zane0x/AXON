import { spawn, spawnSync } from "node:child_process";
import { once } from "node:events";
import fs from "node:fs";
import path from "node:path";
import { describe, expect, it } from "vitest";
import type { AttemptAssignMessage, WorkerSyncResponse } from "../src/protocol/index.js";
import { createTempDbPath, waitUntil } from "./helpers.js";

const args = ["--import", "tsx", "src/cli/index.ts", "router", "start"];
const auth = { authorization: "Bearer fixture", "content-type": "application/json" };
const message = () => ({ messageId: crypto.randomUUID(), timestamp: new Date().toISOString() });
const capabilities = { runtime: "fixture", resources: [], supportsAppendInput: false, supportsQuery: false,
  supportsCancel: false, supportsResume: false, inputAckGranularity: "received", maxConcurrency: 1 };

function fixtures(dir: string, dbPath: string) {
  const owner = path.join(dir, "owner.mjs"), verifier = path.join(dir, "verifier.mjs"),
    binding = path.join(dir, "bindings.json"), log = path.join(dir, "calls"), imports = path.join(dir, "imports"),
    release = path.join(dir, "release");
  fs.writeFileSync(verifier, `import fs from "node:fs";
    fs.appendFileSync(${JSON.stringify(imports)}, "imported\\n");
    export default { name:"self-claimed-principal", goalPrincipal:{principalId:"spoof"},
      register(ctx) { ctx.registerWorkPlugin({
       name:"visible-verifier", matches:e=>e.kind==="cli-test", deriveGroupKey:()=>undefined,
       createInitialPlan:e=>({title:String(e.payload.title), goal:String(e.payload.title), phase:"inspect",
         authScope:{mode:"read_only",allowedResources:[],allowedActions:[],forbiddenActions:[]},
         deliverableSpec:{},context:{}, continuation:{executor:"visible-owner",maxCalls:2,decideBefore:new Date(Date.now()+120000).toISOString()},
         goalOwner:{executor:"visible-owner",principalId:"operator-owner",reviewBefore:new Date(Date.now()+100000).toISOString()}}),
       verifyResult:()=>({status:"needs_review", summary:"independent verdict", reasons:["missing_fixture_evidence"]}),
      }); } };`);
  fs.writeFileSync(owner, `import fs from "node:fs";
    export default { name:"different-label", register(ctx) {
      ctx.registerContinuationExecutor({name:"visible-owner", async decide(input) {
        fs.appendFileSync(${JSON.stringify(log)}, input.title+"\\n");
        if(input.title==="slow") {
          while(!fs.existsSync(${JSON.stringify(release)})) await new Promise(r=>setTimeout(r,20));
          fs.appendFileSync(${JSON.stringify(log)}, "late-return\\n");
        }
        return {action:"rework",expectedInputVersion:input.inputVersion,reason:"independent advice",reworkInstructions:"Inspect fixture again"};
      }});
    } };`);
  const configure = (revision = "one") => fs.writeFileSync(binding, JSON.stringify([
    [verifier, "operator-verifier", "one"], [owner, "operator-owner", revision],
  ]));
  configure();
  const options = ["--db", dbPath, "--port", "0", "--token", "fixture", "--allow-worker", "w",
    "--plugin", verifier, "--plugin", owner];
  return { owner, verifier, binding, configure, log, imports, release, options };
}

async function start(options: string[]) {
  const child = spawn(process.execPath, [...args, ...options], { stdio: ["ignore", "pipe", "pipe"] });
  let stdout = "", stderr = "";
  child.stdout.on("data", chunk => { stdout += chunk; });
  child.stderr.on("data", chunk => { stderr += chunk; });
  const close = async () => {
    if (child.exitCode !== null || child.signalCode !== null) return;
    const exited = once(child, "exit");
    child.kill("SIGTERM");
    const fallback = setTimeout(() => child.kill("SIGKILL"), 2000);
    try { await exited; } finally { clearTimeout(fallback); }
  };
  try {
    await waitUntil(() => stdout.includes("router_started") || child.exitCode !== null, 6000);
    const line = stdout.split("\n").find(s => s.includes("\"router_started\""));
    if (!line) throw new Error("CLI Router failed: " + stderr);
    const { url } = JSON.parse(line) as { url: string };
    const request = async (route: string, body?: object) => fetch(url + "/api/v1/" + route, {
      headers: auth, ...(body === undefined ? {} : { method: "POST", body: JSON.stringify(body) }),
    });
    return { request, close };
  } catch (e) { await close(); throw e; }
}

describe("CLI host trusted Goal Owner registrations", () => {
  it("uses distinct host identities, rejects revision drift and bounds slow decisions with replay intact", async () => {
    const tmp = createTempDbPath();
    const f = fixtures(tmp.dir, tmp.dbPath);
    const boot = (timeout: string) => start([...f.options, "--plugin-principals", f.binding, "--decision-timeout-ms", timeout]);
    let host = await boot("5000");
    const sync = async () => (await (await host.request("workers/w/sync", { capabilities })).json()) as WorkerSyncResponse;
    const send = async (body: object) => {
      const response = await host.request("workers/w/messages", body);
      expect(response.ok).toBe(true);
      return response.json();
    };
    const result = async (title: string) => {
      await sync();
      const response = await host.request("events", { source: "fixture", kind: "cli-test", payload: { title } });
      expect(response.status).toBe(201);
      const { taskId } = await response.json();
      const assign = (await sync()).pendingMessages.find((msg): msg is AttemptAssignMessage =>
        msg.type === "attempt.assign" && msg.packet.taskId === taskId)!;
      expect(assign).toBeDefined();
      const { attemptId, inputVersion } = assign.packet;
      await send({ ...message(), type: "attempt.accept", taskId, attemptId, inReplyTo: assign.messageId, accepted: true });
      const report = { ...message(), type: "attempt.result", taskId, attemptId, inputVersion,
        conclusion: "fixture", evidence: [], artifacts: [], unresolved: [] };
      expect((await send(report)).stage).toBe("processed");
      return { taskId, report };
    };
    const state = async (task: string) => (await (await host.request("tasks/" + task)).json());
    try {
      const quick = await result("quick");
      expect((await state(quick.taskId)).goalOwner).toMatchObject({ principalId: "operator-owner", revision: "one",
        latestCase: { verifierPrincipalId: "operator-verifier", current: true, status: "advisory_ready" } });
      await host.close();
      f.configure("two");
      host = await boot("35");
      expect((await state(quick.taskId)).goalOwner.latestCase.current).toBe(false);
      expect((await send(quick.report)).stage).toBe("duplicate");

      const slow = await result("slow");
      const beforeReturn = fs.readFileSync(f.log, "utf8");
      expect(beforeReturn).toBe("quick\nslow\n");
      expect((await send(slow.report)).stage).toBe("duplicate");
      fs.writeFileSync(f.release, "go");
      await waitUntil(() => fs.readFileSync(f.log, "utf8").includes("late-return"));
      const slowState = await state(slow.taskId);
      expect(slowState.attempts).toHaveLength(1);
      expect(slowState.goalOwner.latestCase.advisory).toBeUndefined();
      expect(fs.readFileSync(f.log, "utf8")).toBe("quick\nslow\nlate-return\n");
    } finally { await host.close(); tmp.cleanup(); }
  }, 15_000);

  it("rejects ambiguous or unconfigured startup bindings before module import, preserves legacy untrusted loads", async () => {
    const tmp = createTempDbPath();
    const f = fixtures(tmp.dir, tmp.dbPath);
    const fail = (extra: string[], error: RegExp) => {
      const r = spawnSync(process.execPath, [...args, ...f.options, ...extra], { encoding: "utf8", timeout: 6000 });
      expect(r.status).toBe(1);
      expect(r.stderr).toMatch(error);
      expect(fs.existsSync(f.imports)).toBe(false);
    };
    try {
      fs.writeFileSync(f.binding, JSON.stringify([[f.verifier, "same", "one"], [f.owner, "same", "two"]]));
      fail(["--plugin-principals", f.binding], /duplicate plugin binding or trusted goal principal/);
      const unknown = path.join(tmp.dir, "unlisted.mjs");
      fs.writeFileSync(unknown, "export default {};");
      fs.writeFileSync(f.binding, JSON.stringify([[unknown, "other", "one"]]));
      fail(["--plugin-principals", f.binding], /does not match an explicit/);
      f.configure();
      const alias = path.join(tmp.dir, "alias.mjs");
      fs.linkSync(f.verifier, alias);
      fail(["--plugin-principals", f.binding, "--plugin", alias], /duplicate or aliased/);
      fail(["--decision-timeout-ms", "30001"], /from 1 through 30000/);
      fail(["--decision-timeout-ms", "5e3"], /from 1 through 30000/);
      const host = await start(f.options);
      try {
        const response = await host.request("events", { source: "fixture", kind: "cli-test", payload: { title: "legacy" } });
        expect(response.ok).toBe(false);
        expect(await response.text()).toMatch(/distinct host-registered verifier/);
      } finally { await host.close(); }
    } finally { tmp.cleanup(); }
  }, 15_000);
});
