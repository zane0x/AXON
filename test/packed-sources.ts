import { spawn } from "node:child_process";
import { once } from "node:events";
import fs from "node:fs";
import path from "node:path";
import { expect } from "vitest";
import { waitUntil } from "./helpers.js";

// The consumer runs only the installed CLI and public SDK, with no tsx or repository imports.
export async function checkPackedSources(cwd: string, bin: string) {
  const file = (name: string) => path.join(cwd, name);
  fs.copyFileSync(file("node_modules/axon/examples/catalog-source.mjs"), file("catalog-source.mjs"));
  fs.copyFileSync("test/fixtures/source-probe.mjs", file("source-probe.mjs"));
  const trace = () => fs.readFileSync(file("source-trace"), "utf8").trim().split("\n");
  const run = async (mode: string, sources: string[], error?: RegExp) => {
    fs.writeFileSync(file("source-trace"), "");
    const child = spawn(bin, ["router", "start", "--db", "books.db", "--port", "0", "--token", "fixture",
      "--plugin", "./source-probe.mjs", ...sources.flatMap(name => ["--source", name])],
      { cwd, env: { ...process.env, PROBE_MODE: mode }, stdio: ["ignore", "pipe", "pipe"] });
    let out = "", err = "";
    child.stdout.on("data", chunk => { out += chunk; });
    child.stderr.on("data", chunk => { err += chunk; });
    const exited = once(child, "close");
    const fallback = setTimeout(() => child.kill("SIGKILL"), 8000);
    try {
      if (mode === "blocked") {
        await waitUntil(() => trace().includes("start"));
        child.kill("SIGINT");
      } else if (!error) {
        await waitUntil(() => out.includes("router_started") || child.exitCode !== null);
        const line = out.split("\n").find(l => l.includes("router_started"));
        expect(line).toBeDefined();
        const { url } = JSON.parse(line!);
        const api = async (route: string, body?: object) => {
          const response = await fetch(url + "/api/v1/" + route, {
            headers: { authorization: "Bearer fixture", "content-type": "application/json" },
            ...(body && { method: "POST", body: JSON.stringify(body) }),
          });
          expect(response.ok).toBe(true);
          return response.json();
        };
        const { tasks } = await api("tasks");
        if (mode === "passive") expect(tasks).toHaveLength(0);
        else {
          expect(tasks).toHaveLength(1);
          const [{ taskId, inputVersion }] = tasks;
          expect(inputVersion).toBe(mode === "drain" ? 1 : 2);
          if (mode === "drain") {
            const route = "workers/sim-worker-1";
            const sync = () => api(route + "/sync", { capabilities: { runtime: "fixture", resources: [],
              supportsAppendInput: true, supportsQuery: false, supportsCancel: false, supportsResume: false,
              inputAckGranularity: "received", maxConcurrency: 1 } });
            await sync();
            const assignment = (await sync()).pendingMessages.find((m: { type: string }) => m.type === "attempt.assign");
            expect(assignment.packet.taskId).toBe(taskId);
            await api(route + "/messages", { type: "attempt.accept", taskId, attemptId: assignment.packet.attemptId,
              messageId: "books-accepted", inReplyTo: assignment.messageId, timestamp: new Date().toISOString(), accepted: true });
            expect((await api("tasks/" + taskId)).task.status).toBe("RUNNING");
            fs.writeFileSync(file("reply-now"), "");
            await waitUntil(() => trace().includes("in-flight"));
          } else {
            const detail = await api("tasks/" + taskId);
            expect(JSON.parse(detail.task.contextJson).subscriptionEvents).toMatchObject([{ eventId: "books:inbox:18" }]);
            expect(detail.messages.filter((m: { msgType: string }) => m.msgType === "attempt.append_input")).toHaveLength(1);
          }
        }
        child.kill("SIGTERM");
      }
      const [code] = await exited;
      expect(code).toBe(error ? 1 : 0);
      expect(out + err).not.toMatch(/synthetic-private-value|closed database|database connection is not open/i);
      if (error || mode === "blocked") expect(out).not.toContain("router_started");
      if (error) expect(err).toMatch(error);
      return trace();
    } finally {
      clearTimeout(fallback);
      if (child.exitCode === null && child.signalCode === null) child.kill("SIGKILL");
      await exited;
    }
  };

  expect(await run("passive", [])).toEqual(["register"]);
  expect(await run("duplicate", ["books"], /Ambiguous/)).toEqual(["register"]);
  expect(await run("parse", ["books", "panic-source"], /not runnable/)).toEqual(["register"]);
  expect(await run("failed", ["first", "books"], /Source startup failed/))
    .toEqual(["register", "first", "start", "stop", "late-rejected", "first-stop"]);
  expect(await run("blocked", ["books", "first"])).toEqual(["register", "start", "stop", "late-rejected"]);
  expect(await run("pending", ["books"], /Source intake failed|Source emission failed/))
    .toEqual(["register", "start", "plan", "stop", "late-rejected"]);
  // Recovery runs before start, a real assignment receives the follow-up, then
  // SIGTERM closes admission while the WorkPlugin is still handling that input.
  expect(await run("drain", ["books"])).toEqual(["register", "plan", "start", "ack",
    "invalid-rejected", "in-flight", "stop", "late-rejected", "drained"]);
  expect(await run("replay", ["books"])).toEqual(["register", "start", "ack", "ack",
    "invalid-rejected", "stop", "late-rejected"]);
}
