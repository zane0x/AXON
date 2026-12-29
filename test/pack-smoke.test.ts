import { type ChildProcess, execFile, execFileSync, spawn } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import { promisify } from "node:util";
import path from "node:path";
import { describe, expect, it, vi } from "vitest";
import type { AttemptAssignMessage, AttemptQueryMessage, WorkerSyncResponse } from "../src/protocol/index.js";
import { waitUntil } from "./helpers.js";
import { checkPackedSources } from "./packed-sources.js";

function findTarball(dir: string): string {
  const files = fs.readdirSync(dir).filter((f) => f.endsWith(".tgz"));
  if (files.length === 0) {
    throw new Error(`No .tgz tarball generated in ${dir}`);
  }
  return path.join(dir, files[0]);
}

// Every child must finish before an assertion can unwind the fixture. A
// failing sibling must not orphan a compiler or a writer to NODE_COMPILE_CACHE.
async function finishGroup<T extends unknown[]>(jobs: [...T]) {
  const settled = await Promise.allSettled(jobs);
  const errors = settled.flatMap(r => r.status === "rejected" ? [r.reason] : []);
  if (errors.length === 1) throw errors[0];
  if (errors.length) throw new AggregateError(errors, errors.map(String).join("\n"));
  return Promise.all(jobs); // Already fulfilled. Retain tuple types.
}

async function stopProc(child: ChildProcess | null): Promise<void> {
  if (!child || child.exitCode !== null || child.signalCode !== null) return;
  await new Promise<void>((resolve) => {
    const kill = setTimeout(() => child.kill("SIGKILL"), 2000);
    child.once("close", () => {
      clearTimeout(kill);
      resolve();
    });
    child.kill("SIGTERM");
  });
}

describe("P1 packed tarball production install & CLI smoke test", () => {
  it("installs production-only dependencies without tsx, imports all 3 subpaths, and runs CLI router + worker sim end-to-end", async () => {
    const tmpRoot = fs.mkdtempSync(path.join(os.tmpdir(), "axon-pack-smoke-"));
    const packDir = path.join(tmpRoot, "pack");
    const consumerDir = path.join(tmpRoot, "consumer");
    fs.mkdirSync(packDir, { recursive: true });
    fs.mkdirSync(consumerDir, { recursive: true });

    let routerProc: ChildProcess | null = null;
    let workerProc: ChildProcess | null = null;
    const failures: unknown[] = [];

    try {
      const repoRoot = process.cwd();
      execFileSync("pnpm", ["build"], { cwd: repoRoot, stdio: "pipe", timeout: 45_000 });
      execFileSync(
        "pnpm",
        ["pack", "--pack-destination", packDir],
        { cwd: repoRoot, stdio: "pipe", timeout: 45_000 },
      );

      const tarball = findTarball(packDir);
      fs.writeFileSync(
        path.join(consumerDir, "package.json"),
        JSON.stringify(
          {
            name: "axon-smoke-consumer",
            version: "0.0.0",
            private: true,
            type: "module",
            dependencies: {
              axon: `file:${tarball}`,
            },
          },
          null,
          2,
        ),
      );
      fs.writeFileSync(
        path.join(consumerDir, "pnpm-workspace.yaml"),
        "allowBuilds:\n  better-sqlite3: true\n",
      );

      execFileSync(
        "pnpm",
        ["install", "--prod", "--prefer-offline"],
        { cwd: consumerDir, stdio: "pipe", timeout: 45_000 },
      );

      // Verify devDependency tsx is NOT present in production install
      expect(fs.existsSync(path.join(consumerDir, "node_modules/tsx"))).toBe(
        false,
      );

      // Share only compiled code between fresh Node processes in this
      // temporary install. Each CLI still loads the actual installed files.
      vi.stubEnv("NODE_COMPILE_CACHE", path.join(tmpRoot, "node-cache"));

      // Strictly compile the shipped example and consumer against installed declarations.
      for (const name of ["progress-consumer.mts", "progress-catalog.mts"]) {
        fs.copyFileSync(path.join(repoRoot, "test/fixtures", name), path.join(consumerDir, name));
      }
      const examples = ["observe-progress.mjs", "planner.mjs", "digest.mjs", "conversation.mjs", "memory.mjs",
        "private-host.mjs", "private-worker.mjs", "withdraw-host.mjs", "withdraw-worker.mjs"];
      for (const name of examples) {
        fs.copyFileSync(path.join(consumerDir, "node_modules/axon/examples", name), path.join(consumerDir, name));
      }
      // The existing external observer fixture also emits progress-catalog.mjs.
      const demos = ["progress-catalog", "progress-host", "progress-worker", "run-progress",
        "amendment-host", "run-amendment",
        "slots-host", "slots-worker", "run-slots", "reader-data", "reader-provider", "reader-host",
        "reader-worker", "run-reader", "successor-host", "successor-worker", "run-successor",
        "sources-host", "sources-worker", "run-sources", "wait-host", "wait-worker", "run-wait",
        "reconfirm-host", "reconfirm-worker", "run-reconfirm",
        "selection-host", "selection-worker", "run-selection"].map(name => "examples/" + name + ".mjs");
      fs.mkdirSync(path.join(consumerDir, "examples"));
      for (const name of demos) {
        fs.copyFileSync(path.join(consumerDir, "node_modules/axon", name), path.join(consumerDir, name));
      }
      // Only progress-consumer needs emitted JS. The installed CLI examples
      // can run directly while TypeScript checks the whole set.
      const compile = () => promisify(execFile)("pnpm", ["exec", "tsc", "--strict", "--skipLibCheck", "--allowJs", "--checkJs",
        "--target", "ES2023", "--module", "NodeNext", "--types", "node",
        "--typeRoots", path.join(repoRoot, "node_modules/@types"), "--outDir", path.join(consumerDir, "compiled"),
        ...["progress-consumer.mts", "progress-catalog.mts", ...examples, ...demos].map(f => path.join(consumerDir, f))],
        { cwd: repoRoot, timeout: 30_000 });
      // Each driver has a separate SQLite file and ephemeral port. Overlap
      // independent waits while keeping the per-process and suite deadlines.
      const run = async (script: string, env = process.env, ...args: string[]) =>
        (await promisify(execFile)(process.execPath, [script, ...args],
        { cwd: consumerDir, env, encoding: "utf8", timeout: 20_000 })).stdout;
      const demo = (name: string, env = process.env) => run("node_modules/axon/examples/run-" + name + ".mjs", env);
      const axonBin = path.join(consumerDir, "node_modules/.bin/axon");
      // Keep the process fan-out bounded on a shared CI runner.
      const [standard, expanded, observation] = await finishGroup([
        demo("super-agent", { ...process.env, EXTRA_BOOK: "no" }),
        demo("super-agent", { ...process.env, EXTRA_BOOK: "yes" }),
        compile().then(() => run("compiled/progress-consumer.mjs")),
        checkPackedSources(consumerDir, axonBin),
      ]);
      expect(observation.trim()).toBe("external observation ok");
      const [rooms, withdrawn, recoveredScan, slots] = await finishGroup([
        demo("private"), demo("withdraw"), demo("progress"), demo("slots"),
      ]);
      expect(recoveredScan).toContain("1 plan, 11 reads, 11 commits, 1 verification, 1 delivery.");
      expect(recoveredScan).toContain("Changed catalog blocked the old scan.");
      expect(recoveredScan).toContain("Withdrawal blocked the old scan.");
      expect(slots).toContain("8 questions, 8 resumes, 9 verified results. Each delivered once.");
      expect(withdrawn).toContain("Queued report stopped before dispatch.");
      expect(withdrawn).toContain("Shelf B stopped. Shelf A still needs a title.");
      expect(withdrawn).toContain("Please Stop This One — 2 books");
      expect(withdrawn).toContain("2 plans, 2 starts, 1 resume, 1 title, 1 verified delivery.");
      expect(withdrawn).toContain("Planner stopped before execution.");
      expect(withdrawn).toContain("Execution ignored abort. Stop still pending.");
      expect(withdrawn).toContain("Held report withdrawn before digest delivery.");
      expect(rooms).toContain("Obsolete v0 Worker stayed idle.");
      expect(rooms).toContain("desk > Which book number (1–2)?");
      expect(rooms).toContain("shelf > Which book number (1–3)?");
      expect(rooms).toContain("Revoked room withheld progress and the quoted answer.");
      expect(rooms).toContain("desk > Sky");
      expect(rooms).toContain("Two plans, two file reads, one resume and one verified result.");
      expect(await demo("amendment")).toContain("A stayed at v1. B reached v2 once.");

      // Check the installed declarations from a consumer, including callers that
      // forward the four-argument transport result as Promise<boolean> (#173).
      const transportCheck = path.join(consumerDir, "transport.mts");
      fs.writeFileSync(transportCheck, `
        import { inspectTaskAttention, type TaskAttention } from "axon/sdk";
        const inspect: (detail: unknown) => TaskAttention = inspectTaskAttention;
        const result = inspect(null);
        if (result.state === "question") {
          const kind: "clarification" | "permission" | "decision" = result.question;
        }
        import { defineSuperAgent, type AgentSource, type SuperAgentOptions } from "axon/sdk";
        export function reader(source: AgentSource, readPolicy: SuperAgentOptions["readPolicy"]) {
          return defineSuperAgent({
            name: "books", source, readPolicy,
            plan: ({ text }) => ({ goal: text, steps: ["read"] }),
            execute: ({ input }, { ask }) => input || ask("Color?"),
            verify: (job, artifact) => job.input === artifact,
            authorize: target => target.principalId === source.principalId,
            deliver: () => "unknown",
          });
        }
        export function durable(source: AgentSource, readPolicy: SuperAgentOptions["readPolicy"]) {
          return defineSuperAgent<{ next: string }>({
            name: "books", source, readPolicy,
            plan: ({ text }) => ({ goal: text, steps: ["read"] }),
            execute: (_, { ask }) => ask("Color?", { next: "filter" }),
            continuation: { revision: "v1",
              parse(value) {
                if (!value || typeof value !== "object" || !("next" in value) || typeof value.next !== "string") throw Error();
                return { next: value.next };
              },
              resume: (job, state, { signal }) => !signal.aborted && state.next === "filter" ? job.input : "",
            },
            verify: (job, result) => job.input === result, authorize: () => true, deliver: () => "sent",
          });
        }
        import { deriveReturnEventId } from "axon/sdk";
        import { defineReturnCommands, type ReturnChannel, type WorkPlugin, type ReturnCommand,
          type ReturnRoutingReceipt } from "axon/sdk";
        export function install(work: WorkPlugin, channel: ReturnChannel, commands: ReturnCommand[]) {
          return defineReturnCommands({ work, channel, commands, authorize: (command, taskId) =>
            command.event.kind === "count" && taskId === undefined });
        }
        export const start: ReturnChannel["start"] = async (emit, intake) => {
          if (!intake) return;
          const read = async (command: ReturnCommand) => {
            const { event, conversationRef } = command;
            const result: ReturnRoutingReceipt = await intake.submit(event, conversationRef);
            if (result.routingStatus === "ROUTED") {
              const id: string = result.taskId;
              // @ts-expect-error The return address is private.
              result.conversationRef;
            } else {
              // @ts-expect-error No binding from transport, ignored or uncertain outcomes.
              result.taskId;
            }
            return intake.lookup(event, conversationRef);
          };
        };
        const routed: string = deriveReturnEventId({ source: "films", principalId: "operator" }, "7");
        // @ts-expect-error A conversation address is outside the comparison API.
        deriveReturnEventId({ source: "films", principalId: "operator", conversationRef: "private" }, "7");
        import type { ConversationBinding, ScopedConversationReply, ScopedConversationTransport,
          ScopedDisclosure } from "axon/sdk";
        export async function forward(t: ScopedConversationTransport, b: ConversationBinding,
          r: ScopedConversationReply, s: AbortSignal, p: ScopedDisclosure): Promise<boolean> {
          return await t.send(b, r, s, p);
        }
        export const legacy: ScopedConversationTransport = { send(b, r, s, p) { return true; } };
        export const optedIn: ScopedConversationTransport = {
          async send(b, r, s, p) { return true; },
          async sendWithSuggestions(b, r, s, p, delivered) {
            return r.synthesis ? delivered(r.synthesis.suggestions) : false;
          },
        };
      `);
      // Verify all 3 subpath exports load cleanly under plain Node
      const exportsOut = execFileSync(
        process.execPath,
        [
          "-e",
          "Promise.all([import('axon/protocol'), import('axon/sdk'), import('axon/worker-sdk')]).then(() => console.log('subpaths ok'))",
        ],
        { cwd: consumerDir, encoding: "utf8", timeout: 20_000 },
      );
      expect(exportsOut.trim()).toBe("subpaths ok");

      // The installed host uses the public SDK and its own real CLI process.
      for (const [extra, transcript] of [["no", standard], ["yes", expanded]]) {
        expect(transcript).toContain("desk > " + (extra === "yes" ? "Lakes, Rivers, Sky" : "Rivers, Sky"));
        expect(transcript).toContain("Fresh Router and Worker. One question still waiting after 1600 ms.");
        expect(transcript).toContain("One catalog read, one resume.");
        expect(transcript).toContain("Verified v2 on the original attempt");
      }

      // Declaration checks and the second group of installed demos are independent.
      const [planner, digest, chat, memory] = await finishGroup([
        demo("planner"), demo("digest"), demo("conversation"), demo("memory"),
      ]);
      const [successor, sources, waits] = await finishGroup([
        demo("successor"), demo("sources"), demo("wait"),
        promisify(execFile)("pnpm", ["exec", "tsc", "--noEmit", "--strict", "--skipLibCheck",
          "--target", "ES2023", "--module", "NodeNext", "--moduleResolution", "NodeNext", transportCheck],
          { cwd: repoRoot, timeout: 30_000 }),
      ]);
      const [single, combined] = await finishGroup([
        demo("reconfirm"), run("node_modules/axon/examples/run-reconfirm.mjs", process.env, "--digest"),
      ]);
      expect(combined.trim().split("\n")).toEqual([
        "Two private subscriptions. Progress answered before any result.",
        "v4 needs confirmation. No work released.",
        "Confirmed once. Waiting for a newer passing build.",
        "Availability changed during progress delivery. The digest waited for the reply.",
        "Two results held while busy. One digest. Only its receipt queried after restart.",
        "One selected item revised once. The other result stayed separate.",
        "v5 verified and delivered once. v2.4.1 9ab317f",
      ]);
      expect(single.trim().split("\n")).toEqual([
        "v4 needs confirmation. No work released.",
        "Confirmed once. Waiting for a newer passing build.",
        "v5 verified and delivered once. v2.4.1 9ab317f",
      ]);
      expect(waits.trim().split("\n")).toEqual([
        "4 subscribed waits, no human questions.",
        "Fifth answer verified before any checklist.",
        "4 checklists queued. 3 resumed after capacity returned. 1 revoked.",
        "Pending checklist resumed once after restart.",
      ]);
      expect(sources.trim().split("\n")).toEqual([
        "feed > atlas.1 does not export rainMap.",
        "chat > atlas.2 exports rainMap.",
        "2 private replies, 2 verifications, 1 subscribed update.",
        "Dropped and revoked links stayed inactive.",
      ]);
      expect(successor.trim().split("\n")).toEqual([
        "desk > Which other prefix should I exclude?",
        "desk > forecast, wind",
        "desk > 2",
        "Replay returned the same task. Late revision blocked.",
        "desk > First or last?",
        "Stopped revision stayed closed.",
        "desk > weather",
        "Original artifact and delivery unchanged.",
      ]);
      expect(planner.trim().split("\n")).toEqual([
        "desk < list the books",
        "v1 held: List books / list titles",
        "shelf < list shelf A",
        "shelf > Rivers",
        "desk < exclude shelf B in every later format",
        "Worker reconnected on v2.",
        "desk < give me only the count",
        "v3 executed and checked: Count books / exclude shelf B, count",
        "Late titles ignored. Count 3 rejected. One repair verified count 2.",
        "desk > 2",
      ]);

      expect(digest.trim().split("\n").filter(line => !/^\d+\. /.test(line))).toEqual([
        "A received. B routed while A awaited assessment.",
        "Router restarted. A routed from the saved assessment.",
        "Four jobs running. Identical replay reused the original task.",
        "A > Which book number?",
        "A < 17",
        "B > 1 verified result",
        "A is busy. Three verified reports held.",
        "A > 3 verified results",
        "Lost receipt confirmed by lookup. No digest resent.",
        "Four full reports retrieved. All 799 catalog characters preserved.",
        "Access revoked. Receipt and report withheld.",
      ]);
      expect(digest).toContain("Closing time — The library closes at 18:00.");
      expect(digest).toContain("Count books — 80");
      expect(digest).toContain("Find a title — 📘 Book 17");
      expect(digest).toContain("List books — 📘 Book 01");

      expect(chat).toContain("A > Hello! I can list or count library books.");
      expect(chat.match(/A > Which topic\?/g)).toHaveLength(1);
      expect(chat).toContain("Restart confirmed the lost receipt.");
      expect(chat).toContain("Which task do you mean?");
      expect(chat.match(/Nature books · execute phase · waiting for input\nWhich shelf for nature books\?/g)).toHaveLength(2);
      expect(chat).toContain("A < East\nA > Rivers, Sky");
      expect(chat).toContain("A < West\nA > 1");
      expect(chat).toContain("Both answers reached the original attempts without another proposal.");
      expect(chat).toContain("Revoked membership blocked progress and reports.");

      expect(memory).toContain("a separate task recalled its own v2 and returned Sky");
      expect(memory).toContain("Revocation blocked a second read of v2.");
      expect(memory).toContain("A delayed brief and later summary failures");
      expect(memory).toContain("After restart the planner and executor recalled exclusions v2, v19 and v37.");
      expect(memory).toContain("The fresh Router checked all 38 originals.");
      const peaks = [...memory.matchAll(/^(\w+) peak UTF-8 JSON bytes (\d+) \/ 16384$/gm)];
      expect(peaks.map(m => m[1])).toEqual(["planner", "executor", "verifier", "summarizer"]);
      for (const [, , bytes] of peaks) {
        expect(Number(bytes)).toBeGreaterThan(0);
        expect(Number(bytes)).toBeLessThanOrEqual(Math.floor(16384 * 0.95));
      }
      expect(memory.match(/^desk > .*$/gm)).toEqual(["desk > 2"]);

      for (const fixture of ["return-consumer.mjs", "return-catalog.mjs", "review-consumer.mjs", "review-catalog.mjs",
        "updated-consumer.mjs", "updated-catalog.mjs"]) {
        fs.copyFileSync(path.join(repoRoot, "test/fixtures", fixture), path.join(consumerDir, fixture));
      }
      const installed = path.join(consumerDir, "node_modules/axon");
      expect(fs.readFileSync(path.join(installed, "docs/return-commands.md"), "utf8")).toContain("defineReturnCommands");
      fs.copyFileSync(path.join(installed, "examples/return-commands.mjs"), path.join(consumerDir, "return-commands.mjs"));
      for (const fixture of ["test/fixtures/command-host.mjs", "test/fixtures/command-consumer.mjs"]) {
        fs.copyFileSync(path.join(repoRoot, fixture), path.join(consumerDir, path.basename(fixture)));
      }
      // One production install. These isolated CLI fixtures use distinct
      // database names, logs and ephemeral ports. Keep the same time limits.
      const consumer = async (name: string) => (await promisify(execFile)(process.execPath,
        [name + "-consumer.mjs", axonBin], { cwd: consumerDir, encoding: "utf8", timeout: 20_000 })).stdout;
      const [returns, reviews, commands, reader] = await finishGroup([
        consumer("return"), consumer("review"), consumer("command"), demo("reader"),
      ]);

      for (const fixture of ["verified-catalog.mjs", "verified-results-installed.mjs"]) {
        fs.copyFileSync(path.join(repoRoot, "test/fixtures", fixture), path.join(consumerDir, fixture));
      }
      const resultsOut = execFileSync(process.execPath, ["verified-results-installed.mjs"],
        { cwd: consumerDir, encoding: "utf8", timeout: 20_000 });
      expect(resultsOut.trim()).toBe("verified results ok");

      // Exercise the cross-goal read-only SDK through the actually installed package.
      const conversationOut = execFileSync(process.execPath, ["--input-type=module", "-e", `
        import assert from "node:assert/strict";
        import {ReadOnlyConversationHost,SqliteConversationJournal,inspectTaskAttention} from "axon/sdk";
        assert.deepEqual(inspectTaskAttention(null), {state:"unknown",question:"unknown"});
        const journal = new SqliteConversationJournal("./conversation-smoke.db");
        try {
          const goals = [
            {id:"draft",title:"Draft",phase:"waiting_input",blocker:"input"},
            {id:"run",title:"Run",phase:"running",blocker:"none"},
          ];
          const host = new ReadOnlyConversationHost({journal,
            readScope:()=>({status:"visible",goals,complete:true}),
            propose:()=>({kind:"pending"}),
          });
          const result=await host.handle({binding:{actorId:"fixture",conversationId:"fixture-chat"},
            text:"What is waiting?",messageId:"query"},{
            send:(_binding,reply,_signal,disclosure)=>{
              assert.deepEqual(disclosure,[goals[0]]);
              assert.deepEqual(reply.query,{kind:"pending",complete:true});
              assert.match(reply.text,/Draft: Waiting for input/);
              assert.doesNotMatch(reply.text,/Run: Running/);
              return true;
            },
          });
          assert.equal(result.code,"pending");
          console.log("cross-goal query ok");
        } finally { journal.close(); }
      `], { cwd: consumerDir, encoding: "utf8", timeout: 20_000 });
      expect(conversationOut.trim()).toBe("cross-goal query ok");

      // Exercise opt-in ScopedConversationHost exposeFacts through the installed package.
      const scopedFactsOut = execFileSync(process.execPath, ["--input-type=module", "-e", `
        import assert from "node:assert/strict";
        import {ScopedConversationHost,SqliteConversationJournal,matchesScopedDisclosure} from "axon/sdk";
        const journal = new SqliteConversationJournal("./scoped-facts-smoke.db");
        try {
          const scope = {
            status: "visible",
            complete: true,
            goals: [{id:"g1",title:"Compile",phase:"queued",blocker:"dependency"}],
          };
          const host = new ScopedConversationHost({
            journal,
            allowedTools: ["status","blocker","risk"],
            exposeFacts: true,
            authorize: () => true,
            readScope: () => scope,
            propose: (turn) => turn.outcomes.length ? {kind:"finish"} : {kind:"tool",name:"risk",target:{title:"Compile"}},
          });
          const res = await host.handle(
            {binding:{actorId:"fixture",conversationId:"fixture-facts"},messageId:"m1",text:"risk"},
            {
              send: (actual, reply, _signal, proof) => {
                assert.equal(reply.code, "facts");
                assert.equal(proof.kind, "snapshot_facts");
                assert.ok(reply.facts);
                assert.equal(Object.isFrozen(reply.facts), true);
                assert.equal(reply.facts.complete, true);
                assert.equal(reply.facts.snapshotHash, proof.snapshotHash);
                assert.deepEqual(reply.facts.observations, [{
                  tool: "risk",
                  outcome: "found",
                  complete: true,
                  goal: {title:"Compile",phase:"queued",blocker:"dependency"},
                }]);
                assert.equal(matchesScopedDisclosure(proof, actual, true, scope), false);
                return matchesScopedDisclosure(proof, actual, true, scope, reply.facts);
              },
            },
          );
          assert.equal(res.status, "delivered");
          console.log("scoped facts ok");
        } finally { journal.close(); }
      `], { cwd: consumerDir, encoding: "utf8", timeout: 20_000 });
      expect(scopedFactsOut.trim()).toBe("scoped facts ok");

      // Exercise opt-in topicRetention through the installed package.
      const topicOut = execFileSync(process.execPath, ["--input-type=module", "-e", `
        import assert from "node:assert/strict";
        import {ScopedConversationHost,SqliteConversationJournal,matchesScopedDisclosure} from "axon/sdk";
        const journal = new SqliteConversationJournal("./topic-smoke.db");
        try {
          let reads = 0;
          const allowedTopics = ["topic:trees", "topic:rivers"];
          const host = new ScopedConversationHost({
            journal,
            allowedTools: ["status"],
            topicRetention: {
              enabled: true,
              allowedTopics,
              authorizeTopic: () => true,
              policyGeneration: 1,
              maxTurns: 4,
              ttlMs: 60_000,
            },
            authorize: () => true,
            readScope: () => { reads++; return { status: "visible", goals: [] }; },
            propose: (turn) => {
              if (turn.text === "trees") return { kind: "direct", text: "About trees.", topic: "topic:trees" };
              if (turn.text === "rivers") return { kind: "direct", text: "About rivers.", topic: "topic:rivers" };
              return { kind: "direct", text: "follow:" + (turn.topic ?? "none") };
            },
          });
          const send = (b, reply, _signal, disclosure) => {
            if (disclosure.kind === "membership_topic") {
              const live = journal.readLiveTopicState(b);
              assert.equal(matchesScopedDisclosure(disclosure, b, true), false);
              assert.equal(matchesScopedDisclosure(disclosure, b, true, undefined, undefined, {
                authorizedTopics: allowedTopics,
                nowMs: live.nowMs,
                currentTopic: live.retained,
              }), false);
              assert.equal(matchesScopedDisclosure(disclosure, b, true, undefined, undefined, {
                authorizedTopics: allowedTopics,
                policyGeneration: 1,
                currentTopic: live.retained,
              }), false);
              assert.equal(matchesScopedDisclosure(disclosure, b, true, undefined, undefined, {
                authorizedTopics: allowedTopics,
                policyGeneration: 1,
                nowMs: live.nowMs,
                currentTopic: live.retained,
              }), true);
            } else {
              assert.equal(matchesScopedDisclosure(disclosure, b, true), true);
            }
            last = reply.text;
            return true;
          };
          let last = "";
          const rA = { actorId: "fixture", conversationId: "room-a" };
          const rB = { actorId: "fixture", conversationId: "room-b" };
          assert.equal((await host.handle({ binding: rA, messageId: "a1", text: "trees" }, { send })).status, "delivered");
          assert.equal((await host.handle({ binding: rB, messageId: "b1", text: "rivers" }, { send })).status, "delivered");
          assert.equal((await host.handle({ binding: rA, messageId: "a2", text: "more?" }, { send })).status, "delivered");
          assert.match(last, /follow:topic:trees/);
          assert.equal((await host.handle({ binding: rB, messageId: "b2", text: "more?" }, { send })).status, "delivered");
          assert.match(last, /follow:topic:rivers/);
          assert.equal(reads, 0);
          console.log("topic continuity ok");
        } finally { journal.close(); }
      `], { cwd: consumerDir, encoding: "utf8", timeout: 20_000 });
      expect(topicOut.trim()).toBe("topic continuity ok");

      // Exercise opt-in exposeDirect through the installed package.
      const directOut = execFileSync(process.execPath, ["--input-type=module", "-e", `
        import assert from "node:assert/strict";
        import {ScopedConversationHost,SqliteConversationJournal,matchesScopedDisclosure} from "axon/sdk";
        const journal = new SqliteConversationJournal("./scoped-direct-smoke.db");
        try {
          let reads = 0;
          const host = new ScopedConversationHost({
            journal,
            allowedTools: ["status"],
            exposeDirect: true,
            authorize: () => true,
            readScope: () => { reads++; throw new Error("unexpected lookup"); },
            propose: () => ({ kind: "direct", text: "Bonjour." }),
          });
          const res = await host.handle(
            { binding: { actorId: "fixture", conversationId: "fixture-direct" }, messageId: "d1", text: "salut" },
            {
              send: (actual, reply, _signal, proof) => {
                assert.equal(reply.code, "direct");
                assert.equal(proof.kind, "membership");
                assert.ok(reply.direct);
                assert.equal(Object.isFrozen(reply.direct), true);
                assert.deepEqual(reply.direct, { notice: "general_explanation_no_lookup", body: "Bonjour." });
                assert.equal(matchesScopedDisclosure(proof, actual, true), false);
                return matchesScopedDisclosure(proof, actual, true, undefined, undefined, undefined, reply.direct);
              },
            },
          );
          assert.equal(res.status, "delivered");
          assert.equal(reads, 0);
          console.log("scoped direct ok");
        } finally { journal.close(); }
      `], { cwd: consumerDir, encoding: "utf8", timeout: 20_000 });
      expect(directOut.trim()).toBe("scoped direct ok");

      // Exercise opt-in reasoning through the installed package.
      const reasoningOut = execFileSync(process.execPath, ["--input-type=module", "-e", `
        import assert from "node:assert/strict";
        import {ScopedConversationHost,SqliteConversationJournal,matchesScopedDisclosure,resolveScopedGoalRef} from "axon/sdk";
        const journal = new SqliteConversationJournal("./scoped-reasoning-smoke.db");
        try {
          const scope = {
            status: "visible",
            complete: true,
            goals: [
              { id: "g-alpha", title: "Compile", phase: "queued", blocker: "dependency" },
              { id: "g-beta", title: "Review", phase: "waiting_input", blocker: "input" },
            ],
          };
          const details = {
            "g-alpha": { status: "visible", goalId: "g-alpha", complete: true, facts: [{ key: "wait", value: "dep" }] },
            "g-beta": { status: "visible", goalId: "g-beta", complete: true, facts: [{ key: "wait", value: "input" }] },
          };
          const host = new ScopedConversationHost({
            journal,
            allowedTools: ["status"],
            maxModelTurns: 5,
            reasoning: {
              enabled: true,
              capabilities: ["list_goals", "goal_detail"],
              readDetail: (_b, goalId) => details[goalId] ?? { status: "not_found" },
            },
            authorize: () => true,
            readScope: () => scope,
            propose: (turn) => {
              const obs = turn.observations ?? [];
              if (obs.length === 0) return { kind: "read", capability: "list_goals" };
              if (obs.length === 1) {
                const target = obs[0].items.find((i) => i.phase === "waiting_input");
                return { kind: "read", capability: "goal_detail", target: { ref: target.goalRef } };
              }
              return {
                kind: "synthesize",
                evidence: [
                  { goalRef: obs[1].goal.goalRef, observationRefs: [obs[0].ref, obs[1].ref], classification: "needs_input" },
                ],
                suggestions: [{ goalRef: obs[1].goal.goalRef, text: "Provide requested input." }],
              };
            },
          });
          const res = await host.handle(
            { binding: { actorId: "fixture", conversationId: "fixture-reason" }, messageId: "r1", text: "which can move?" },
            {
              send: (actual, reply, _signal, proof) => {
                assert.equal(reply.code, "synthesis");
                assert.equal(proof.kind, "snapshot_synthesis");
                assert.ok(reply.synthesis);
                assert.equal(matchesScopedDisclosure(proof, actual, true, scope), false);
                const freshDetails = proof.detailGoalRefs.map((ref) => details[resolveScopedGoalRef(actual, scope, ref).id]);
                return matchesScopedDisclosure(proof, actual, true, scope, undefined, undefined, undefined, {
                  synthesis: reply.synthesis,
                  details: freshDetails,
                });
              },
            },
          );
          assert.equal(res.status, "delivered");
          console.log("scoped reasoning ok");
        } finally { journal.close(); }
      `], { cwd: consumerDir, encoding: "utf8", timeout: 20_000 });
      expect(reasoningOut.trim()).toBe("scoped reasoning ok");

      // Exercise opt-in bounded goal_facts_batch and factCoverage through the installed package.
      const batchOut = execFileSync(process.execPath, ["--input-type=module", "-e", `
        import assert from "node:assert/strict";
        import {ScopedConversationHost,SqliteConversationJournal,matchesScopedDisclosure,resolveScopedGoalRef} from "axon/sdk";
        const journal = new SqliteConversationJournal("./scoped-batch-smoke.db");
        try {
          const scope = {
            status: "visible",
            complete: true,
            goals: [1, 2, 3, 4, 5].map((i) => ({ id: "bg-" + i, title: "Goal " + i, phase: "waiting_input", blocker: "input" })),
          };
          const details = Object.fromEntries([1, 2, 3, 4, 5].map((i) => [
            "bg-" + i,
            {
              status: "visible",
              goalId: "bg-" + i,
              complete: true,
              facts: [
                { key: "viewer_role", value: i === 5 ? "self" : "other" },
                { key: "internal_note", value: "strip-me" },
              ],
            },
          ]));
          const host = new ScopedConversationHost({
            journal,
            allowedTools: ["status"],
            reasoning: {
              enabled: true,
              capabilities: ["list_goals", "goal_facts_batch"],
              allowedFactKeys: ["viewer_role"],
              maxBatchGoals: 5,
              readDetail: (_b, goalId) => details[goalId] ?? { status: "not_found" },
            },
            authorize: () => true,
            readScope: () => scope,
            propose: (turn) => {
              const obs = turn.observations ?? [];
              if (obs.length === 0) return { kind: "read", capability: "list_goals" };
              if (obs.length === 1) {
                return { kind: "read", capability: "goal_facts_batch", goalRefs: obs[0].items.map((i) => i.goalRef), keys: ["viewer_role"] };
              }
              const list = obs[0];
              const batch = obs[1];
              const mine = batch.items.filter((i) => i.outcome === "found" && i.facts.some((f) => f.key === "viewer_role" && f.value === "self"));
              assert.equal(mine.length, 1);
              return {
                kind: "synthesize",
                evidence: list.items.map((g) => ({
                  goalRef: g.goalRef,
                  observationRefs: [list.ref, batch.ref],
                  classification: "needs_input",
                })),
              };
            },
          });
          const res = await host.handle(
            { binding: { actorId: "fixture", conversationId: "fixture-batch" }, messageId: "b1", text: "which wait on me?" },
            {
              send: (actual, reply, _signal, proof) => {
                assert.equal(reply.code, "synthesis");
                assert.equal(reply.synthesis.factCoverage.complete, true);
                assert.equal(reply.synthesis.factCoverage.inspectedGoals, 5);
                assert.equal(reply.synthesis.factCoverage.completeGoals, 5);
                assert.equal(reply.synthesis.factCoverage.totalVisible, 5);
                assert.deepEqual(reply.synthesis.factCoverage.keys, ["viewer_role"]);
                assert.equal(reply.synthesis.factCoverage.goals.length, 5);
                assert.ok(reply.synthesis.factCoverage.goals.every((g) => g.outcome === "complete"));
                assert.ok(!reply.text.includes("strip-me"));
                const freshDetails = proof.detailGoalRefs.map((ref) => details[resolveScopedGoalRef(actual, scope, ref).id]);
                return matchesScopedDisclosure(proof, actual, true, scope, undefined, undefined, undefined, {
                  synthesis: reply.synthesis,
                  details: freshDetails,
                });
              },
            },
          );
          assert.equal(res.status, "delivered");
          console.log("scoped batch ok");
        } finally { journal.close(); }
      `], { cwd: consumerDir, encoding: "utf8", timeout: 20_000 });
      expect(batchOut.trim()).toBe("scoped batch ok");

      // Exercise opt-in requireResolvedSelection through the installed package.
      const resolvedOut = execFileSync(process.execPath, ["--input-type=module", "-e", `
        import assert from "node:assert/strict";
        import {ScopedConversationHost,SqliteConversationJournal,matchesScopedDisclosure} from "axon/sdk";
        const dbPath = "./scoped-resolved-smoke.db";
        const scope = {
          status: "visible",
          complete: true,
          goals: [
            { id: "ga", title: "Compile", phase: "running", blocker: "none" },
            { id: "gb", title: "Test", phase: "queued", blocker: "dependency" },
          ],
        };
        const binding = { actorId: "fixture", conversationId: "fixture-resolved" };
        let lastTurn = null;
        const makeHost = (journal) => new ScopedConversationHost({
          journal,
          allowedTools: ["status"],
          requireResolvedSelection: true,
          authorize: () => true,
          readScope: () => scope,
          propose: (turn) => {
            if (turn.outcomes.length) return { kind: "finish" };
            lastTurn = { hasSelection: turn.hasSelection, flag: turn.selectionClarificationRequired === true };
            if (turn.text === "a") return { kind: "tool", name: "status", target: { title: "Compile" } };
            if (turn.text === "b") return { kind: "tool", name: "status", target: { title: "Test" } };
            if (turn.text === "d") return { kind: "direct", text: "General note." };
            if (turn.text === "c") return { kind: "clarify" };
            return { kind: "tool", name: "status", target: { selected: true } };
          },
        });
        const send = (b, _r, _s, p) => matchesScopedDisclosure(p, b, true, scope);
        let j = new SqliteConversationJournal(dbPath);
        try {
          assert.equal((await makeHost(j).handle({ binding, messageId: "1", text: "a" }, { send })).status, "delivered");
          assert.equal((await makeHost(j).handle({ binding, messageId: "2", text: "d" }, { send })).status, "delivered");
          assert.equal((await makeHost(j).handle({ binding, messageId: "3", text: "b" }, { send: () => false })).status, "uncertain");
        } finally { j.close(); }
        j = new SqliteConversationJournal(dbPath);
        try {
          let text = "";
          assert.equal((await makeHost(j).handle({ binding, messageId: "4", text: "follow" }, { send: (b, r, _s, p) => { text = r.text; return matchesScopedDisclosure(p, b, true, scope); } })).status, "delivered");
          assert.deepEqual(lastTurn, { hasSelection: false, flag: true });
          assert.ok(!text.includes("Compile"));
          assert.equal((await makeHost(j).handle({ binding, messageId: "5", text: "c" }, { send })).status, "delivered");
          assert.equal((await makeHost(j).handle({ binding, messageId: "6", text: "d" }, { send })).status, "delivered");
          assert.deepEqual(lastTurn, { hasSelection: false, flag: false });
          console.log("scoped resolved ok");
        } finally { j.close(); }
      `], { cwd: consumerDir, encoding: "utf8", timeout: 20_000 });
      expect(resolvedOut.trim()).toBe("scoped resolved ok");

      expect(returns.trim()).toBe("catalog returns ok");
      expect(reviews.trim()).toBe("catalog reviews ok");
      expect(commands.trim()).toBe("private commands ok");
      expect(reader).toContain("Saved list restored. The correction cancelled the unfinished desk read.");
      expect(reader).toContain("4 completed reads. No progress credit for the cancelled read.");
      expect(reader).toContain("Verified Herons nesting [list, marsh, seal]");
      expect(reader).toContain("Verified Terns arriving [list, cove, survey, stamp]");
      expect(reader).toContain("Unknown tool blocked before any read.");
      expect(reader).toContain("Verifier rejected the incomplete proof.");
      expect(reader).toContain("Revocation blocked further reads.");
      const helpOut = execFileSync(axonBin, ["--help"], {
        cwd: consumerDir,
        encoding: "utf8", timeout: 20_000,
      });
      expect(helpOut).toContain("AXON");
      expect(helpOut).toContain("--source");

      const write = (name: string, value: unknown) => {
        fs.writeFileSync(path.join(consumerDir,name+".tmp"),JSON.stringify(value));
        fs.renameSync(path.join(consumerDir,name+".tmp"),path.join(consumerDir,name));
      };
      const adapterPath = path.join(consumerDir,"scoped-adapter.mjs");
      fs.writeFileSync(adapterPath,`import fs from "node:fs";
        import {defineScopedInputAdapter,SqliteConversationJournal} from "axon/sdk";
        const json = path => JSON.parse(fs.readFileSync(path,"utf8"));
        const journal = new SqliteConversationJournal("./scoped-test.db");
        const valid = b => b.actorId==="fixture-actor" && b.conversationId==="fixture-chat";
        const visible = b => valid(b) && fs.existsSync("./cards") ? json("./cards") : [];
        export default defineScopedInputAdapter({ journal, readVisible:visible,
          authorize:b=>visible(b).some(c=>c.taskId===b.taskId),
          async connect(host, signal) {
            if (fs.existsSync("./hold-init")) {
              fs.writeFileSync("./initializing",JSON.stringify(host.receipt({actorId:"fixture-actor",conversationId:"fixture-chat"},"unavailable")));
              while (!fs.existsSync("./initialized")) await new Promise(r=>setTimeout(r,20));
            }
            const timer=setInterval(()=>{
              if(!fs.existsSync("./command"))return;
              const packet=json("./command");fs.unlinkSync("./command");
              const output=packet.receipt ? host.receipt(packet.input.binding,packet.receipt) : host.submit(packet.input,packet.proposal);
              fs.writeFileSync("./answer.tmp",JSON.stringify(output));fs.renameSync("./answer.tmp","./answer");
            },20);
            signal.addEventListener("abort",()=>{clearInterval(timer);journal.close();},{once:true});
          }
        });`);

      // Start installed `axon router start` on port 0
      const dbPath = path.join(consumerDir, "smoke.db");
      const spawnRouter = () => spawn(
        axonBin,
        [
          "router",
          "start",
          "--port",
          "0",
          "--db",
          dbPath,
          "--token",
          "smoke-tok",
          "--allow-worker",
          "sim-smoke-1",
          "--scoped-input-adapter", adapterPath,
        ],
        { cwd: consumerDir, stdio: ["ignore", "pipe", "pipe"] },
      );

      routerProc = spawnRouter();
      let routerOut = "";
      let routerErr = "";
      routerProc.stdout?.on("data", (d) => {
        routerOut += d.toString();
      });
      routerProc.stderr?.on("data", (d) => {
        routerErr += d.toString();
      });

      await waitUntil(
        () => routerOut.includes("router_started"),
        10000,
        50,
        `installed router_started (stderr: ${routerErr})`,
      );
      const routerStartLine = routerOut
        .split("\n")
        .find((l) => l.includes("router_started"))!;
      let { url: routerUrl } = JSON.parse(routerStartLine) as {
        url: string;
      };

      // Start installed `axon worker sim` WITHOUT tsx!
      workerProc = spawn(
        axonBin,
        [
          "worker",
          "sim",
          "--url",
          routerUrl,
          "--worker-id",
          "sim-smoke-1",
          "--token",
          "smoke-tok",
          "--delay-ms",
          "20",
        ],
        { cwd: consumerDir, stdio: ["ignore", "pipe", "pipe"] },
      );

      let workerOut = "";
      let workerErr = "";
      workerProc.stdout?.on("data", (d) => {
        workerOut += d.toString();
      });
      workerProc.stderr?.on("data", (d) => {
        workerErr += d.toString();
      });

      await waitUntil(
        () => workerOut.includes("worker_connected"),
        10000,
        50,
        `installed worker_connected (stderr: ${workerErr})`,
      );

      const sampleEventPath = path.join(
        consumerDir,
        "node_modules/axon/examples/sample-panic-event.json",
      );
      const sendOut = execFileSync(
        axonBin,
        [
          "event",
          "send",
          sampleEventPath,
          "--url",
          routerUrl,
          "--token",
          "smoke-tok",
        ],
        { cwd: consumerDir, encoding: "utf8", timeout: 20_000 },
      );
      const { taskId } = JSON.parse(sendOut) as { taskId: string };
      expect(taskId).toBeTruthy();

      await waitUntil(() => {
        const listOut = execFileSync(
          axonBin,
          ["task", "list", "--url", routerUrl, "--token", "smoke-tok"],
          { cwd: consumerDir, encoding: "utf8", timeout: 20_000 },
        );
        const parsed = JSON.parse(listOut) as {
          tasks: Array<{ taskId: string; status: string }>;
        };
        return parsed.tasks.some(
          (t) => t.taskId === taskId && t.status === "COMPLETED",
        );
      }, 10000);
      await stopProc(workerProc);
      workerProc = null;
      const capabilities = {runtime:"fixture",resources:[],supportsAppendInput:true,supportsQuery:false,
        supportsCancel:false,supportsResume:false,inputAckGranularity:"received",maxConcurrency:4};
      const api = async (route:string, body?:object) => {
        const res=await fetch(routerUrl+"/api/v1/"+route,{headers:{authorization:"Bearer smoke-tok","content-type":"application/json"},
          ...(body===undefined?{}:{method:"POST",body:JSON.stringify(body)})});
        expect(res.ok).toBe(true);return res.json();
      };
      const route="workers/sim-smoke-1", sync=(): Promise<WorkerSyncResponse> => api(route+"/sync",{capabilities});
      const worker = (body:object)=>api(route+"/messages",{messageId:crypto.randomUUID(),timestamp:new Date().toISOString(),...body});
      const admit = async (service:string) => {
        await sync();
        const {taskId}=await api("events",{source:"alertmanager",kind:"panic_alert",payload:{service,panicType:"fixture",topFrame:"report.go:8",requiredResources:[]}});
        const assign=(await sync()).pendingMessages.find((m): m is AttemptAssignMessage =>
          m.type==="attempt.assign" && m.packet.taskId===taskId)!;
        expect(assign).toBeDefined();
        const executionHandle="handle-"+service;
        await worker({type:"attempt.accept",taskId,attemptId:assign.packet.attemptId,inReplyTo:assign.messageId,accepted:true,executionHandle});
        return {taskId,attemptId:assign.packet.attemptId,workerId:"sim-smoke-1",executionHandle,inputVersion:1,title:service};
      };
      const monthly=await admit("Monthly Report"), inventory=await admit("Inventory Report");
      await worker({type:"attempt.request_input",taskId:monthly.taskId,attemptId:monthly.attemptId,requestId:"timezone",
        prompt:"Which timezone?",kind:"clarification"});
      const question=JSON.parse((await api("tasks/"+monthly.taskId)).task.pendingInputRequestJson);
      const clarification={kind:"clarification",requestId:question.requestId,requestedAt:question.requestedAt,requestMessageId:question.requestMessageId};
      write("cards",[{...monthly,clarification},inventory]);
      const base={binding:{actorId:"fixture-actor",conversationId:"fixture-chat"},expiresAt:new Date(Date.now()+90000).toISOString()};
      const command = async (input:object,proposal?:unknown,receipt?:string) => {
        const answer=path.join(consumerDir,"answer");
        write("command",{input,proposal,receipt});
        await waitUntil(()=>fs.existsSync(answer),3000);
        const result=JSON.parse(fs.readFileSync(answer,"utf8"));fs.unlinkSync(answer);
        return result;
      };
      const answer=await command({...base,intent:"clarification",messageId:"clarify",content:"Use UTC",
        quotedQuestion:{...monthly,question:clarification}});
      expect(answer).toMatchObject({status:"recorded",stage:"pending"});
      const edit=await command({...base,intent:"revision",messageId:"revise",content:"Keep zero rows"},{title:"Inventory Report"});
      expect(edit).toMatchObject({status:"recorded",stage:"pending",inputVersion:2});
      const sent=(await sync()).pendingMessages.filter(m=>m.type==="attempt.append_input");
      expect(sent.map(m=>[m.taskId,m.content])).toEqual([[monthly.taskId,"Use UTC"],[inventory.taskId,"Keep zero rows"]]);
      await worker({type:"message.ack",targetMessageId:sent[0].messageId,attemptId:monthly.attemptId,inputVersion:1,stage:"processed"});
      expect(await command({binding:base.binding},undefined,answer.receiptId)).toMatchObject({status:"recorded",stage:"processed"});
      expect((await api("tasks/"+inventory.taskId)).task.inputVersion).toBe(1);

      // An already handed-off unacknowledged input survives initialization/restart reconciliation.
      await stopProc(routerProc);
      write("hold-init",true);
      let restartedOutput="";
      routerProc=spawnRouter();
      routerProc.stdout?.on("data",data=>{restartedOutput+=data.toString();});
      await waitUntil(()=>fs.existsSync(path.join(consumerDir,"initializing")),4000);
      expect(JSON.parse(fs.readFileSync(path.join(consumerDir,"initializing"),"utf8"))).toEqual({status:"disabled"});
      expect(restartedOutput).not.toContain("router_started");
      write("initialized",true);
      await waitUntil(()=>restartedOutput.includes("router_started"),4000);
      routerUrl=JSON.parse(restartedOutput.split("\n").find(l=>l.includes("router_started"))!).url;
      const reconnect: WorkerSyncResponse = await api(route+"/sync",{capabilities:{...capabilities,supportsQuery:true}});
      expect(reconnect.pendingMessages.some(m=>m.type==="attempt.append_input")).toBe(false);
      expect(await command({binding:base.binding},undefined,edit.receiptId)).toMatchObject({stage:"sent"});
      const query=reconnect.pendingMessages.find((m): m is AttemptQueryMessage =>
        m.type==="attempt.query" && m.attemptId===inventory.attemptId)!;
      expect(query).toBeDefined();
      await worker({type:"attempt.query_response",attemptId:inventory.attemptId,queryId:query.queryId,inReplyTo:query.messageId,
        found:true,querySupported:true,state:"running",executionHandle:inventory.executionHandle,inputVersion:1});
      const resumed: WorkerSyncResponse = await api(route+"/sync",{capabilities:{...capabilities,supportsQuery:true}});
      const resent=resumed.pendingMessages.find(m=>m.type==="attempt.append_input")!;
      expect(resent).toMatchObject({messageId:sent[1].messageId,attemptId:inventory.attemptId,content:"Keep zero rows"});
      await worker({type:"message.ack",targetMessageId:resent.messageId,attemptId:inventory.attemptId,inputVersion:2,stage:"processed"});
      expect(await command({binding:base.binding},undefined,edit.receiptId)).toMatchObject({stage:"processed"});
      expect((await api("tasks/"+inventory.taskId)).task.inputVersion).toBe(2);
    } catch (error) {
      failures.push(error);
    } finally {
      await finishGroup([stopProc(workerProc), stopProc(routerProc)]).catch(error => failures.push(error));
      vi.unstubAllEnvs();
      try { fs.rmSync(tmpRoot, { recursive: true, force: true, maxRetries: 3, retryDelay: 100 }); }
      catch (error) { failures.push(error); }
    }
    if (failures.length === 1) throw failures[0];
    if (failures.length) throw new AggregateError(failures, failures.map(String).join("\n"));
  }, 120_000); // Includes production install, consumer type checks and all bounded CLI processes.
});
