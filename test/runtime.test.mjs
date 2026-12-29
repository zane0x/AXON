import test from "node:test";
import assert from "node:assert/strict";
import { execFileSync, spawnSync } from "node:child_process";
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync, readdirSync, copyFileSync } from "node:fs";
import { resolve } from "node:path";
import { PiRuntime, Harness, Store } from "axon";
import { withMcp } from "../dist/mcp-server.js";

function folder(t) {
  mkdirSync(".axon", { recursive: true });
  const dir = mkdtempSync(resolve(".axon", "runtime-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  return dir;
}

// Exercise Pi's process protocol against the actual AXON MCP server, without a provider key.
function wrapper(dir) {
  const path = resolve(dir, "wrapper.mjs");
  writeFileSync(path, `
import { readFileSync, writeFileSync } from "node:fs";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
const argv = process.argv.slice(2);
const config = argv[argv.indexOf("--agent-dir")+1]+"/mcp.json";
const stdin = readFileSync(0,"utf8");
writeFileSync("launch", JSON.stringify({argv,stdin,flag:process.env.AXON_FLAG,github:!!process.env.GITHUB_TOKEN}));
const emit = obj => console.log(JSON.stringify(obj));
const id = argv.includes("--session") ? argv[argv.indexOf("--session")+1] :
  argv.includes("--session-id") ? argv[argv.indexOf("--session-id")+1] : "ephemeral";
emit({type:"session",id});
if (!argv.includes("--no-mcp")) {
  const { mcpServers } = JSON.parse(readFileSync(config));
  if (Object.keys(mcpServers).join() !== "axon") throw Error("unexpected extra server");
  const client = new Client({name:"wrapper",version:"1"});
  await client.connect(new StreamableHTTPClientTransport(new URL(mcpServers.axon.url)));
  await client.listTools();
  if (stdin.includes("request approval")) {
    const res = await client.callTool({name:"remember",arguments:{markdown:"Chinese"}});
    emit({type:"message_end",message:{role:"toolResult",toolName:"mcp__axon__remember",content:res.content}});
    await new Promise(resolve => setTimeout(resolve, 30000));
  }
  await client.close();
}
emit({type:"message_end",message:{role:"assistant",content:[{type:"text",text:"你好"}]}});
`);
  return new PiRuntime({ binary: process.execPath, args: [path, "--wrapper-flag"], model: "local",
    env: { AXON_FLAG: "ok", PI_CODING_AGENT_DIR: dir, GITHUB_TOKEN: "must-not-leak" } });
}

test("Pi isolates tools by role, restores a session with no MCP, and passes wrapper config", async t => {
  const dir = folder(t);
  const pi = wrapper(dir);
  const store = new Store(dir);
  t.after(() => store.close());
  writeFileSync(resolve(dir, "mcp.json"), JSON.stringify({ mcpServers: { unrelated: {} } }));
  const { gates } = new Harness(store, pi, [], assert.fail);
  const launch = () => JSON.parse(readFileSync(resolve(dir, "launch")));
  const base = { cwd: dir, readOnly: true, prompt: " test ' $HOME\nplain ", signal: new AbortController().signal };
  let sessionId;
  for (const role of ["manager", "verifier", "worker"]) {
    const scope = { role, ctx: { threadId: "A", userId: "local" }, signal: base.signal, evidence: [] };
    const result = await withMcp(gates, scope, mcpEndpoint => pi.runTurn({ ...base, role, mcpEndpoint }));
    assert.equal(result.reply, "你好");
    assert.equal(result.status, "completed");
    if (role === "manager") sessionId = result.sessionId;
    const { argv, stdin, flag, github } = launch();
    assert.equal(stdin, base.prompt);
    assert.equal(flag, "ok");
    assert.equal(github, false);
    assert.ok(argv.includes("--wrapper-flag"));
    assert.ok(argv.includes("--no-builtin-tools"));
    assert.ok(argv.includes("--no-extensions"));
    assert.equal(argv[argv.indexOf("--extension") + 1], "builtin:mcp");
    assert.equal(argv[argv.indexOf("--tools") + 1], role === "verifier" ?
      "mcp__axon__verbatim" : "mcp__axon__remember,mcp__axon__update_brief,mcp__axon__verbatim");
    assert.ok(!readdirSync(dir).some(name => name.startsWith("pi-")));
  }
  const resumed = await pi.runTurn({ ...base, role: "manager", sessionId });
  assert.equal(resumed.sessionId, sessionId);
  const { argv } = launch();
  assert.equal(argv[argv.indexOf("--session") + 1], sessionId);
  assert.ok(argv.includes("--no-tools") && argv.includes("--no-mcp") && !argv.includes("--extension"));
});

test("a pending gate ends a long-running Pi turn and preserves the session header", { timeout: 5000 }, async t => {
  const dir = folder(t);
  const store = new Store(dir);
  t.after(() => store.close());
  store.enqueue("user", { threadId: "A", userId: "alice", text: "request approval", dedupKey: "1" }, "L2_INTERRUPT");
  const harness = new Harness(store, wrapper(dir), [], () => {});
  const result = await harness.handle([store.next("A")], AbortSignal.timeout(3500));
  assert.equal(result.status, "waiting_gate");
  assert.ok(result.sessionId);
  assert.equal(result.reply, "");
  assert.equal(store.pending("A")[0].userId, "alice");
  assert.equal(harness.memory.read("A", "MEMORY.md"), "");
});

test("the standalone budget exits 1 for every limit and accepts exact boundaries", t => {
  const dir = folder(t);
  for (const name of ["scripts", "src/nested", "test"]) mkdirSync(resolve(dir, name), { recursive: true });
  const file = resolve(dir, "scripts/check-budget.mjs");
  copyFileSync("scripts/check-budget.mjs", file);
  const run = () => spawnSync(process.execPath, [file]).status;
  const lines = (name, n) => writeFileSync(resolve(dir, name), "x\r\n".repeat(n));
  lines("src/nested/a.ts", 501);
  assert.equal(run(), 1);
  lines("src/nested/a.ts", 500);
  for (let i = 1; i <= 9; i++) lines("src/" + i + ".ts", 500);
  lines("test/suite.mjs", 5000);
  assert.equal(run(), 0);
  lines("test/suite.mjs", 5001);
  assert.equal(run(), 1);
  writeFileSync(resolve(dir, "src/extra.ts"), "no final newline");
  assert.equal(run(), 1);
});

test("SDK can be imported from stdin without starting the interactive CLI", () => {
  const output = execFileSync(process.execPath, ["--input-type=module", "-"], {
    input: 'import { Store } from "axon"; console.log(Store.name);', encoding: "utf8",
  });
  assert.equal(output, "Store\n");
});
