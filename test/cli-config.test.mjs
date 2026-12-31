import assert from "node:assert/strict";
import { spawn, spawnSync } from "node:child_process";
import { once } from "node:events";
import { mkdtempSync, readFileSync, readdirSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import test from "node:test";

// Substitute only the executables. The CLI, manager's MCP connection, jobs and file review are real.
const codex = String.raw`
import assert from "node:assert/strict";
import { readFileSync, writeFileSync } from "node:fs";
const [role, ...args] = process.argv.slice(2);
const prompt = readFileSync(0, "utf8");
const previous = args.includes("resume") && args[args.indexOf("resume") + 1];
const locked = role !== "coder";
assert.equal(args[args.indexOf("--sandbox")+1], locked ? "read-only" : "workspace-write");
assert.equal(args.includes("shell_tool"), locked);
if (role === "coder" && previous && previous !== "coder-thread") {
  console.error("no rollout found for thread id " + previous);
  process.exit(1);
}
const emit = event => console.log(JSON.stringify(event));
emit({ type: "thread.started", thread_id: role + "-thread" });
let text;
if (role === "coder") {
  const data = previous ? readFileSync("result.txt", "utf8") + " revised" : "native file";
  writeFileSync("result.txt", data);
  text = "Ready for review";
} else if (role === "verifier") {
  assert.match(prompt, /independent read-only verifier/);
  assert.match(prompt, /native file/);
  text = prompt.includes("native file revised") ? "Revision checked" : "Creation checked";
} else if (prompt.includes("Worker delivery\n")) {
  const delivery = JSON.parse(prompt.split("Worker delivery\n").at(-1));
  text = delivery.status === "reviewed" ? delivery.verification : delivery.worker || delivery.status;
} else {
  const { mcp } = await import("${new URL("./mcp-client.mjs", import.meta.url).href}");
  const url = args.find(arg => arg.startsWith("mcp_servers.axon.url="));
  const jobs = JSON.parse(prompt.split("\nAssignments\n").at(-1).split("\n")[0]);
  if (jobs.length) assert.equal(previous, "manager-thread");
  await mcp({ mcpEndpoint: JSON.parse(url.slice(url.indexOf("=")+1)) }, async call => {
    for (const runtimeId of prompt.split("\n").at(-1).split(" ")) {
      const jobId = jobs.find(job => job.runtimeId === runtimeId)?.jobId;
      const task = jobId ? "Revise the result" : "Create a result";
      const receipt = JSON.parse(await call("delegate", { runtimeId, jobId, task }));
      assert.equal(receipt.runtimeId, runtimeId);
    }
  });
  text = "Delegated";
}
emit({ type: "item.completed", item: { type: "agent_message", text } });
emit({ type: "turn.completed" });
`;

function fixture(t) {
  const root = mkdtempSync(join(tmpdir(), "axon-cli-"));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  const stub = join(root, "codex.mjs");
  writeFileSync(stub, codex);
  const file = join(root, "roles.json");
  const settings = role => ({ runtime: "codex", binary: process.execPath, args: [stub, role] });
  const coder = { ...settings("coder"), id: "coder", mode: "workspace-write",
    workspaceRoot: join(root, "coder"), reviewFile: "result.txt" };
  const agy = { runtime: "agy", binary: process.execPath, args: [resolve("test/fixtures/agy.mjs")],
    mode: "workspace-write", workspaceRoot: join(root, "agy"), verify: "preflight" };
  const config = { manager: settings("manager"), verifier: settings("verifier"), workers: [coder, agy] };
  function run(input, overrides = {}) {
    writeFileSync(file, JSON.stringify({ ...config, ...overrides }));
    const result = spawnSync(process.execPath, [resolve("dist/cli.js"), "--config", file], {
      cwd: root, input, encoding: "utf8", timeout: 20000,
      env: { PATH: process.env.PATH, HOME: root, CODEX_HOME: root, AXON_HOME: join(root, "state"),
        AXON_PI_BINARY: join(root, "unavailable-pi") },
    });
    assert.ifError(result.error);
    return result;
  }
  return { run, coder, agy, root, config, file };
}

test("public CLI routes both workers, reviews real output and resumes each job after restart", t => {
  const { run, coder, agy } = fixture(t);
  for (const expected of [/Creation checked/, /Revision checked/]) {
    const result = run("coder agy\n");
    assert.equal(result.status, 0, result.stderr);
    assert.match(result.stdout, expected);
    assert.match(result.stdout, /自然语言回复/);
  }
  function workspace({ workspaceRoot }) {
    const ids = readdirSync(workspaceRoot);
    assert.equal(ids.length, 1);
    return join(workspaceRoot, ids[0]);
  }
  assert.equal(readFileSync(join(workspace(coder), "result.txt"), "utf8"), "native file revised");
  const log = readFileSync(join(workspace(agy), "calls"), "utf8").trim().split("\n").map(line => JSON.parse(line));
  const sessions = log.filter(item => ["session/new", "session/resume"].includes(item.method));
  assert.deepEqual(sessions.map(item => item.method), ["session/new", "session/resume"]);
  assert.equal(sessions[1].params.sessionId, "agy-session");
  assert.notEqual(sessions[0].params.mcpServers[0].url, sessions[1].params.mcpServers[0].url);
});

test("public CLI refuses invalid role assignments and missing workspace isolation at startup", t => {
  const { run, coder, agy, root } = fixture(t);
  for (const overrides of [
    { manager: { runtime: "agy" } }, { verifier: { runtime: "agy" } },
    { workers: [{ ...agy, mode: "read-only" }] }, { workers: [{ ...agy, workspaceRoot: undefined }] },
    { workers: [{ ...agy, sandbox: "auto" }] }, { workers: [{ ...coder, profiles: { low: { effort: "max" } } }] },
    { workers: [{ ...agy, workspaceRoot: join(root, "state", "default") }] },
    { workers: [{ ...coder, workspaceRoot: undefined, reviewFile: undefined }] },
    { workers: [{ ...coder, reviewFile: "../escape" }] },
    { workers: [coder, { ...agy, id: "coder" }] }, { workers: [{ runtime: "unknown" }] },
  ]) {
    const result = run("", overrides);
    assert.notEqual(result.status, 0, JSON.stringify(overrides));
    assert.doesNotMatch(result.stderr, /unavailable-pi/);
  }
});

test("configured AGY resumes with the same sandbox and refuses policy changes", t => {
  const { run, agy, config } = fixture(t);
  const profiles = { high: { model: "pro", effort: "xhigh" } };
  const manager = { ...config.manager, effort: "high", profiles };
  const worker = { ...agy, model: "flash", effort: "high", profiles, sandbox: "workspace-write" };
  for (let i = 0; i < 2; i++) {
    const result = run("agy\n", { manager, workers: [worker] });
    assert.equal(result.status, 0, result.stderr);
  }
  const file = join(agy.workspaceRoot, readdirSync(agy.workspaceRoot)[0], "calls");
  const log = readFileSync(file, "utf8").trim().split("\n").map(line => JSON.parse(line));
  assert.deepEqual(log.filter(c => c.method === "session/set_config_option").map(c => c.params.value),
    ["pro", "xhigh", "pro", "xhigh"]);
  assert.equal(log.filter(c => c.method === "session/set_mode" && c.params.modeId === "auto").length, 2);
  const changed = run("agy\n", { manager, workers: [{ ...worker, sandbox: "danger-full-access" }] });
  assert.notEqual(changed.status, 0);
  assert.match(changed.stderr, /Worker configuration changed/);
  assert.equal(readFileSync(file, "utf8").trim().split("\n").length, log.length);
});

test("an unavailable configured worker fails without running a substitute", t => {
  const { run, agy, coder, root } = fixture(t);
  const result = run("agy\n", { workers: [coder, { ...agy, binary: join(root, "missing-agy") }] });
  assert.notEqual(result.status, 0);
  assert.match(result.stderr, /ENOENT|missing-agy/);
  assert.doesNotMatch(result.stderr, /unavailable-pi/);
  assert.match(result.stdout, /failed/);
});

test("only explicit, live CLI consent grants AGY permission once", { timeout: 30000 }, async t => {
  const { root, config, file } = fixture(t);
  for (const action of ["allow-once", "deny", "eof"]) {
    const agy = { ...config.workers[1], workspaceRoot: join(root, "work-" + action) };
    writeFileSync(file, JSON.stringify({ ...config, workers: [agy] }));
    const child = spawn(process.execPath, [resolve("dist/cli.js"), "--config", file], {
      cwd: root, signal: t.signal, env: { PATH: process.env.PATH, HOME: root,
        AXON_HOME: join(root, action), AGY_FIXTURE: "permission" },
    });
    let stdout = "", stderr = "", sent = false;
    child.stdout.on("data", data => { stdout += data; });
    child.stderr.on("data", data => {
      stderr += data;
      const id = stderr.match(/\/allow-once ([a-f0-9-]{36})/)?.[1];
      if (id && !sent && action !== "eof") {
        sent = true;
        child.stdin.end("/" + action + " " + id + "\n");
      }
    });
    child.stdin.write("agy\n");
    if (action === "eof") child.stdin.end();
    const [code] = await once(child, "close");
    assert.equal(code, action === "allow-once" ? 0 : 1, stderr);
    assert.match(stdout, action === "allow-once" ? /自然语言回复/ : /failed/);
    assert.equal(sent, action !== "eof");
  }
});

test("SDK hosts can add a third-party worker alongside a configured manager", t => {
  const { root, config } = fixture(t);
  const script = `
    import { cli } from "axon";
    const adapter = { id: "extra", capabilities: { mcp: false, resume: false, sandboxReadOnly: false },
      async runTurn() { return { sessionId: "custom", status: "completed", reply: "Third-party result" }; } };
    await cli("default", [], undefined, { config: ${JSON.stringify(config)}, workers: [{adapter, options:{verify:"none"}}] });
  `;
  const result = spawnSync(process.execPath, ["--input-type=module", "-e", script], { encoding: "utf8",
    input: "extra\n", timeout: 16000, env: { PATH: process.env.PATH, HOME: root, AXON_HOME: join(root, "state") } });
  assert.equal(result.status, 0, result.stderr);
  assert.match(result.stdout, /Third-party result/);
});

test("strict CLI review cannot substitute a missing file or follow a workspace symlink", t => {
  const { run, coder, root } = fixture(t);
  const workers = [{ ...coder, reviewFile: "absent.txt" }];
  const first = run("coder\n", { workers });
  assert.equal(first.status, 0, first.stderr);
  assert.match(first.stdout, /unverified/);
  const path = join(coder.workspaceRoot, readdirSync(coder.workspaceRoot)[0]);
  symlinkSync(join(root, "roles.json"), join(path, "absent.txt"));
  const second = run("coder\n", { workers });
  assert.equal(second.status, 0, second.stderr);
  assert.match(second.stdout, /unverified/);
});
