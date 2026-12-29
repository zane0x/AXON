import test from "node:test";
import { execFileSync } from "node:child_process";
import assert from "node:assert/strict";
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync, readdirSync } from "node:fs";
import { resolve } from "node:path";
import { PiRuntime, CodexRuntime } from "axon";

for (const Runtime of [CodexRuntime, PiRuntime]) {
  test(Runtime.name + " invokes the native restrictions, scoped MCP and session flags", async t => {
    mkdirSync(".axon", { recursive: true });
    const dir = mkdtempSync(resolve(".axon", "runtime-"));
    t.after(() => rmSync(dir, { recursive: true }));
    const bin = resolve(dir, "cli.mjs");
    writeFileSync(bin, `#!/usr/bin/env node
import { readFileSync, writeFileSync } from "node:fs";
const argv = process.argv.slice(2);
const pi = argv.includes("--agent-dir");
const config = pi ? readFileSync(argv[argv.indexOf("--agent-dir")+1]+"/mcp.json","utf8") : "";
const stdin = readFileSync(0,"utf8");
writeFileSync("launch", JSON.stringify({argv,stdin,config}));
const emit = obj => console.log(JSON.stringify(obj));
if (pi) {
  emit({type:"session",id:"xyz"});
  emit({type:"message_end",message:{role:"assistant",content:[{type:"text",text:"你好"}]}});
} else {
  emit({type:"thread.started",thread_id:"xyz"});
  emit({type:"item.completed",item:{type:"agent_message",text:"你好"}});
}
`, { mode: 0o700 });
    const runtime = new Runtime(dir, "model", bin);
    for (const role of ["manager", "verifier", "worker"]) {
      const input = {
        role, prompt: " test ' $HOME\nplain ", threadId: "test",
        sessionId: role === "manager" ? "prior" : undefined,
        mcp: { url: "http://127.0.0.1:1234/mcp", token: "test-token" },
        signal: new AbortController().signal,
      };
      assert.deepEqual(await runtime.runTurn(input), { text: "你好", sessionId: "xyz" });
      const { argv, stdin, config } = JSON.parse(readFileSync(resolve(dir, "launch")));
      assert.equal(stdin, input.prompt);
      assert.equal(argv.includes("prior"), role === "manager");
      assert.ok(!argv.join(" ").includes(input.mcp.token));
      if (Runtime === CodexRuntime) {
        assert.equal(argv[argv.indexOf("--sandbox") + 1], "read-only");
        assert.ok(argv.includes("features.shell_tool=false"));
        assert.ok(argv.includes("--ignore-user-config"));
        assert.ok(argv.includes("mcp_servers.axon.required=true"));
      } else {
        if (role === "manager") {
          await assert.rejects(runtime.runTurn({ ...input, mcp: { ...input.mcp, discovered: false } }),
            /did not discover AXON tools/);
        }
        assert.ok(argv.includes("--no-builtin-tools"));
        assert.ok(argv.includes("--no-extensions"));
        assert.equal(argv[argv.indexOf("--extension") + 1], "builtin:mcp");
        assert.equal(argv[argv.indexOf("--tools") + 1], "mcp__axon__*");
        assert.equal(JSON.parse(config).mcpServers.axon.url, input.mcp.url);
        assert.ok(!readdirSync(dir).some(name => name.startsWith("pi-")));
      }
    }
  });
}

test("source and test budgets are release constraints", () => {
  function count(dir, max = Infinity) {
    return readdirSync(dir, { recursive: true }).filter(f => /\.[cm]?[jt]s$/.test(f))
      .reduce((n, f) => {
        const lines = readFileSync(resolve(dir, f), "utf8").trimEnd().split("\n").length;
        assert.ok(lines <= max, f);
        return n + lines;
      }, 0);
  }
  const core = count("src", 500);
  assert.ok(core <= 3500);
  assert.ok(count("test") <= core);
});


test("SDK can be imported from stdin without starting the interactive CLI", () => {
  const output = execFileSync(process.execPath, ["--input-type=module", "-"], {
    input: 'import { Store } from "axon"; console.log(Store.name);', encoding: "utf8",
  });
  assert.equal(output, "Store\n");
});
