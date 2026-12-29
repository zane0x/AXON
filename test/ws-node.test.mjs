import assert from "node:assert/strict";
import { once } from "node:events";
import { randomBytes, randomUUID } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import test from "node:test";
import { WebSocket, WebSocketServer } from "ws";
import { WsNodeRuntime, connectWsNode } from "axon";

const token = randomBytes(32).toString("hex");
const options = { id: "desk", token, heartbeatMs: 150 };
const request = { role: "worker", readOnly: false, prompt: "  只读取当前结果。\n" };
const done = reply => ({ sessionId: "local-private-session", reply, status: "completed" });
const adapter = runTurn => ({
  id: "local-cli", capabilities: { mcp: true, resume: true, sandboxReadOnly: true }, runTurn,
});
const client = (url, runTurn) => connectWsNode({
  url, token, cwd: "/node/local", runtime: adapter(runTurn), heartbeatMs: 150, reconnectMs: 50,
});
const close = ws => ws.readyState === WebSocket.CLOSED ? Promise.resolve() : once(ws, "close");

test("node authentication precedes upgrade and local policy rejects unsafe transports and runtimes", async t => {
  await assert.rejects(WsNodeRuntime.listen({ ...options, token: "short" }), /token/);
  const server = await WsNodeRuntime.listen(options);
  t.after(() => server.close());
  for (const headers of [{}, { Authorization: "Bearer " + "x".repeat(64) },
    { Authorization: "Bearer " + token, Origin: "https://example.org" }]) {
    const socket = new WebSocket(server.url, { headers });
    const [error] = await once(socket, "error");
    assert.match(error.message, /403/);
    assert.equal(server.connected, false);
  }
  assert.throws(() => client("ws://node.example.org/node", () => {}), /wss/);
  assert.throws(() => client(server.url + "?token=value", () => {}), /credentials/);
  assert.throws(() => connectWsNode({ url: server.url, token, runtime: {
    capabilities: { sandboxReadOnly: false } } }), /native/);
  await assert.rejects(server.waitForNode(30), /abort/i);
  assert.equal((await server.runTurn(request)).status, "failed");
});

test("real WS loopback delivers only text to a fixed read-only runtime, supports abort and stays alive", async t => {
  const server = await WsNodeRuntime.listen(options);
  const calls = [];
  const ready = Promise.withResolvers(), stopped = Promise.withResolvers();
  const node = client(server.url, async input => {
    calls.push(input);
    if (input.prompt === "long") {
      ready.resolve();
      await once(input.signal, "abort");
      stopped.resolve();
    }
    return { ...done(input.prompt), artifacts: [{ label: "private", uri: "file:///node/file" }] };
  });
  t.after(async () => { node.close(); await server.close(); });
  await server.waitForNode();
  assert.equal((await server.runTurn({ ...request, role: "manager" })).status, "failed");
  assert.equal((await server.runTurn({ ...request, mcpEndpoint: "http://localhost/" })).status, "failed");
  const result = await server.runTurn({ ...request, sessionId: "foreign", cwd: "/other",
    systemPrompt: "remote", skills: ["foreign"] });
  assert.equal(result.status, "completed");
  assert.notEqual(result.sessionId, "local-private-session");
  assert.equal(result.reply, request.prompt);
  assert.equal(result.artifacts, undefined);
  assert.deepEqual(calls[0], { ...request, readOnly: true, cwd: "/node/local", signal: calls[0].signal });
  const abort = new AbortController();
  const task = server.runTurn({ ...request, prompt: "long", signal: abort.signal });
  await ready.promise;
  assert.equal((await server.runTurn(request)).status, "failed");
  abort.abort();
  assert.equal((await task).status, "aborted");
  await stopped.promise;
  await delay(480);
  assert.equal((await server.runTurn(request)).status, "completed");
  assert.equal(calls.length, 3);
  assert.equal((await server.runTurn({ ...request, prompt: "x".repeat(530000) })).status, "failed");
});

test("loss of the center aborts a live turn, reconnects on the same endpoint and never replays", async t => {
  const server = await WsNodeRuntime.listen(options);
  const port = Number(new URL(server.url).port);
  const entered = Promise.withResolvers(), aborted = Promise.withResolvers();
  const prompts = [];
  const node = client(server.url, async input => {
    prompts.push(input.prompt);
    if (prompts.length === 1) {
      entered.resolve();
      await once(input.signal, "abort");
      aborted.resolve();
    }
    return done("ok");
  });
  t.after(() => node.close());
  await server.waitForNode();
  const first = server.runTurn(request);
  await entered.promise;
  await server.close();
  assert.equal((await first).status, "failed");
  await aborted.promise;
  const back = await WsNodeRuntime.listen({ ...options, port });
  t.after(() => back.close());
  await back.waitForNode();
  assert.equal((await back.runTurn({ ...request, prompt: "next" })).reply, "ok");
  assert.deepEqual(prompts, [request.prompt, "next"]);
});

test("heartbeat drops unresponsive peers and a mismatched reply cannot complete the active turn", async t => {
  const server = await WsNodeRuntime.listen(options);
  t.after(() => server.close());
  const socket = new WebSocket(server.url, { headers: { Authorization: "Bearer " + token }, autoPong: false });
  await once(socket, "open");
  const task = server.runTurn(request);
  socket.send(JSON.stringify({ type: "result", id: randomUUID(), reply: "incorrect", status: "completed" }));
  await close(socket);
  assert.equal((await task).status, "failed");
});

test("even an authenticated center cannot supply a command or working directory", async t => {
  const upstream = new WebSocketServer({ host: "127.0.0.1", port: 0 });
  await once(upstream, "listening");
  let calls = 0;
  const node = client("ws://127.0.0.1:" + upstream.address().port + "/node", async () => { calls++; return done("no"); });
  t.after(() => { node.close(); upstream.close(); });
  const [socket] = await once(upstream, "connection");
  socket.send(JSON.stringify({ type: "turn", id: randomUUID(), prompt: "hello", command: "unknown", cwd: "/tmp" }));
  await close(socket);
  assert.equal(calls, 0);
});
