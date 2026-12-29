import { randomUUID, timingSafeEqual } from "node:crypto";
import { once } from "node:events";
import { createServer } from "node:http";
import { WebSocket, WebSocketServer } from "ws";
import { z } from "zod";
import type { Reply, Turn } from "./mcp-server.js";
import type { RuntimeAdapter } from "./types.js";

const wire = { maxPayload: 512 * 1024, perMessageDeflate: false };
const id = z.uuid();
const request = z.discriminatedUnion("type", [
  z.strictObject({ type: z.literal("turn"), id, prompt: z.string().min(1) }),
  z.strictObject({ type: z.literal("cancel"), id }),
]);
const response = z.strictObject({
  type: z.literal("result"), id, status: z.enum(["completed", "failed", "aborted"]), reply: z.string(),
});

function bearer(token: string) {
  if (!/^[\x21-\x7e]{32,256}$/.test(token)) throw new Error("Use a random 32–256 character node token");
  return "Bearer " + token;
}

function send(socket: WebSocket, frame: object) {
  const data = JSON.stringify(frame);
  if (socket.readyState !== WebSocket.OPEN || Buffer.byteLength(data) > wire.maxPayload) return false;
  socket.send(data);
  return true;
}

function heartbeat(socket: WebSocket, ms: number) {
  let alive = true;
  socket.on("pong", () => { alive = true; });
  const timer = setInterval(() => {
    if (!alive || socket.readyState !== WebSocket.OPEN) return socket.terminate();
    alive = false;
    socket.ping();
  }, ms);
  timer.unref();
  socket.once("close", () => clearInterval(timer));
}

type ServerOptions = { id: string; token: string; port?: number; heartbeatMs?: number; timeoutMs?: number };
type Result = Pick<Reply, "reply" | "status">;

// One authenticated reverse connection per runtime. A disconnected turn is never replayed.
export class WsNodeRuntime implements RuntimeAdapter {
  readonly capabilities = { mcp: false, resume: false, sandboxReadOnly: true };
  readonly id: string;
  private http = createServer((_, res) => res.writeHead(404).end());
  private server = new WebSocketServer({ noServer: true, ...wire });
  private socket?: WebSocket;
  private pending?: { id: string; finish: (value: Result) => void };
  private closed = false;
  private timeout: number;

  private constructor(options: ServerOptions) {
    this.id = options.id;
    this.timeout = options.timeoutMs ?? 600_000;
    const auth = Buffer.from(bearer(options.token));
    this.http.on("upgrade", (req, raw, head) => {
      const value = Buffer.from(req.headers.authorization ?? "");
      if (this.closed || req.url !== "/node" || req.headers.origin !== undefined ||
          value.length !== auth.length || !timingSafeEqual(value, auth)) {
        raw.end("HTTP/1.1 403 Forbidden\r\nConnection: close\r\n\r\n");
        return;
      }
      if (this.socket) return raw.destroy();
      this.server.handleUpgrade(req, raw, head, socket => {
        this.socket = socket;
        heartbeat(socket, options.heartbeatMs ?? 15_000);
        socket.on("error", () => socket.terminate());
        socket.on("message", (data, binary) => {
          try {
            const result = response.parse(JSON.parse(data.toString()));
            if (binary) return socket.terminate();
            if (this.pending?.id === result.id) this.pending.finish(result);
          } catch { socket.terminate(); }
        });
        socket.once("close", () => {
          this.socket = undefined;
          this.pending?.finish({ status: "failed", reply: "Node disconnected. Check the remote turn." });
        });
        this.server.emit("connection", socket, req);
      });
    });
  }

  static async listen(options: ServerOptions) {
    const node = new WsNodeRuntime(options);
    node.http.listen(options.port ?? 0, "127.0.0.1");
    await once(node.http, "listening");
    return node;
  }

  get url() {
    const address = this.http.address();
    if (!address || typeof address === "string") throw new Error("Node listener unavailable");
    return "ws://127.0.0.1:" + address.port + "/node";
  }

  get connected() { return this.socket?.readyState === WebSocket.OPEN; }

  async waitForNode(timeoutMs = 10_000) {
    if (!this.connected) await once(this.server, "connection", { signal: AbortSignal.timeout(timeoutMs) });
  }

  async runTurn(input: Turn): Promise<Reply> {
    const socket = this.socket;
    const id = randomUUID();
    if (input.signal?.aborted) return { status: "aborted", reply: "", sessionId: id };
    if (!socket || !this.connected || this.pending || input.role !== "worker" || input.mcpEndpoint) {
      return { status: "failed", reply: "Requires an available worker node without MCP", sessionId: id };
    }
    return new Promise(resolve => {
      const signal = AbortSignal.any([AbortSignal.timeout(this.timeout), ...(input.signal ? [input.signal] : [])]);
      const finish = ({ status, reply }: Result) => {
        if (this.pending?.id !== id) return;
        this.pending = undefined;
        signal.removeEventListener("abort", cancel);
        resolve({ status, reply, sessionId: id });
      };
      const cancel = () => {
        send(socket, { type: "cancel", id });
        finish({ status: "aborted", reply: "" });
      };
      this.pending = { id, finish };
      signal.addEventListener("abort", cancel, { once: true });
      if (!send(socket, { type: "turn", id, prompt: input.prompt })) {
        finish({ status: "failed", reply: "Cannot send node turn" });
      }
    });
  }

  async close() {
    this.closed = true;
    this.socket?.terminate();
    this.server.close();
    await new Promise<void>(resolve => this.http.close(() => resolve()));
  }
}

type NodeOptions = {
  url: string; token: string; runtime: RuntimeAdapter; cwd: string;
  heartbeatMs?: number; reconnectMs?: number;
};

// The operator fixes the runtime and working directory here. No remote flags, sessions, or tools.
export function connectWsNode(options: NodeOptions) {
  const { runtime, cwd } = options;
  if (!runtime.capabilities.sandboxReadOnly || runtime.status) throw new Error("Use a native read-only local runtime");
  const url = new URL(options.url);
  const local = url.protocol === "ws:" && ["127.0.0.1", "[::1]"].includes(url.hostname);
  if ((!local && url.protocol !== "wss:") || url.username || url.password || url.search || url.hash) {
    throw new Error("Use wss or a loopback ws URL without credentials or query parameters");
  }
  const headers = { Authorization: bearer(options.token) };
  let socket: WebSocket, timer: NodeJS.Timeout | undefined, closed = false;
  let active: { id: string; abort: AbortController } | undefined;
  const base = options.reconnectMs ?? 500;
  let delay = base;

  async function receive(peer: WebSocket, msg: z.infer<typeof request>) {
    if (msg.type === "cancel") {
      if (active?.id === msg.id) active.abort.abort();
      return;
    }
    const fail = { type: "result", id: msg.id, status: "failed", reply: "Node turn unavailable" };
    if (active) return send(peer, fail);
    const abort = new AbortController();
    active = { id: msg.id, abort };
    try {
      const result = await runtime.runTurn({ role: "worker", readOnly: true, cwd, prompt: msg.prompt, signal: abort.signal });
      if (abort.signal.aborted) return;
      if (result.status !== "completed" || !send(peer, { ...fail, status: result.status, reply: result.reply })) {
        send(peer, fail);
      }
    } catch { send(peer, fail); }
    finally { active = undefined; }
  }

  function connect() {
    const peer = socket = new WebSocket(url, { headers, ...wire, handshakeTimeout: 10_000, followRedirects: false });
    peer.on("error", () => peer.terminate());
    peer.on("open", () => {
      delay = base;
      heartbeat(peer, options.heartbeatMs ?? 15_000);
    });
    peer.on("message", (data, binary) => {
      try {
        if (binary) return peer.terminate();
        void receive(peer, request.parse(JSON.parse(data.toString())));
      } catch { peer.terminate(); }
    });
    peer.once("close", () => {
      active?.abort.abort();
      if (!closed) {
        timer = setTimeout(connect, delay);
        delay = Math.min(delay * 2, 30_000);
      }
    });
  }
  connect();
  return { close() {
    closed = true;
    clearTimeout(timer);
    active?.abort.abort();
    socket.terminate();
  } };
}
