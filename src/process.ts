import { spawn } from "node:child_process";
import { createInterface } from "node:readline";
import type { Reply, Turn } from "./types.js";

// Parse the runtime's event stream only. The runtime owns tool calls and all model turns.
export async function invoke(
  bin: string, args: string[], cwd: string, turn: Turn,
  parse: (event: Record<string, unknown>, result: Reply) => void,
) {
  turn.signal.throwIfAborted();
  const env = { ...process.env, AXON_MCP_TOKEN: turn.mcp.token };
  for (const key of ["GH_TOKEN", "GITHUB_TOKEN", "GH_ENTERPRISE_TOKEN", "GITHUB_ENTERPRISE_TOKEN"]) {
    Reflect.deleteProperty(env, key);
  }
  const child = spawn(bin, args, { cwd, env, stdio: "pipe" });
  let stderr = "";
  child.stderr.setEncoding("utf8").on("data", chunk => { stderr = (stderr + chunk).slice(-2000); });
  const exit = new Promise<number | null>((resolve, reject) => {
    child.once("error", reject);
    child.once("close", resolve);
  });
  const abort = () => { child.kill("SIGKILL"); };
  const signal = AbortSignal.any([turn.signal, AbortSignal.timeout(600_000)]);
  signal.addEventListener("abort", abort, { once: true });
  const result: Reply = { text: "" };
  const lines = createInterface({ input: child.stdout, crlfDelay: Infinity });
  let error: unknown;
  lines.on("line", line => {
    if (!line.trim()) return;
    try { parse(JSON.parse(line), result); } catch (cause) { error = cause; }
  });
  child.stdin.on("error", () => {}); // EPIPE if the executable rejects its arguments.
  child.stdin.end(turn.prompt);
  try {
    const code = await exit;
    signal.throwIfAborted();
    if (error) throw error;
    if (code !== 0 || !result.text.trim()) {
      throw new Error(`${bin} exited ${code} without a usable response: ${stderr.replaceAll(turn.mcp.token, "[redacted]")}`);
    }
    return result;
  } finally {
    signal.removeEventListener("abort", abort);
  }
}
