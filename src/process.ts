import { spawn } from "node:child_process";
import { createInterface } from "node:readline";
import type { Turn, Reply } from "./mcp-server.js";
import { reportWorkerProgress } from "./worker-progress.js";

type PiMessage = {
  role: string;
  toolName?: string;
  isError?: boolean;
  errorMessage?: string;
  content: { type: string; text: string }[];
};

function pending(msg: PiMessage) {
  if (msg.role !== "toolResult" || !msg.toolName?.startsWith("mcp__axon__") || msg.isError) return false;
  return msg.content.some(part => {
    if (part.type !== "text") return false;
    try {
      const value = JSON.parse(part.text);
      return value?.status === "pending_gate" && typeof value.gateId === "string" && typeof value.summary === "string";
    } catch { return false; }
  });
}

// Consume Pi's native JSONL events. Pi owns all inference and tool selection.
export async function invoke(
  binary: string, args: string[], cwd: string, env: NodeJS.ProcessEnv, input: Turn,
): Promise<Reply> {
  const result: Reply = { sessionId: input.sessionId ?? "", reply: "", status: "completed" };
  if (input.signal?.aborted) return { ...result, status: "aborted" };
  const child = spawn(binary, args, { cwd, env, stdio: "pipe" });
  const exit = new Promise<number | null>((resolve, reject) => {
    child.once("error", reject);
    child.once("close", resolve);
  });
  const timeout = AbortSignal.timeout(600_000);
  const signal = input.signal ? AbortSignal.any([input.signal, timeout]) : timeout;
  const abort = () => { child.kill("SIGKILL"); };
  signal.addEventListener("abort", abort, { once: true });
  let error = "";
  child.stderr.resume();
  const lines = createInterface({ input: child.stdout, crlfDelay: Infinity });
  lines.on("line", line => {
    if (!line.trim() || result.status === "waiting_gate") return;
    try {
      const event = JSON.parse(line);
      reportWorkerProgress(input.signal);
      if (event.type === "session") result.sessionId = event.id;
      if (event.type !== "message_end") return;
      const msg: PiMessage = event.message;
      if (pending(msg)) {
        // The tool result has been emitted. Do not wait for another model response or a human.
        result.status = "waiting_gate";
        result.reply = "";
        abort();
      } else if (msg.role === "assistant") {
        if (msg.errorMessage) error = "Pi provider returned an error. Check model and credentials.";
        result.reply = msg.content.filter(part => part.type === "text").map(part => part.text).join("");
      }
    } catch { error = "Invalid Pi JSONL event"; }
  });
  child.stdin.on("error", () => {}); // Executable may exit before reading stdin.
  child.stdin.end(input.prompt);
  try {
    const code = await exit;
    if (input.signal?.aborted) return { ...result, reply: "", status: "aborted" };
    if (result.status === "waiting_gate" && result.sessionId) return result;
    if (error || code !== 0 || !result.sessionId || !result.reply.trim()) {
      return { ...result, status: "failed", reply: error || `Pi exited ${code} without a usable response` };
    }
    return result;
  } finally {
    signal.removeEventListener("abort", abort);
  }
}
