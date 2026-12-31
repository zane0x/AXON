import { randomUUID } from "node:crypto";
import { createInterface, type Interface } from "node:readline";
import { stripVTControlCharacters } from "node:util";
import type { AgyPermission } from "./agy-runtime.js";
import type { Gate } from "./store.js";
import type { ChannelPlugin, InboundMessage, NoticeLevel } from "./types.js";

function safe(text: string) {
  return stripVTControlCharacters(text).replace(/[\u0000-\u0009\u000b-\u001f\u007f-\u009f\u202a-\u202e\u2066-\u2069]/gu,
    c => "\\u" + c.charCodeAt(0).toString(16).padStart(4, "0"));
}

export class CliChannel implements ChannelPlugin {
  readonly id = "cli";
  private input?: Interface;
  private closed!: () => void;
  readonly finished = new Promise<void>(done => { this.closed = done; });
  private decisions: Promise<void> = Promise.resolve();
  private permissions = new Map<string, (allow: boolean) => void>();

  constructor(
    readonly thread: string,
    private decide: (id: string, approve: boolean) => Promise<void>,
    private list: () => Gate[],
    private report: (error: unknown) => void,
  ) {}

  show(gate: Gate) {
    console.error(`[AXON confirmation] ${safe(gate.name)} ${safe(JSON.stringify(gate.summary))}`);
    console.error(safe(gate.args));
    console.error(`/approve ${gate.id}   /reject ${gate.id}`);
  }

  // Native permission requests belong to a live ACP call, never a durable AXON tool proposal.
  async authorize({ options, toolCall, cwd, signal }: AgyPermission) {
    const once = options.filter(o => o.kind === "allow_once");
    if (!this.input || signal.aborted || once.length !== 1) return;
    const id = randomUUID();
    console.error("[AGY permission] " + safe(JSON.stringify({ cwd, toolCall, option: once[0].name })));
    console.error(`/allow-once ${id}   /deny ${id}`);
    return new Promise<string | undefined>(done => {
      const deny = () => decide(false);
      const decide = (allow: boolean) => {
        signal.removeEventListener("abort", deny);
        this.permissions.delete(id);
        done(allow ? once[0].optionId : undefined);
      };
      this.permissions.set(id, decide);
      signal.addEventListener("abort", deny, { once: true });
    });
  }

  async start(emit: (message: InboundMessage) => Promise<void>) {
    const input = this.input = createInterface({ input: process.stdin, output: process.stdout });
    const pending = () => this.list().forEach(gate => this.show(gate));
    pending();
    input.on("line", text => {
      if (!text.trim()) return;
      if (text === "/exit") return input.close();
      if (text === "/pending") return pending();
      const native = /^\/(allow-once|deny) ([a-f0-9-]{36})$/.exec(text);
      if (native) return this.permissions.get(native[2])?.(native[1] === "allow-once");
      const decision = /^\/(approve|reject) ([a-f0-9-]{36})$/.exec(text);
      if (decision) {
        this.decisions = this.decisions.then(() => this.decide(decision[2], decision[1] === "approve"))
          .catch(this.report);
      } else {
        void emit({ id: randomUUID(), channelId: this.id, threadId: this.thread,
          userId: "local", timestamp: Date.now(), text }).catch(this.report);
      }
    });
    input.once("close", () => {
      this.input = undefined;
      for (const deny of this.permissions.values()) deny(false);
      void this.decisions.then(this.closed);
    });
  }

  async send(_threadId: string, text: string, level: NoticeLevel) {
    console.log(`[${level}] ${safe(text).replaceAll("\n", "\n  ")}`);
    return {};
  }

  async stop() { this.input?.close(); }
}
