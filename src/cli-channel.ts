import { randomUUID } from "node:crypto";
import { createInterface, type Interface } from "node:readline";
import { stripVTControlCharacters } from "node:util";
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

  async start(emit: (message: InboundMessage) => Promise<void>) {
    const input = this.input = createInterface({ input: process.stdin, output: process.stdout });
    const pending = () => this.list().forEach(gate => this.show(gate));
    pending();
    input.on("line", text => {
      if (!text.trim()) return;
      if (text === "/exit") return input.close();
      if (text === "/pending") return pending();
      const decision = /^\/(approve|reject) ([a-f0-9-]{36})$/.exec(text);
      if (decision) {
        this.decisions = this.decisions.then(() => this.decide(decision[2], decision[1] === "approve"))
          .catch(this.report);
      } else {
        void emit({ id: randomUUID(), channelId: this.id, threadId: this.thread,
          userId: "local", timestamp: Date.now(), text }).catch(this.report);
      }
    });
    input.once("close", () => { void this.decisions.then(this.closed); });
  }

  async send(_threadId: string, text: string, level: NoticeLevel) {
    console.log(`[${level}] ${safe(text).replaceAll("\n", "\n  ")}`);
    return {};
  }

  async stop() { this.input?.close(); }
}
