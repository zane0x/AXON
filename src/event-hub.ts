import type { Store, Row } from "./store.js";
import type { ChannelPlugin, InboundMessage, NoticeLevel, TriggerEvent, TriggerPlugin } from "./types.js";
import type { Reply } from "./mcp-server.js";

type Handle = (batch: Row[], signal: AbortSignal) => Promise<Reply>;
type Active = { abort: AbortController; background: boolean; task: Promise<void> };

export class EventHub {
  private active = new Map<string, Active>();
  private timers = new Map<string, NodeJS.Timeout>();
  private stopped = true;
  private triggers: TriggerPlugin[] = [];

  constructor(
    private store: Store,
    private channel: ChannelPlugin,
    private runtime: string,
    private handle: Handle,
    private report: (error: unknown) => void = console.error,
  ) {}

  async start(triggers: TriggerPlugin[] = []) {
    if (!this.stopped) throw new Error("Hub already running");
    this.stopped = false;
    this.triggers = triggers;
    this.store.retry();
    await this.channel.start(message => this.user(message));
    for (const trigger of triggers) await trigger.start(event => this.trigger(event, "L1_DIGEST", trigger.id));
    for (const thread of this.store.threads()) this.wake(thread);
  }

  async user(message: InboundMessage) {
    const dedupKey = JSON.stringify([message.channelId, message.id]);
    if (!message.id.trim() || !message.userId.trim()) throw new Error("Missing message identity");
    if (!this.store.enqueue("user", { ...message, dedupKey }, "L2_INTERRUPT")) return;
    const running = this.active.get(message.threadId);
    if (running?.background) running.abort.abort();
    this.wake(message.threadId);
  }

  async trigger(event: TriggerEvent, level: NoticeLevel = "L1_DIGEST", plugin = event.source) {
    if (!event.dedupKey.trim()) throw new Error("Missing trigger dedupKey");
    const threadId = event.threadId ?? event.goalHint ?? "default";
    const dedupKey = JSON.stringify([plugin, event.source, event.dedupKey]);
    const text = JSON.stringify(event);
    if (this.store.enqueue("trigger", { threadId, text, dedupKey }, level)) this.wake(threadId);
  }

  wake(thread: string) {
    if (this.stopped || this.active.has(thread)) return;
    clearTimeout(this.timers.get(thread));
    this.timers.delete(thread);
    const row = this.store.next(thread);
    if (!row) return;
    const digest = row.source === "trigger" && row.level === "L1_DIGEST";
    const delay = row.created + 2000 - Date.now();
    if (digest && delay > 0) {
      this.timers.set(thread, setTimeout(() => this.wake(thread), delay));
      return;
    }
    const abort = new AbortController();
    const batch = digest ? this.store.digest(row) : [row];
    // A cancelled turn stays queued, so a user can preempt even a running digest.
    let failed = false;
    const task = Promise.resolve().then(async () => {
      abort.signal.throwIfAborted();
      if (row.source === "out") {
        await this.channel.send(thread, row.text, row.level);
        this.store.finish(batch);
      } else if (row.level === "L0_SILENT") {
        this.store.finish(batch);
      } else {
        const reply = await this.handle(batch, abort.signal);
        abort.signal.throwIfAborted();
        const body = reply.status === "waiting_gate" ? "" : reply.reply;
        const text = row.level === "L2_INTERRUPT" ? [...body].slice(0, 450).join("") : body;
        this.store.finish(batch, text, this.runtime, reply.sessionId);
      }
    }).catch(error => {
      if (!abort.signal.aborted) {
        failed = true;
        if (row.source !== "out") for (const event of batch) this.store.failed(event.seq);
        this.report(error);
      }
    }).finally(() => {
      this.active.delete(thread);
      if (failed && row.source === "out" && !this.stopped) {
        this.timers.set(thread, setTimeout(() => this.wake(thread), 2000));
      } else if (!failed || this.store.next(thread)?.seq !== row.seq) {
        this.wake(thread);
      }
    });
    this.active.set(thread, { abort, background: row.source === "trigger", task });
  }

  async drain(signal?: AbortSignal) {
    while (!signal?.aborted && (this.active.size || this.timers.size)) {
      const jobs = [...this.active.values()].map(job => job.task);
      if (jobs.length) await Promise.all(jobs);
      else await new Promise(resolve => setTimeout(resolve, 50));
    }
  }

  async stop() {
    this.stopped = true;
    for (const timer of this.timers.values()) clearTimeout(timer);
    this.timers.clear();
    for (const { abort } of this.active.values()) abort.abort();
    await Promise.all([...this.active.values()].map(job => job.task));
    for (const trigger of this.triggers) await trigger.stop();
    await this.channel.stop();
  }
}
