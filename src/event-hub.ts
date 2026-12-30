import type { Store, Row } from "./store.js";
import type { ChannelPlugin, InboundMessage, NoticeLevel, TriggerEvent, TriggerPlugin } from "./types.js";
import type { Reply } from "./mcp-server.js";
import type { Dispatcher } from "./dispatcher.js";
import type { LoopRunner } from "./loop-runner.js";

type Handle = ((batch: Row[], signal: AbortSignal) => Promise<Reply>) & { dispatcher?: Dispatcher; loops?: LoopRunner };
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
    const announcing = new Set<string>();
    this.handle.dispatcher?.start(thread => this.wake(thread), this.report, (thread, text) => {
      if (this.stopped || this.active.has(thread) || announcing.has(thread)) return;
      announcing.add(thread);
      void this.channel.send(thread, text, "L1_DIGEST").catch(this.report).finally(() => announcing.delete(thread));
    }, (thread, text) => this.channel.send(thread, text, "L2_INTERRUPT"));
    void this.handle.loops?.recover().catch(this.report);
    for (const trigger of triggers) await trigger.start(event => this.trigger(event, undefined, trigger.id));
    for (const thread of this.store.threads()) this.wake(thread);
  }

  async user(message: InboundMessage) {
    const dedupKey = JSON.stringify([message.channelId, message.id]);
    if (!message.id.trim() || !message.userId.trim()) throw new Error("Missing message identity");
    if (!this.store.enqueue("user", { ...message, dedupKey }, "L2_INTERRUPT", this.channel.id)) return;
    const running = this.active.get(message.threadId);
    if (running?.background) running.abort.abort();
    this.wake(message.threadId);
  }

  async trigger(event: TriggerEvent, level?: NoticeLevel, plugin = event.source) {
    for (const thread of this.store.route(plugin, event, level)) this.wake(thread);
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
        if (this.handle.dispatcher?.currentReply(row) !== false) {
          await this.channel.send(thread, row.text, row.level);
        }
        this.store.finish(batch);
      } else if (row.level === "L0_SILENT" || this.handle.loops?.receipt(row, this.report)) {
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
    this.active.set(thread, { abort, background: row.source === "trigger" || row.source === "worker", task });
  }

  async drain(signal?: AbortSignal) {
    while (!signal?.aborted && (this.active.size || this.timers.size ||
        this.handle.dispatcher?.busy || this.handle.loops?.busy)) {
      await new Promise(resolve => setTimeout(resolve, 25));
    }
  }

  async stopTriggers() {
    for (const trigger of this.triggers) await trigger.stop();
    this.triggers = [];
  }

  async stop() {
    this.stopped = true;
    for (const timer of this.timers.values()) clearTimeout(timer);
    this.timers.clear();
    for (const { abort } of this.active.values()) abort.abort();
    await this.handle.loops?.stop();
    await this.handle.dispatcher?.stop();
    await Promise.all([...this.active.values()].map(job => job.task));
    await this.stopTriggers();
    await this.channel.stop();
  }
}
