import type { Store, Row } from "./store.js";
import type { ChannelPlugin, Message, Reply, TriggerEvent, TriggerPlugin } from "./types.js";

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
    for (const trigger of triggers) await trigger.start(event => this.trigger(event));
    for (const thread of this.store.threads()) this.wake(thread);
  }

  user(message: Message) {
    if (!this.store.enqueue("user", message, "L2_INTERRUPT")) return;
    const running = this.active.get(message.threadId);
    if (running?.background) running.abort.abort();
    this.wake(message.threadId);
  }

  trigger(event: TriggerEvent) {
    if (this.store.enqueue("trigger", event, event.level)) this.wake(event.threadId);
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
        const text = row.level === "L2_INTERRUPT" ? [...reply.text].slice(0, 450).join("") : reply.text;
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
    for (const trigger of this.triggers) await trigger.stop?.();
    await this.channel.stop();
  }
}
