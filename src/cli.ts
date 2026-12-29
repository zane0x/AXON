#!/usr/bin/env node
import { resolve } from "node:path";
import { z } from "zod";
import { CliChannel } from "./cli-channel.js";
import { EventHub } from "./event-hub.js";
import { Harness } from "./harness.js";
import { PiRuntime, type PiOptions } from "./pi-runtime.js";
import { Store } from "./store.js";
import { startPanel } from "./panel.js";
import type { RuntimeAdapter, ToolPlugin, TriggerPlugin } from "./types.js";
import type { WorkerOptions } from "./verification.js";

export function settings(): PiOptions {
  return {
    binary: process.env.AXON_PI_BINARY,
    args: z.array(z.string()).parse(JSON.parse(process.env.AXON_PI_ARGS ?? "[]")),
    env: z.record(z.string(), z.string()).parse(JSON.parse(process.env.AXON_PI_ENV ?? "{}")),
    model: process.env.AXON_MODEL,
  };
}

export async function cli(thread = "default", tools: ToolPlugin[] = [], options = settings(), plugins: {
  triggers?: TriggerPlugin[];
  workers?: { adapter: RuntimeAdapter; options?: WorkerOptions }[];
} = {}) {
  const dir = resolve(process.env.AXON_HOME ?? ".axon", encodeURIComponent(thread));
  const runtime = new PiRuntime(options);
  const store = new Store(dir);
  const control = new AbortController();
  const report = (error: unknown) => {
    console.error("[AXON]", String(error));
    process.exitCode = 1;
  };
  const channel: CliChannel = new CliChannel(thread, async (id, approve) => {
    await harness.gates.decide(thread, id, approve);
    hub.wake(thread);
  }, () => store.pending(thread).filter(g => g.userId === "local"), report);
  const harness = new Harness(store, runtime, tools, gate => channel.show(gate));
  for (const { adapter, options } of plugins.workers ?? []) harness.dispatcher.register(adapter, options);
  const hub = new EventHub(store, channel, runtime.id, harness.handle, report);
  const interrupt = () => { control.abort(); void channel.stop(); };
  process.once("SIGINT", interrupt);
  process.once("SIGTERM", interrupt);
  let panel;
  try {
    harness.gates.recover();
    if (process.env.AXON_PANEL_PORT) {
      panel = await startPanel(store, Number(process.env.AXON_PANEL_PORT));
      console.error("AXON · " + panel.url);
    }
    for (const plugin of plugins.triggers ?? []) store.subscribe(thread, plugin.id, true);
    console.error(`AXON · pi · ${thread} · /pending /exit`);
    await hub.start(plugins.triggers);
    await channel.finished;
    await hub.stopTriggers();
    if (!control.signal.aborted) await hub.drain(control.signal);
  } finally {
    process.off("SIGINT", interrupt);
    process.off("SIGTERM", interrupt);
    await panel?.close();
    await hub.stop();
    store.close();
  }
}

if (import.meta.main) await cli();
