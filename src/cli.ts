#!/usr/bin/env node
import { mkdirSync, readFileSync } from "node:fs";
import { resolve } from "node:path";
import { parseArgs } from "node:util";
import { z } from "zod";
import { CliChannel } from "./cli-channel.js";
import { EventHub } from "./event-hub.js";
import { Harness } from "./harness.js";
import { PiRuntime, type PiOptions } from "./pi-runtime.js";
import { runtimeRoles, type RuntimeConfig } from "./runtime-config.js";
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

export async function cli(thread = "default", tools: ToolPlugin[] = [], options?: PiOptions, plugins: {
  config?: RuntimeConfig;
  triggers?: TriggerPlugin[];
  workers?: { adapter: RuntimeAdapter; options?: WorkerOptions }[];
} = {}) {
  const home = resolve(process.env.AXON_HOME ?? ".axon");
  const dir = resolve(home, encodeURIComponent(thread));
  const control = new AbortController();
  const report = (error: unknown) => {
    console.error("[AXON]", String(error));
    process.exitCode = 1;
  };
  const channel: CliChannel = new CliChannel(thread, async (id, approve) => {
    await harness.gates.decide(thread, id, approve);
    hub.wake(thread);
  }, () => store.pending(thread).filter(g => g.userId === "local"), report);
  mkdirSync(home, { recursive: true, mode: 0o700 });
  const configured = plugins.config === undefined ? undefined
    : runtimeRoles(plugins.config, home, request => channel.authorize(request));
  const runtime = configured?.runtime ?? new PiRuntime(options ?? settings());
  const [first, ...more] = configured?.jobs ?? [];
  const store = new Store(dir);
  const harness = new Harness(store, runtime, tools, gate => channel.show(gate),
    first?.adapter, configured?.verifier, first?.options);
  for (const { adapter, options } of [...more, ...(plugins.workers ?? [])]) harness.dispatcher.register(adapter, options);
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
    console.error(`AXON · ${runtime.id} · ${thread} · /pending /exit`);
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

if (import.meta.main) {
  const { values } = parseArgs({ options: { config: { type: "string" }, help: { type: "boolean", short: "h" } } });
  if (values.help) console.log("Usage: axon [--config FILE]\nDefaults to Pi. See docs/coding-agents.json for a multi-runtime setup.");
  else if (values.config === undefined) await cli();
  else await cli("default", [], undefined, { config: JSON.parse(readFileSync(values.config, "utf8")) });
}
