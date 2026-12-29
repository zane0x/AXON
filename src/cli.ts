#!/usr/bin/env node
import { resolve } from "node:path";
import { pathToFileURL } from "node:url";
import { realpathSync } from "node:fs";
import { CliChannel } from "./cli-channel.js";
import { CodexRuntime } from "./codex-runtime.js";
import { EventHub } from "./event-hub.js";
import { Harness } from "./harness.js";
import { PiRuntime } from "./pi-runtime.js";
import { Store } from "./store.js";
import type { ToolPlugin, TriggerPlugin } from "./types.js";

export async function cli(thread = "default", tools: ToolPlugin[] = [], watch?: TriggerPlugin) {
  const dir = resolve(process.env.AXON_HOME ?? ".axon", encodeURIComponent(thread));
  const kind = process.env.AXON_RUNTIME ?? "codex";
  if (kind !== "codex" && kind !== "pi") throw new Error("AXON_RUNTIME must be codex or pi");
  const runtime = new (kind === "pi" ? PiRuntime : CodexRuntime)(dir, process.env.AXON_MODEL);
  const store = new Store(dir);
  const control = new AbortController();
  const report = (error: unknown) => {
    console.error("[AXON]", String(error));
    process.exitCode = 1;
  };
  const channel: CliChannel = new CliChannel(thread, async (id, approve) => {
    await harness.gates.decide(thread, id, approve, control.signal);
    hub.wake(thread);
  }, () => store.pending(thread), report);
  const harness = new Harness(store, runtime, tools, gate => channel.show(gate));
  const hub = new EventHub(store, channel, runtime.id, harness.handle, report);
  const interrupt = () => { control.abort(); channel.stop(); };
  process.once("SIGINT", interrupt);
  process.once("SIGTERM", interrupt);
  try {
    harness.gates.recover();
    if (watch && process.argv.includes("--watch")) store.subscribe(thread, "github", true);
    if (watch && process.argv.includes("--unwatch")) store.subscribe(thread, "github", false);
    console.error(`AXON · ${kind} · ${thread} · /pending /exit`);
    await hub.start(watch && store.subscribed(thread, "github") ? [watch] : []);
    await channel.finished;
    if (!control.signal.aborted) await hub.drain(control.signal);
  } finally {
    process.off("SIGINT", interrupt);
    process.off("SIGTERM", interrupt);
    await hub.stop();
    store.close();
  }
}

if (process.argv[1] && import.meta.url === pathToFileURL(realpathSync(process.argv[1])).href) {
  await cli();
}
