#!/usr/bin/env node
// Run once with a trusted JSON file. The host owns authorization, the catalog
// observation and persistence of the returned state. No URLs or tokens in it.
import fs from "node:fs";
import { observeTaskProgress } from "axon/sdk";

/** @typedef {import("axon/sdk").ProgressDetail} Detail */

function readInput() {
  const fd = fs.openSync(process.argv[2], fs.constants.O_RDONLY | fs.constants.O_NONBLOCK);
  try {
    const stat = fs.fstatSync(fd);
    if (!stat.isFile() || stat.size > 65536) throw new Error();
    const bytes = Buffer.alloc(stat.size);
    if (fs.readSync(fd, bytes) !== bytes.length) throw new Error();
    return JSON.parse(bytes.toString());
  } finally { fs.closeSync(fd); }
}

/** @param {string} path @param {AbortSignal} signal */
async function get(path, signal) {
  const url = new URL(path, process.env.AXON_ROUTER_URL);
  const token = process.env.AXON_TOKEN;
  if (!token || !["http:", "https:"].includes(url.protocol) || url.username || url.password) throw new Error();
  const response = await fetch(url, {
    signal, redirect: "error", cache: "no-store", headers: { authorization: "Bearer " + token },
  });
  if (!response.ok || !response.body) throw new Error();
  const reader = response.body.getReader();
  const chunks = [];
  let size = 0;
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    size += value.byteLength;
    if (size > 1024 * 1024) throw new Error();
    chunks.push(value);
  }
  return JSON.parse(Buffer.concat(chunks).toString());
}

async function main() {
  const { scope, taskId, intervalMs, heartbeatMaxAgeMs, previous, catalog, paused, snapshots } = readInput();
  const options = { scope, taskId, intervalMs, heartbeatMaxAgeMs, previous };
  if (snapshots !== undefined) {
    return observeTaskProgress({
      ...options, readHealth: () => snapshots.health, readDetail: () => snapshots.detail,
    });
  }
  if (!process.env.AXON_ROUTER_URL || !process.env.AXON_TOKEN ||
      typeof taskId !== "string" || !/^[\w-]{1,256}$/.test(taskId)) throw new Error();

  return observeTaskProgress({
    ...options,
    async readHealth(signal) {
      const observedAtMs = Date.now();
      const { ok, serverInstanceId } = await get("/health", signal);
      return { ok, serverInstanceId, observedAtMs };
    },
    async readDetail(signal) {
      const start = Date.now();
      const data = await get("/api/v1/tasks/" + taskId, signal);
      // Confirm the same Router epoch across the authorized GET.
      const end = await get("/health", signal);
      if (end.ok !== true || !Array.isArray(data.attempts) || data.attempts.length > 512) return null;
      const { taskId: actual, activeAttemptId, inputVersion, status, phase, pendingInputRequestJson } = data.task;
      if (pendingInputRequestJson !== null && typeof pendingInputRequestJson !== "string") return null;
      const matches = data.attempts.filter((/** @type {NonNullable<Detail["attempt"]>} */ a) => a.attemptId === activeAttemptId);
      if (matches.length > 1) return null;
      const a = matches[0];
      // Only the independently checked local catalog contributes work units.
      const ids = catalog?.checkedIds;
      const known = a && catalog && catalog.scope === scope && catalog.taskId === taskId &&
        catalog.serverInstanceId === end.serverInstanceId && catalog.attemptId === activeAttemptId &&
        catalog.inputVersion === inputVersion && Number.isSafeInteger(catalog.observedAtMs) &&
        catalog.observedAtMs <= start && start - catalog.observedAtMs <= 5000 &&
        Array.isArray(ids) && ids.length <= 512 &&
        ids.every((/** @type {unknown} */ key) => typeof key === "string" && /^[\w-]{1,64}$/.test(key));
      return {
        authorized: true, scope, serverInstanceId: end.serverInstanceId,
        observedAtMs: known ? catalog.observedAtMs : start,
        task: { taskId: actual, activeAttemptId, inputVersion, status, phase },
        pendingInput: pendingInputRequestJson !== null, paused,
        attempt: a ? {
          taskId: a.taskId, attemptId: a.attemptId, phase: a.phase, status: a.status,
          acceptedInputVersion: a.acceptedInputVersion, lastHeartbeatAt: a.lastHeartbeatAt,
          lastProgressAt: a.lastProgressAt, lastCheckpointId: a.lastCheckpointId,
        } : null,
        units: known ? new Set(ids).size : null,
      };
    },
  });
}

main().then(result => console.log(JSON.stringify(result))).catch(() => {
  console.error("Expected trusted observer input and either snapshots or AXON_ROUTER_URL and AXON_TOKEN.");
  process.exitCode = 1;
});
