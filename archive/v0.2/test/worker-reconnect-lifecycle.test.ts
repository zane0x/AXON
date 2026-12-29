import { spawn } from "node:child_process";
import { once } from "node:events";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";
import { HttpWsServer } from "../src/core/index.js";
import { createTempDbPath, startTestRouter, waitUntil } from "./helpers.js";

describe("standalone idle Worker reconnect lifecycle (#11)", () => {
  it.each(["reconnect", "disabled", "stop-connected", "stop-pending"])(
    "%s",
    async (mode) => {
      const tmp = createTempDbPath("axon-idle-worker-");
      const env = await startTestRouter({
        dbPath: tmp.dbPath,
        allowedWorkers: ["idle-worker"],
      });
      const child = spawn(
        process.execPath,
        [
          "--import",
          "tsx",
          fileURLToPath(new URL("./fixtures/idle-worker-proc.ts", import.meta.url)),
          env.addr.url,
          mode,
        ],
        { stdio: ["ignore", "pipe", "pipe"] },
      );
      const closed = once(child, "close");
      let output = "";
      let stderr = "";
      child.stdout.on("data", (data) => {
        output += data;
      });
      child.stderr.on("data", (data) => {
        stderr += data;
      });
      let restarted: HttpWsServer | undefined;

      try {
        await waitUntil(() => output.includes("ready") || child.exitCode !== null, 5000);
        expect(output, stderr).toContain("ready");
        if (mode !== "stop-connected") await env.server.stop();

        if (mode !== "reconnect") {
          await waitUntil(() => child.exitCode !== null || child.signalCode !== null, 5000);
          expect(await closed).toEqual([0, null]);
          if (mode.startsWith("stop-")) expect(output).toContain("stopped");
          return;
        }

        // Keep the Router down beyond the default retry interval.
        await new Promise<void>((resolve) => setTimeout(resolve, 400));
        expect(child.exitCode, stderr).toBeNull();
        expect(child.signalCode).toBeNull();
        restarted = new HttpWsServer({
          router: env.router,
          host: "127.0.0.1",
          port: env.addr.port,
          authToken: "test-secret-token",
        });
        await restarted.start();
        await waitUntil(
          () => env.store.getWorker("idle-worker")?.online === true,
          5000, 20, "the same child to register again",
        );
        expect(child.exitCode, stderr).toBeNull();
        expect(child.signalCode).toBeNull();
      } finally {
        if (child.exitCode === null && child.signalCode === null) child.kill("SIGKILL");
        await closed;
        await restarted?.stop();
        await env.close();
        tmp.cleanup();
      }
    },
  );
});
