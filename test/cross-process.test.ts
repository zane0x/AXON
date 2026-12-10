import { spawn } from "node:child_process";
import fs from "node:fs";
import path from "node:path";
import { describe, expect, it } from "vitest";
import { createTempDbPath, startTestRouter, waitUntil } from "./helpers.js";

describe("Cross-process simulated worker over real WS/HTTP + SQLite WAL", () => {
  it("completes sample panic event end-to-end across OS processes", async () => {
    const tmp = createTempDbPath();
    const env = await startTestRouter({
      dbPath: tmp.dbPath,
      authToken: "cross-proc-token",
      allowedWorkers: ["sim-proc-1"],
    });

    const workerScript = path.resolve(
      process.cwd(),
      "examples/sim-worker/run-sim-worker.ts",
    );
    const sampleEvent = JSON.parse(
      fs.readFileSync(
        path.resolve(process.cwd(), "examples/sample-panic-event.json"),
        "utf8",
      ),
    );

    const child = spawn(
      process.execPath,
      [
        "--import",
        "tsx",
        workerScript,
        "--url",
        env.addr.url,
        "--worker-id",
        "sim-proc-1",
        "--token",
        "cross-proc-token",
        "--delay-ms",
        "30",
      ],
      { stdio: ["ignore", "pipe", "pipe"] },
    );

    let stdout = "";
    let stderr = "";
    child.stdout.on("data", (d) => {
      stdout += d.toString();
    });
    child.stderr.on("data", (d) => {
      stderr += d.toString();
    });

    try {
      await waitUntil(
        () => stdout.includes("worker_connected"),
        10000,
        50,
        `child worker connected (stderr: ${stderr})`,
      );

      const res = await fetch(`${env.addr.url}/api/v1/events`, {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
          Authorization: "Bearer cross-proc-token",
        },
        body: JSON.stringify(sampleEvent),
      });
      expect(res.status).toBe(201);
      const { taskId } = (await res.json()) as { taskId: string };

      await waitUntil(
        () => env.store.getTask(taskId)?.status === "COMPLETED",
        10000,
        50,
        "cross-process task COMPLETED",
      );

      const artifacts = env.store.listArtifactsByTask(taskId);
      expect(artifacts.length).toBeGreaterThanOrEqual(1);
      expect(artifacts[0].sha256).toBeTruthy();

      const attempts = env.store.listAttemptsByTask(taskId);
      expect(attempts).toHaveLength(1);
      expect(attempts[0].workerId).toBe("sim-proc-1");
    } finally {
      child.kill("SIGTERM");
      await new Promise<void>((resolve) => {
        child.once("exit", () => resolve());
        setTimeout(() => {
          child.kill("SIGKILL");
          resolve();
        }, 2000);
      });
      await env.close();
      tmp.cleanup();
    }
  });
});
