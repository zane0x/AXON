import { type ChildProcess, execFileSync, spawn } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { describe, expect, it } from "vitest";
import { waitUntil } from "./helpers.js";

function findTarball(dir: string): string {
  const files = fs.readdirSync(dir).filter((f) => f.endsWith(".tgz"));
  if (files.length === 0) {
    throw new Error(`No .tgz tarball generated in ${dir}`);
  }
  return path.join(dir, files[0]);
}

async function stopProc(child: ChildProcess | null): Promise<void> {
  if (!child || child.exitCode !== null || child.signalCode !== null) return;
  await new Promise<void>((resolve) => {
    child.once("exit", () => resolve());
    child.kill("SIGTERM");
    setTimeout(() => {
      if (child.exitCode === null && child.signalCode === null) {
        child.kill("SIGKILL");
      }
      resolve();
    }, 2000);
  });
}

describe("P1 packed tarball production install & CLI smoke test", () => {
  it("installs production-only dependencies without tsx, imports all 3 subpaths, and runs CLI router + worker sim end-to-end", async () => {
    const tmpRoot = fs.mkdtempSync(path.join(os.tmpdir(), "axon-pack-smoke-"));
    const packDir = path.join(tmpRoot, "pack");
    const consumerDir = path.join(tmpRoot, "consumer");
    fs.mkdirSync(packDir, { recursive: true });
    fs.mkdirSync(consumerDir, { recursive: true });

    let routerProc: ChildProcess | null = null;
    let workerProc: ChildProcess | null = null;

    try {
      const repoRoot = process.cwd();
      execFileSync("pnpm", ["build"], { cwd: repoRoot, stdio: "pipe" });
      execFileSync(
        "pnpm",
        ["pack", "--pack-destination", packDir],
        { cwd: repoRoot, stdio: "pipe" },
      );

      const tarball = findTarball(packDir);
      fs.writeFileSync(
        path.join(consumerDir, "package.json"),
        JSON.stringify(
          {
            name: "axon-smoke-consumer",
            version: "0.0.0",
            private: true,
            type: "module",
            dependencies: {
              axon: `file:${tarball}`,
            },
          },
          null,
          2,
        ),
      );
      fs.writeFileSync(
        path.join(consumerDir, "pnpm-workspace.yaml"),
        "allowBuilds:\n  better-sqlite3: true\n",
      );

      execFileSync(
        "pnpm",
        ["install", "--prod", "--prefer-offline"],
        { cwd: consumerDir, stdio: "pipe" },
      );

      // Verify devDependency tsx is NOT present in production install
      expect(fs.existsSync(path.join(consumerDir, "node_modules/tsx"))).toBe(
        false,
      );

      // Verify all 3 subpath exports load cleanly under plain Node
      const exportsOut = execFileSync(
        process.execPath,
        [
          "-e",
          "Promise.all([import('axon/protocol'), import('axon/sdk'), import('axon/worker-sdk')]).then(() => console.log('subpaths ok'))",
        ],
        { cwd: consumerDir, encoding: "utf8" },
      );
      expect(exportsOut.trim()).toBe("subpaths ok");

      const axonBin = path.join(consumerDir, "node_modules/.bin/axon");
      const helpOut = execFileSync(axonBin, ["--help"], {
        cwd: consumerDir,
        encoding: "utf8",
      });
      expect(helpOut).toContain("AXON");

      // Start installed `axon router start` on port 0
      const dbPath = path.join(consumerDir, "smoke.db");
      routerProc = spawn(
        axonBin,
        [
          "router",
          "start",
          "--port",
          "0",
          "--db",
          dbPath,
          "--token",
          "smoke-tok",
          "--allow-worker",
          "sim-smoke-1",
        ],
        { cwd: consumerDir, stdio: ["ignore", "pipe", "pipe"] },
      );

      let routerOut = "";
      let routerErr = "";
      routerProc.stdout?.on("data", (d) => {
        routerOut += d.toString();
      });
      routerProc.stderr?.on("data", (d) => {
        routerErr += d.toString();
      });

      await waitUntil(
        () => routerOut.includes("router_started"),
        10000,
        50,
        `installed router_started (stderr: ${routerErr})`,
      );
      const routerStartLine = routerOut
        .split("\n")
        .find((l) => l.includes("router_started"))!;
      const { url: routerUrl } = JSON.parse(routerStartLine) as {
        url: string;
      };

      // Start installed `axon worker sim` WITHOUT tsx!
      workerProc = spawn(
        axonBin,
        [
          "worker",
          "sim",
          "--url",
          routerUrl,
          "--worker-id",
          "sim-smoke-1",
          "--token",
          "smoke-tok",
          "--delay-ms",
          "20",
        ],
        { cwd: consumerDir, stdio: ["ignore", "pipe", "pipe"] },
      );

      let workerOut = "";
      let workerErr = "";
      workerProc.stdout?.on("data", (d) => {
        workerOut += d.toString();
      });
      workerProc.stderr?.on("data", (d) => {
        workerErr += d.toString();
      });

      await waitUntil(
        () => workerOut.includes("worker_connected"),
        10000,
        50,
        `installed worker_connected (stderr: ${workerErr})`,
      );

      const sampleEventPath = path.join(
        consumerDir,
        "node_modules/axon/examples/sample-panic-event.json",
      );
      const sendOut = execFileSync(
        axonBin,
        [
          "event",
          "send",
          sampleEventPath,
          "--url",
          routerUrl,
          "--token",
          "smoke-tok",
        ],
        { cwd: consumerDir, encoding: "utf8" },
      );
      const { taskId } = JSON.parse(sendOut) as { taskId: string };
      expect(taskId).toBeTruthy();

      await waitUntil(() => {
        const listOut = execFileSync(
          axonBin,
          ["task", "list", "--url", routerUrl, "--token", "smoke-tok"],
          { cwd: consumerDir, encoding: "utf8" },
        );
        const parsed = JSON.parse(listOut) as {
          tasks: Array<{ taskId: string; status: string }>;
        };
        return parsed.tasks.some(
          (t) => t.taskId === taskId && t.status === "COMPLETED",
        );
      }, 10000);
    } finally {
      await stopProc(workerProc);
      await stopProc(routerProc);
      fs.rmSync(tmpRoot, { recursive: true, force: true });
    }
  }, 45000);
});
