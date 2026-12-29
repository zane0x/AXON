import fs from "node:fs";
import path from "node:path";
import type { WorkerPersistedState, WorkerStateStore } from "./types.js";

/**
 * Atomic JSON file-backed state store for WorkerClient outbox and dedup survival across restarts.
 */
export class FileWorkerStateStore implements WorkerStateStore {
  private readonly filePath: string;

  constructor(filePath: string) {
    this.filePath = path.resolve(filePath);
  }

  load(): WorkerPersistedState | null {
    try {
      const raw = fs.readFileSync(this.filePath, "utf8");
      const parsed = JSON.parse(raw) as Partial<WorkerPersistedState>;
      return {
        outbox: Array.isArray(parsed.outbox) ? parsed.outbox : [],
        seenInbound:
          parsed.seenInbound && typeof parsed.seenInbound === "object"
            ? parsed.seenInbound
            : {},
        activeAttempts:
          parsed.activeAttempts && typeof parsed.activeAttempts === "object"
            ? parsed.activeAttempts
            : {},
        abortedAttempts: Array.isArray(parsed.abortedAttempts)
          ? parsed.abortedAttempts.filter(
              (v): v is string => typeof v === "string",
            )
          : [],
        submittedResults:
          parsed.submittedResults && typeof parsed.submittedResults === "object"
            ? parsed.submittedResults
            : {},
      };
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code === "ENOENT") {
        return null;
      }
      throw err;
    }
  }

  save(state: WorkerPersistedState): void {
    fs.mkdirSync(path.dirname(this.filePath), { recursive: true });
    const tmpPath = `${this.filePath}.tmp.${process.pid}.${Date.now()}`;
    fs.writeFileSync(tmpPath, JSON.stringify(state, null, 2), "utf8");
    fs.renameSync(tmpPath, this.filePath);
  }
}
