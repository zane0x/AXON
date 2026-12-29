import { createHash } from "node:crypto";
import { z } from "zod";
import { token } from "./return-keys.js";
import type { AgentObservation } from "./agent-planning.js";

/** A local, immutable data snapshot. No reader or file name goes into registration. */
export interface AgentObservationSnapshot {
  readonly name: string;
  readonly sha256: string;
  read(): Uint8Array;
}

export interface AgentObservationWait {
  /** Repeatable synchronous check at resume and before result disclosure.
   * For a pending digest, false permanently invalidates the item. Throw if the material is temporarily unreadable. */
  satisfies(input: Readonly<{ taskId: string; scope: string; request: string; input: string; inputVersion: number }>,
    fact: Readonly<AgentObservation>): boolean;
}

/** Public identifier of a named snapshot with a lowercase, hex-encoded SHA-256 digest. */
export function observationSnapshotId(name: string, sha256: string): string {
  return createHash("sha256").update(JSON.stringify(["axon.observation.snapshot.v1",
    token.parse(name), z.string().length(64).regex(/^[a-f0-9]+$/).parse(sha256)])).digest("hex");
}

export function pinSnapshot(value: AgentObservationSnapshot) {
  const { name, sha256 } = value, read = value.read.bind(value);
  function valid() {
    try {
      const local = read();
      return local instanceof Uint8Array && createHash("sha256").update(local).digest("hex") === sha256;
    } catch { return false; }
  }
  return Object.freeze({ id: observationSnapshotId(name, sha256), valid,
    matches: (json: string) => json === JSON.stringify(name) && valid() });
}

// After selection, only strictly newer observations may advance this input.
// A correction (even to the same text) leaves a gap in the sequence.
export function subsequentFacts(selected: number, current: number,
    facts: readonly { inputVersion: number; revision: number }[]) {
  if (!Number.isSafeInteger(selected) || selected < 1 || current <= selected) return false;
  let previous = 0, revision = 0, expected = selected;
  for (const f of facts) {
    if (!Number.isSafeInteger(f.inputVersion) || !Number.isSafeInteger(f.revision) ||
        f.inputVersion <= previous || f.revision <= revision) return false;
    if (f.inputVersion > selected && f.inputVersion !== ++expected) return false;
    previous = f.inputVersion;
    revision = f.revision;
  }
  return current === expected;
}
