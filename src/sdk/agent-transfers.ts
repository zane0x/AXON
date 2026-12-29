import { z } from "zod";
import type { AgentMessage } from "./super-agent.js";
import { token } from "./return-keys.js";
import { observationSnapshotId } from "./agent-observation-snapshot.js";

export interface AgentTransferRequest {
  readonly principal: AgentMessage["principal"];
  readonly conversationRef: string;
  readonly taskId: string;
  readonly inputVersion: number;
  readonly fromWorkerId: string;
  readonly toWorkerId: string;
}
export interface AgentTransferInbox {
  /** Return an opaque confirmation version for exactly this private selection. */
  inspect(request: AgentTransferRequest): string | undefined;
  confirm(action: AgentTransferRequest & { id: string; occurredAt: string; version: string }): boolean;
  /** Exact, read-only action lookup. Processed means release accepted, not work completed. */
  lookup(action: AgentTransferRequest & { id: string; occurredAt: string; version: string }): "selected" | "reconfirmation_required" |
    "superseded" | "processed" | undefined;
}
export interface AgentTransferPolicy {
  readonly revision: string;
  /** Trusted synchronous host decision. Rotate epoch on changes, including offline revocation. */
  grant(query: Readonly<Omit<AgentTransferRequest, "principal"> & {
    source: string; principalId: string; scope: string; attemptId: string; checkpointId: string;
  }>): { epoch: string; name: string; sha256: string } | undefined;
}

export function pinTransfers(source: string, principalId: string, policy: AgentTransferPolicy) {
  const revision = token.parse(policy.revision);
  const grant = policy.grant.bind(policy);
  const schema = z.object({ epoch: token, name: z.string(), sha256: z.string() }).strict();
  return Object.freeze({
    source, principalId,
    check(q: Omit<Parameters<typeof grant>[0], "source" | "principalId">, json: string, snapshot: string) {
      try {
        const query = Object.freeze({ ...q, source, principalId });
        const value = schema.parse(grant(query));
        if (json === JSON.stringify(value.name) && observationSnapshotId(value.name, value.sha256) === snapshot)
          return { grant: JSON.stringify([revision, query, value.epoch]), epoch: value.epoch };
      } catch { return; }
    },
  });
}
