import { isDeepStrictEqual } from "node:util";
import { z } from "zod";
import { checkedPlan } from "../../sdk/agent-planning.js";
import { token } from "../../sdk/return-keys.js";
import { PrincipalSchema } from "../../sdk/super-agent-intake.js";
import { textArtifact } from "../../sdk/super-agent-worker.js";
import type { ReturnTarget } from "../../sdk/return-channel.js";
import type { PendingReturn } from "../store/return-channels.js";
import type { NotificationStatus, Store } from "../store/types.js";
import { currentReply } from "./return-reply.js";
import type { VerificationFollowUps } from "./verification-follow-up.js";

export const reportRequest = z.object({
  principal: PrincipalSchema, conversationRef: token, taskId: token,
}).strict();

export function returnTarget(row: PendingReturn): ReturnTarget {
  const { source, principalId, revision, conversationRef, taskId, attemptId, inputVersion, kind, deliveryId } = row;
  return Object.freeze({ source, principalId, revision, conversationRef, taskId, attemptId, inputVersion, kind, deliveryId });
}

// A summary or a delivery acknowledgement alone cannot prove the full report.
// Check the final verified attempt and the original artifact independently.
export function verifiedReport(store: Store, row: PendingReturn, followUps: VerificationFollowUps,
    status: NotificationStatus) {
  const target = returnTarget(row);
  const { taskId, attemptId, inputVersion } = target;
  const reply = currentReply(store, row, target, followUps, status);
  if (typeof reply !== "object" || reply.kind !== "result_ready") return;
  const task = store.getTask(taskId)!;
  if (followUps.enabled(taskId) && !followUps.verificationBound(task)) return;
  const context = JSON.parse(task.contextJson);
  const result = JSON.parse(store.getAttempt(attemptId)!.resultJson!);
  const expected = textArtifact(taskId, inputVersion, reply.conclusion, !!context.reworkPlan);
  const artifact = store.listArtifactsByTask(taskId).find(a => a.artifactId === expected.id);
  if (!isDeepStrictEqual(result.artifacts, [expected]) || !artifact ||
      artifact.taskId !== taskId || artifact.attemptId !== attemptId || artifact.kind !== expected.kind ||
      artifact.sha256 !== expected.sha256 || artifact.uri !== expected.uri) return;
  const version = context.agent.planVersion;
  const title = version ? checkedPlan(result.metadata?.agentPlan, version, context).goal : task.title;
  return { target, title, conclusion: reply.conclusion };
}
