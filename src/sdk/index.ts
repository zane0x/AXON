export * from "./types.js";
export { createActionableNotificationPolicy } from "./notification-policy.js";
export { inspectTaskAttention, type TaskAttention } from "./task-attention.js";
import type { AxonPlugin } from "./types.js";

/**
 * Helper to define a typed Router-side AXON plugin.
 */
export function definePlugin(plugin: AxonPlugin): AxonPlugin {
  return plugin;
}

export * from "./conversation.js";
export { SqliteConversationJournal } from "./conversation-journal.js";
export * from "./scoped-input-adapter.js";
export * from "./event-triage.js";
export type * from "./progress-observer.js";
export { observeTaskProgress } from "./progress-observer.js";
export * from "./return-channel.js";
export { deriveReturnEventId } from "./return-keys.js";
export { defineReturnCommands, type ReturnCommand, type ReturnCommandOptions } from "./return-commands.js";

export * from "./scoped-conversation.js";
export type * from "./super-agent-intake.js";
export { createSuperAgentIntake, deriveSuperAgentScopedKeys, readSuperAgentInboundEnvelope } from "./super-agent-intake.js";
export type * from "./agent-attention.js";
export * from "./agent-day.js";
export type * from "./agent-alerts.js";
export { privateAgentDelivery, selectDigestItem } from "./agent-attention.js";
export type { AgentExecutionProgress, AgentProgressPoint, AgentHostProgress, AgentWorkerProgress } from "./agent-scan.js";
export type { AgentConversation, AgentConversationView, AgentConversationProposal,
  AgentConversationReply, AgentConversationTarget } from "./agent-conversation.js";
export type { AgentOriginal, AgentBrief, AgentMemory, AgentMemoryOptions, AgentSummaryInput } from "./agent-memory.js";
export type { AgentSuccessor } from "./agent-successor.js";
export type { AgentRequestRef, AgentSubscription, AgentSurface, AgentObservationSource, AgentSourceHostOptions } from "./agent-sources.js";
export type { AgentTransferInbox, AgentTransferPolicy, AgentTransferRequest } from "./agent-transfers.js";
export { observationSnapshotId, type AgentObservationSnapshot, type AgentObservationWait } from "./agent-observation-snapshot.js";
export type { AgentObservation, AgentPrevious, AgentRevision, AgentPlanningInput, AgentPlanner } from "./agent-planning.js";
export type { AgentAction, AgentMessage, AgentReceipt, AgentReceive, AgentSource, AgentPlan, AgentJob,
  AgentExecution, AgentContinuation, AgentConnection, SuperAgentOptions, SuperAgentCommands, SuperAgent,
  SuperAgentHost, SuperAgentHostOptions } from "./super-agent.js";
export type { AmendmentAction } from "./agent-turn.js";
export { defineSuperAgent, defineSuperAgentHost } from "./super-agent.js";
export { defineSuperAgentWorker, type SuperAgentWorkerOptions } from "./agent-execution.js";
export { openAgentAllowance, type AgentAllowance, type AgentAllowanceOptions, type AgentRoleCall } from "./agent-allowance.js";
export type { AgentPlannerSchedule } from "./agent-schedule.js";
export { defineAgentSnapshotReader, type AgentSnapshotReaderOptions,
  defineAgentReader, defineAgentReadTool, defineAgentReaderProgress, type AgentReaderOptions, type AgentReader,
  type AgentReadTool, type AgentReadToolOptions } from "./agent-reader.js";
export { AgentReaderError, type AgentReaderErrorCode, type AgentReaderView,
  type AgentReaderProposal, type AgentReadFact } from "./agent-reader-contract.js";
