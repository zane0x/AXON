import type { MonetaryStrategyMaxSpend } from "../../protocol/index.js";
import type {
  MonetaryAuthorizationView,
  MonetaryBudgetRecoveryAction,
  MonetaryBudgetSummary,
  MonetaryConflictSummary,
  MonetaryReservationReceipt,
} from "../../sdk/index.js";
import type {
  MonetaryAuthorizationRecord,
  MonetaryConflictRecord,
  MonetaryReservationRecord,
} from "../store/types.js";

export function parseStrategyMaxSpend(raw: string | null): MonetaryStrategyMaxSpend | undefined {
  if (!raw) return undefined;
  try {
    const parsed = JSON.parse(raw) as unknown;
    if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) return undefined;
    return parsed as MonetaryStrategyMaxSpend;
  } catch {
    return undefined;
  }
}

export function toMonetaryAuthorizationView(
  record: MonetaryAuthorizationRecord,
): MonetaryAuthorizationView {
  const strategyMaxSpend = parseStrategyMaxSpend(record.strategyMaxSpendJson);
  return {
    rootTaskId: record.rootTaskId,
    version: record.version,
    authorizationId: record.authorizationId,
    principalId: record.principalId,
    costUnit: record.costUnit,
    capAmount: record.capAmount,
    expiresAt: record.expiresAt,
    meteringAdapter: record.meteringAdapter,
    meteringPrincipalId: record.meteringPrincipalId,
    meteringRevision: record.meteringRevision,
    ...(record.defaultAttemptMaxSpend !== null
      ? { defaultAttemptMaxSpend: record.defaultAttemptMaxSpend }
      : {}),
    ...(record.continuationCallMaxSpend !== null
      ? { continuationCallMaxSpend: record.continuationCallMaxSpend }
      : {}),
    ...(strategyMaxSpend !== undefined ? { strategyMaxSpend } : {}),
    status: record.status,
    goalDigest: record.goalDigest,
    scopeDigest: record.scopeDigest,
    issuedAt: record.issuedAt,
    issuedBy: record.issuedBy,
    ...(record.reason !== null ? { reason: record.reason } : {}),
    ...(record.revokedAt !== null ? { revokedAt: record.revokedAt } : {}),
    ...(record.revokedBy !== null ? { revokedBy: record.revokedBy } : {}),
    ...(record.revokeReason !== null ? { revokeReason: record.revokeReason } : {}),
    ...(record.revokeDecisionRef !== null ? { revokeDecisionRef: record.revokeDecisionRef } : {}),
  };
}

export function toMonetaryReservationReceipt(
  record: MonetaryReservationRecord,
): MonetaryReservationReceipt {
  return {
    reservationId: record.reservationId,
    rootTaskId: record.rootTaskId,
    taskId: record.taskId,
    operationKind: record.operationKind,
    operationId: record.operationId,
    inputVersion: record.inputVersion,
    authorizationId: record.authorizationId,
    authorizationVersion: record.authorizationVersion,
    costUnit: record.costUnit,
    reservedAmount: record.reservedAmount,
    status: record.status,
    exposed: record.exposed,
    reservedAt: record.reservedAt,
    expiresAt: record.expiresAt,
    ...(record.actualAmount !== null ? { actualAmount: record.actualAmount } : {}),
    ...(record.overrunAmount !== null ? { overrunAmount: record.overrunAmount } : {}),
    ...(record.providerReceiptId !== null ? { providerReceiptId: record.providerReceiptId } : {}),
    ...(record.meteredAt !== null ? { meteredAt: record.meteredAt } : {}),
    ...(record.settledAt !== null ? { settledAt: record.settledAt } : {}),
    ...(record.provisionalAmount !== null ? { provisionalAmount: record.provisionalAmount } : {}),
    ...(record.provisionalReceiptId !== null ? { provisionalReceiptId: record.provisionalReceiptId } : {}),
    ...(record.provisionalMeteredAt !== null ? { provisionalMeteredAt: record.provisionalMeteredAt } : {}),
    ...(record.lateAfterExpiry ? { lateAfterExpiry: true } : {}),
    ...(record.lateAfterRevocation ? { lateAfterRevocation: true } : {}),
    ...(record.pendingReason !== null ? { pendingReason: record.pendingReason } : {}),
  };
}

export function toMonetaryConflictSummary(
  record: MonetaryConflictRecord,
): MonetaryConflictSummary {
  return {
    conflictId: record.conflictId,
    reservationId: record.reservationId,
    kind: record.kind,
    ...(record.providerReceiptId !== null ? { providerReceiptId: record.providerReceiptId } : {}),
    ...(record.incomingAmount !== null ? { incomingAmount: record.incomingAmount } : {}),
    ...(record.incomingCostUnit !== null ? { incomingCostUnit: record.incomingCostUnit } : {}),
    ...(record.incomingMeteredAt !== null ? { incomingMeteredAt: record.incomingMeteredAt } : {}),
    detail: record.detail,
    recordedAt: record.recordedAt,
    resolved: record.resolved,
  };
}

export function computeMonetaryBudgetSummary(
  auth: MonetaryAuthorizationRecord,
  reservations: readonly MonetaryReservationRecord[],
  conflicts: readonly MonetaryConflictRecord[],
  blockers: readonly string[],
  observedAt: string,
): MonetaryBudgetSummary {
  let actualAmount = 0;
  let outstandingAmount = 0;
  let overrunAmount = 0;
  const reconcilePendingIds: string[] = [];

  for (const res of reservations) {
    if (res.status === "settled") {
      actualAmount += res.actualAmount ?? 0;
      overrunAmount += res.overrunAmount ?? 0;
    } else if (res.status === "reserved" || res.status === "reconcile_pending") {
      outstandingAmount += res.reservedAmount;
      if (res.status === "reconcile_pending") {
        reconcilePendingIds.push(res.reservationId);
      }
    }
  }

  const unresolvedConflicts = conflicts.filter((c) => !c.resolved);
  const unblockedHeadroom = Math.max(0, auth.capAmount - actualAmount - outstandingAmount);
  const availableAmount = blockers.length > 0 ? 0 : unblockedHeadroom;
  const strategyMaxSpend = parseStrategyMaxSpend(auth.strategyMaxSpendJson);

  let action: MonetaryBudgetRecoveryAction | undefined;
  if (unresolvedConflicts.length > 0) {
    const primaryKind = unresolvedConflicts[0].kind;
    action = {
      kind: "resolve_monetary_conflict",
      reason: primaryKind,
      conflictIds: unresolvedConflicts.map((c) => c.conflictId),
    };
  } else if (reconcilePendingIds.length > 0) {
    action = {
      kind: "reconcile_monetary_usage",
      reason: "indeterminate_usage",
      reservationIds: reconcilePendingIds,
    };
  } else if (blockers.includes("monetary_authorization_revoked")) {
    action = { kind: "review_monetary_authorization", reason: "revoked" };
  } else if (blockers.includes("monetary_authorization_stale")) {
    action = { kind: "review_monetary_authorization", reason: "stale" };
  } else if (blockers.includes("monetary_meter_missing")) {
    action = { kind: "review_monetary_authorization", reason: "missing_meter" };
  } else if (blockers.includes("monetary_authorization_expired")) {
    action = { kind: "review_monetary_authorization", reason: "expired" };
  } else if (unblockedHeadroom === 0 && outstandingAmount > 0) {
    action = { kind: "await_settlement", reason: "outstanding_reservations" };
  } else if (unblockedHeadroom === 0) {
    action = { kind: "review_monetary_authorization", reason: "cap_exhausted" };
  }

  return {
    rootTaskId: auth.rootTaskId,
    authorizationId: auth.authorizationId,
    authorizationVersion: auth.version,
    authorizationStatus: auth.status,
    costUnit: auth.costUnit,
    capAmount: auth.capAmount,
    actualAmount,
    outstandingAmount,
    overrunAmount,
    availableAmount,
    expiresAt: auth.expiresAt,
    meteringAdapter: auth.meteringAdapter,
    meteringPrincipalId: auth.meteringPrincipalId,
    reconcilePendingCount: reconcilePendingIds.length,
    unresolvedConflictCount: unresolvedConflicts.length,
    blockers: [...blockers],
    ...(action ? { recovery: { action, observedAt } } : {}),
    ...(auth.defaultAttemptMaxSpend !== null
      ? { defaultAttemptMaxSpend: auth.defaultAttemptMaxSpend }
      : {}),
    ...(auth.continuationCallMaxSpend !== null
      ? { continuationCallMaxSpend: auth.continuationCallMaxSpend }
      : {}),
    ...(strategyMaxSpend !== undefined ? { strategyMaxSpend } : {}),
  };
}

/** Private callbacks and continuations cross their effect boundary on commit. */
export function exposedReservation(auth: MonetaryAuthorizationRecord, reservationId: string, taskId: string,
    operationKind: MonetaryReservationRecord["operationKind"], operationId: string, inputVersion: number,
    maxAmount: number, now: string, requestSha256: string): MonetaryReservationRecord {
  const { rootTaskId } = auth;
  return {
    reservationId,
    rootTaskId,
    taskId,
    operationKind,
    operationId,
    requestSha256,
    inputVersion,
    authorizationId: auth.authorizationId,
    authorizationVersion: auth.version,
    costUnit: auth.costUnit,
    reservedAmount: maxAmount,
    status: "reserved",
    exposed: true,
    reservedAt: now,
    expiresAt: auth.expiresAt,
    actualAmount: null,
    overrunAmount: null,
    providerReceiptId: null,
    receiptSha256: null,
    meteredAt: null,
    settledAt: null,
    provisionalAmount: null,
    provisionalReceiptId: null,
    provisionalMeteredAt: null,
    lateAfterExpiry: false,
    lateAfterRevocation: false,
    pendingReason: null,
    updatedAt: now,
  };
}
