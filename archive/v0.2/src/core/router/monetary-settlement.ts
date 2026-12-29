import { randomUUID } from "node:crypto";
import { MONETARY_MAX_RECEIPTS_PER_RESERVATION, monetarySha256,
  type MonetaryUsageVerificationResult } from "../../protocol/index.js";
import type { MonetaryBudgetSummary } from "../../sdk/types.js";
import type { AttemptStatus, ContinuationCallRecord, MonetaryAuthorizationRecord, MonetaryConflictRecord,
  MonetaryReservationRecord, Store } from "../store/types.js";
import { toMonetaryConflictSummary, toMonetaryReservationReceipt } from "./monetary-budget.js";

const FINAL_SETTLEABLE_WORKER_ATTEMPT_STATUSES = new Set<AttemptStatus>([
  "COMPLETED",
  "FAILED",
  "CANCELLED",
  "UNKNOWN",
  "NEEDS_RECONCILE",
]);
const FINAL_SETTLEABLE_CONTINUATION_CALL_STATES = new Set<ContinuationCallRecord["state"]>([
  "returned",
  "reconcile_pending",
  "rejected",
]);

// Both callers pin the historical authorization and trusted meter. Run inside
// their immediate transaction, including receipt uniqueness and the summary.
export function applyMonetaryUsageTx(
  db: Store, auth: MonetaryAuthorizationRecord, res: MonetaryReservationRecord,
  verification: MonetaryUsageVerificationResult, requestCostUnit: string | undefined,
  now: string, nowMs: number, summarize: () => MonetaryBudgetSummary,
): {
  outcome: "settled" | "settled_overrun" | "duplicate" | "provisional" | "indeterminate" | "conflict";
  reservation: ReturnType<typeof toMonetaryReservationReceipt>;
  summary: MonetaryBudgetSummary;
  conflict?: ReturnType<typeof toMonetaryConflictSummary>;
  schedule: boolean;
} {
  const store = db.monetaryBudget!;
  const { rootTaskId } = res;
  const latestAuth = store.getLatestAuthorization(rootTaskId);

  const recordConflict = (
    kind: MonetaryConflictRecord["kind"],
    detail: string,
    providerReceiptId: string | null,
    receiptSha256: string | null,
    incoming?: { actualAmount: number; costUnit: string; meteredAt: string },
  ) => {
    const existing = store.listConflicts(rootTaskId).find(
      (c) =>
        c.reservationId === res.reservationId &&
        c.kind === kind &&
        (receiptSha256 !== null ? c.receiptSha256 === receiptSha256 : c.receiptSha256 === null && c.detail === detail),
    );
    if (existing) {
      return toMonetaryConflictSummary(existing);
    }
    const conflict: MonetaryConflictRecord = {
      conflictId: "mconf_" + randomUUID().replace(/-/g, "").slice(0, 16),
      rootTaskId,
      reservationId: res.reservationId,
      kind,
      providerReceiptId,
      receiptSha256,
      incomingAmount: incoming?.actualAmount ?? null,
      incomingCostUnit: incoming?.costUnit ?? null,
      incomingMeteredAt: incoming?.meteredAt ?? null,
      detail,
      recordedAt: now,
      resolved: false,
    };
    store.insertConflict(conflict);
    return toMonetaryConflictSummary(conflict);
  };

  if (verification.status === "indeterminate") {
    if (res.status === "reserved") {
      store.markReservationReconcilePending(res.reservationId, verification.reason ?? "indeterminate_usage", now);
    }
    const updated = store.getReservation(res.reservationId)!;
    return {
      outcome: "indeterminate",
      reservation: toMonetaryReservationReceipt(updated),
      summary: summarize(),
      schedule: false,
    };
  }

  if (verification.status === "rejected") {
    if (res.status === "reserved") {
      store.markReservationReconcilePending(res.reservationId, "receipt_rejected", now);
    }
    const conflict = recordConflict("conflicting_receipt", verification.reason, null, null);
    const updated = store.getReservation(res.reservationId)!;
    return {
      outcome: "conflict",
      reservation: toMonetaryReservationReceipt(updated),
      summary: summarize(),
      conflict,
      schedule: false,
    };
  }

  const receiptSha256 = monetarySha256({
    providerReceiptId: verification.providerReceiptId,
    costUnit: verification.costUnit,
    actualAmount: verification.actualAmount,
    meteredAt: verification.meteredAt,
    final: verification.final,
  });

  const incomingEvidence = {
    actualAmount: verification.actualAmount,
    costUnit: verification.costUnit,
    meteredAt: verification.meteredAt,
  };

  if ((requestCostUnit && requestCostUnit !== res.costUnit) || verification.costUnit !== res.costUnit) {
    if (res.status === "reserved") {
      store.markReservationReconcilePending(res.reservationId, "monetary_currency_mismatch", now);
    }
    const conflict = recordConflict(
      "currency_mismatch",
      `expected ${res.costUnit}, received ${verification.costUnit}`,
      verification.providerReceiptId,
      receiptSha256,
      incomingEvidence,
    );
    const updated = store.getReservation(res.reservationId)!;
    return {
      outcome: "conflict",
      reservation: toMonetaryReservationReceipt(updated),
      summary: summarize(),
      conflict,
      schedule: false,
    };
  }

  if (res.operationKind === "worker_attempt" && !res.exposed) {
    const conflict = recordConflict(
      "conflicting_receipt",
      res.status === "cancelled_unexposed"
        ? "usage receipt reported for unexposed cancelled reservation"
        : "usage receipt reported for provably unexposed worker reservation",
      verification.providerReceiptId,
      receiptSha256,
      incomingEvidence,
    );
    return {
      outcome: "conflict",
      reservation: toMonetaryReservationReceipt(res),
      summary: summarize(),
      conflict,
      schedule: false,
    };
  }

  const knownById = store.getReceiptEvidence(res.reservationId, verification.providerReceiptId, verification.final);
  if (knownById) {
    if (knownById.receiptSha256 === receiptSha256) {
      return {
        outcome: verification.final || res.status === "settled" ? "duplicate" : "provisional",
        reservation: toMonetaryReservationReceipt(res),
        summary: summarize(),
        schedule: false,
      };
    }
    if (res.status === "reserved") {
      store.markReservationReconcilePending(res.reservationId, "conflicting_receipt_reuse", now);
    }
    const conflict = recordConflict(
      "conflicting_receipt",
      `conflicting receipt for providerReceiptId '${verification.providerReceiptId}' (previously verified=${knownById.actualAmount}, incoming=${verification.actualAmount})`,
      verification.providerReceiptId,
      receiptSha256,
      incomingEvidence,
    );
    const updated = store.getReservation(res.reservationId)!;
    return {
      outcome: "conflict",
      reservation: toMonetaryReservationReceipt(updated),
      summary: summarize(),
      conflict,
      schedule: false,
    };
  }

  const otherEvidence = store.findReceiptEvidenceByProviderId(rootTaskId, verification.providerReceiptId);
  if (otherEvidence && otherEvidence.reservationId !== res.reservationId) {
    if (res.status === "reserved") {
      store.markReservationReconcilePending(res.reservationId, "duplicate_provider_receipt", now);
    }
    const conflict = recordConflict(
      "duplicate_receipt",
      `providerReceiptId '${verification.providerReceiptId}' already recorded for reservation '${otherEvidence.reservationId}'`,
      verification.providerReceiptId,
      receiptSha256,
      incomingEvidence,
    );
    const updated = store.getReservation(res.reservationId)!;
    return {
      outcome: "conflict",
      reservation: toMonetaryReservationReceipt(updated),
      summary: summarize(),
      conflict,
      schedule: false,
    };
  }

  if (verification.final === false) {
    if (res.status === "settled") {
      const conflict = recordConflict(
        "conflicting_receipt",
        "provisional receipt received for already settled reservation",
        verification.providerReceiptId,
        receiptSha256,
        incomingEvidence,
      );
      return {
        outcome: "conflict",
        reservation: toMonetaryReservationReceipt(res),
        summary: summarize(),
        conflict,
        schedule: false,
      };
    }
    if (
      res.provisionalAmount !== null &&
      res.provisionalAmount === verification.actualAmount &&
      res.provisionalReceiptId === verification.providerReceiptId &&
      res.provisionalMeteredAt === verification.meteredAt
    ) {
      return {
        outcome: "provisional",
        reservation: toMonetaryReservationReceipt(res),
        summary: summarize(),
        schedule: false,
      };
    }
    if (
      res.provisionalReceiptId !== null &&
      res.provisionalReceiptId === verification.providerReceiptId
    ) {
      const conflict = recordConflict(
        "conflicting_receipt",
        `conflicting provisional receipt for providerReceiptId '${verification.providerReceiptId}'`,
        verification.providerReceiptId,
        receiptSha256,
        incomingEvidence,
      );
      return {
        outcome: "conflict",
        reservation: toMonetaryReservationReceipt(res),
        summary: summarize(),
        conflict,
        schedule: false,
      };
    }
    if (res.provisionalAmount !== null && verification.actualAmount < res.provisionalAmount) {
      const conflict = recordConflict(
        "conflicting_receipt",
        `provisional usage regression: incoming ${verification.actualAmount} is lower than previously verified ${res.provisionalAmount}`,
        verification.providerReceiptId,
        receiptSha256,
        incomingEvidence,
      );
      return {
        outcome: "conflict",
        reservation: toMonetaryReservationReceipt(res),
        summary: summarize(),
        conflict,
        schedule: false,
      };
    }
    if (store.countReceiptEvidence(res.reservationId) >= MONETARY_MAX_RECEIPTS_PER_RESERVATION) {
      if (res.status === "reserved") {
        store.markReservationReconcilePending(res.reservationId, "monetary_receipt_capacity_exceeded", now);
      }
      const conflict = recordConflict(
        "conflicting_receipt",
        `monetary receipt evidence capacity exceeded (max=${MONETARY_MAX_RECEIPTS_PER_RESERVATION})`,
        verification.providerReceiptId,
        receiptSha256,
        incomingEvidence,
      );
      const updated = store.getReservation(res.reservationId)!;
      return {
        outcome: "conflict",
        reservation: toMonetaryReservationReceipt(updated),
        summary: summarize(),
        conflict,
        schedule: false,
      };
    }
    const recorded = store.recordProvisionalUsage(res.reservationId, {
      provisionalAmount: verification.actualAmount,
      provisionalReceiptId: verification.providerReceiptId,
      provisionalMeteredAt: verification.meteredAt,
      updatedAt: now,
    });
    if (!recorded) {
      const current = store.getReservation(res.reservationId) ?? res;
      const conflict = recordConflict(
        "conflicting_receipt",
        `provisional usage regression: incoming ${verification.actualAmount} could not advance verified provisional ${current.provisionalAmount ?? "none"}`,
        verification.providerReceiptId,
        receiptSha256,
        incomingEvidence,
      );
      return {
        outcome: "conflict",
        reservation: toMonetaryReservationReceipt(current),
        summary: summarize(),
        conflict,
        schedule: false,
      };
    }
    store.insertReceiptEvidence({
      reservationId: res.reservationId,
      rootTaskId,
      providerReceiptId: verification.providerReceiptId,
      isFinal: false,
      receiptSha256,
      actualAmount: verification.actualAmount,
      costUnit: verification.costUnit,
      meteredAt: verification.meteredAt,
      recordedAt: now,
    });
    let conflict: ReturnType<typeof toMonetaryConflictSummary> | undefined;
    if (verification.actualAmount > res.reservedAmount) {
      conflict = recordConflict(
        "overrun",
        `provisional overrun: reported ${verification.actualAmount} exceeded reservation ${res.reservedAmount}`,
        verification.providerReceiptId,
        receiptSha256,
        incomingEvidence,
      );
    }
    const updated = store.getReservation(res.reservationId)!;
    return {
      outcome: "provisional",
      reservation: toMonetaryReservationReceipt(updated),
      summary: summarize(),
      ...(conflict ? { conflict } : {}),
      schedule: false,
    };
  }

  if (res.status !== "settled") {
    if (res.operationKind === "worker_attempt") {
      const att = db.getAttempt(res.operationId);
      if (!att || !FINAL_SETTLEABLE_WORKER_ATTEMPT_STATUSES.has(att.status)) {
        const conflict = recordConflict(
          "conflicting_receipt",
          `final receipt received while worker_attempt is in non-settleable state ${att?.status ?? "missing"}`,
          verification.providerReceiptId,
          receiptSha256,
          incomingEvidence,
        );
        return {
          outcome: "conflict",
          reservation: toMonetaryReservationReceipt(res),
          summary: summarize(),
          conflict,
          schedule: false,
        };
      }
    } else if (res.operationKind === "continuation_call") {
      const call = db.continuation?.getContinuationCall(res.operationId);
      if (!call || !FINAL_SETTLEABLE_CONTINUATION_CALL_STATES.has(call.state)) {
        const conflict = recordConflict(
          "conflicting_receipt",
          `final receipt received while continuation_call is in non-settleable state ${call?.state ?? "missing"}`,
          verification.providerReceiptId,
          receiptSha256,
          incomingEvidence,
        );
        return {
          outcome: "conflict",
          reservation: toMonetaryReservationReceipt(res),
          summary: summarize(),
          conflict,
          schedule: false,
        };
      }
    }
  }

  if (res.status === "settled") {
    if (res.receiptSha256 === receiptSha256 && res.providerReceiptId === verification.providerReceiptId) {
      return {
        outcome: "duplicate",
        reservation: toMonetaryReservationReceipt(res),
        summary: summarize(),
        schedule: false,
      };
    }
    const conflict = recordConflict(
      "conflicting_receipt",
      `conflicting receipt for already settled reservation (original=${res.actualAmount}, incoming=${verification.actualAmount})`,
      verification.providerReceiptId,
      receiptSha256,
      incomingEvidence,
    );
    return {
      outcome: "conflict",
      reservation: toMonetaryReservationReceipt(res),
      summary: summarize(),
      conflict,
      schedule: false,
    };
  }

  const otherSettled = store.findSettledByProviderReceipt(rootTaskId, verification.providerReceiptId);
  if (otherSettled && otherSettled.reservationId !== res.reservationId) {
    store.markReservationReconcilePending(res.reservationId, "duplicate_provider_receipt", now);
    const conflict = recordConflict(
      "duplicate_receipt",
      `providerReceiptId '${verification.providerReceiptId}' already settled reservation '${otherSettled.reservationId}'`,
      verification.providerReceiptId,
      receiptSha256,
      incomingEvidence,
    );
    const updated = store.getReservation(res.reservationId)!;
    return {
      outcome: "conflict",
      reservation: toMonetaryReservationReceipt(updated),
      summary: summarize(),
      conflict,
      schedule: false,
    };
  }

  if (res.provisionalAmount !== null && verification.actualAmount < res.provisionalAmount) {
    if (res.status === "reserved") {
      store.markReservationReconcilePending(
        res.reservationId,
        "conflicting_final_usage_below_provisional",
        now,
      );
    }
    const conflict = recordConflict(
      "conflicting_receipt",
      `final usage regression: final ${verification.actualAmount} is lower than previously verified provisional ${res.provisionalAmount}`,
      verification.providerReceiptId,
      receiptSha256,
      incomingEvidence,
    );
    const updated = store.getReservation(res.reservationId)!;
    return {
      outcome: "conflict",
      reservation: toMonetaryReservationReceipt(updated),
      summary: summarize(),
      conflict,
      schedule: false,
    };
  }

  if (store.countReceiptEvidence(res.reservationId) >= MONETARY_MAX_RECEIPTS_PER_RESERVATION) {
    if (res.status === "reserved") {
      store.markReservationReconcilePending(res.reservationId, "monetary_receipt_capacity_exceeded", now);
    }
    const conflict = recordConflict(
      "conflicting_receipt",
      `monetary receipt evidence capacity exceeded (max=${MONETARY_MAX_RECEIPTS_PER_RESERVATION})`,
      verification.providerReceiptId,
      receiptSha256,
      incomingEvidence,
    );
    const updated = store.getReservation(res.reservationId)!;
    return {
      outcome: "conflict",
      reservation: toMonetaryReservationReceipt(updated),
      summary: summarize(),
      conflict,
      schedule: false,
    };
  }

  const overrunAmount = Math.max(0, verification.actualAmount - res.reservedAmount);
  const lateAfterExpiry = nowMs >= Date.parse(res.expiresAt);
  const lateAfterRevocation = auth.status === "revoked" || latestAuth?.status === "revoked";

  const settledOk = store.settleReservation(res.reservationId, {
    actualAmount: verification.actualAmount,
    overrunAmount,
    providerReceiptId: verification.providerReceiptId,
    receiptSha256,
    meteredAt: verification.meteredAt,
    settledAt: now,
    lateAfterExpiry,
    lateAfterRevocation,
  });
  if (!settledOk) {
    const current = store.getReservation(res.reservationId) ?? res;
    if (current.status === "reserved") {
      store.markReservationReconcilePending(
        current.reservationId,
        "conflicting_final_usage_below_provisional",
        now,
      );
    }
    const conflict = recordConflict(
      "conflicting_receipt",
      `final usage regression: final ${verification.actualAmount} could not settle below verified provisional ${current.provisionalAmount ?? "none"}`,
      verification.providerReceiptId,
      receiptSha256,
      incomingEvidence,
    );
    const updated = store.getReservation(res.reservationId) ?? current;
    return {
      outcome: "conflict",
      reservation: toMonetaryReservationReceipt(updated),
      summary: summarize(),
      conflict,
      schedule: false,
    };
  }
  store.insertReceiptEvidence({
    reservationId: res.reservationId,
    rootTaskId,
    providerReceiptId: verification.providerReceiptId,
    isFinal: true,
    receiptSha256,
    actualAmount: verification.actualAmount,
    costUnit: verification.costUnit,
    meteredAt: verification.meteredAt,
    recordedAt: now,
  });

  let conflict: ReturnType<typeof toMonetaryConflictSummary> | undefined;
  if (overrunAmount > 0) {
    conflict = recordConflict(
      "overrun",
      `provider overrun: actual ${verification.actualAmount} exceeded reservation ${res.reservedAmount} by ${overrunAmount}`,
      verification.providerReceiptId,
      receiptSha256,
      incomingEvidence,
    );
  }

  const updated = store.getReservation(res.reservationId)!;
  const summary = summarize();
  return {
    outcome: overrunAmount > 0 ? "settled_overrun" : "settled",
    reservation: toMonetaryReservationReceipt(updated),
    summary,
    ...(conflict ? { conflict } : {}),
    schedule: overrunAmount === 0 && summary.blockers.length === 0,
  };
}
