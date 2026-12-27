// The test harness supplies a stable allowance window and keeps the synthetic
// meter's delayed receipt in memory across a complete Host and Worker restart.
import assert from "node:assert/strict";
import { openAgentAllowance } from "axon/sdk";

const { MODE, CAP, EXPIRY, HOURS_READER, RECEIPT, WHEN } = process.env;
if (!EXPIRY) throw Error("Use run-roles.mjs");
/** @type {Map<string,string>} */
const receipts = new Map();
if (RECEIPT && WHEN) receipts.set(RECEIPT, WHEN);
export const slow = MODE === "slow";
const unit = "UNIT", approved = { assessment: "desk:a1", planner: "agenda:p1", reader: "search:r1", verifier: "audit:v1" };
const tariff = new Map([["desk:a1", 1], ["agenda:p1", 2], ["search:r1", 3], ["audit:v1", 4]]);
export const plannerSchedule = { quietMs: 50, maxWaitMs: 150 };
export const allowance = openAgentAllowance({
  database: "roles.db", authorizationId: "weekend", agent: "hours", scope: "hours",
  principalId: HOURS_READER, costUnit: unit, capAmount: Number(CAP), expiresAt: EXPIRY,
  profiles: {
    assessment: { provider: "desk", revision: "a1" }, planner: { provider: "agenda", revision: "p1" },
    reader: slow ? "local" : { provider: "search", revision: "r1" },
    verifier: slow ? "local" : { provider: "audit", revision: "v1" },
  },
  authorize: ({ role, provider, revision }) => approved[role] === provider + ":" + revision,
  meter: {
    id: "tariff", revision: "m1",
    quote({ role, provider, revision }) {
      const amount = tariff.get(provider + ":" + revision);
      if (!amount || (MODE === "missing" && role === "planner")) return;
      if (role === "assessment") process.send?.({ event: "quoted" });
      return { costUnit: unit, maxAmount: slow && role === "assessment" ? 3 : amount };
    },
    lookup({ role, provider, revision, operationId }) {
      const meteredAt = receipts.get(operationId), actualAmount = tariff.get(provider + ":" + revision);
      if (!meteredAt || !actualAmount) return;
      if (MODE === "lost" && role === "planner" && RECEIPT !== operationId) {
        process.send?.({ event: "delayed", operationId, meteredAt });
        return;
      }
      return { operationId, status: "verified", final: true, costUnit: unit, actualAmount,
        providerReceiptId: operationId, meteredAt };
    },
  },
});

/** @param {string} role @param {string | undefined} operationId @param {unknown} receiver @param {IArguments} args */
export function invoked(role, operationId, receiver, args) {
  assert.equal(receiver, undefined);
  assert.doesNotMatch(JSON.stringify(args), /conversationRef|private-room|private-reader|principalId|allowance|deliver/);
  assert.equal(!!operationId, !(slow && (role === "verifier" || role === "reader")));
  process.send?.({ event: role, operationId });
  return () => { if (operationId) receipts.set(operationId, new Date().toISOString()); };
}
