import { randomUUID } from "node:crypto";
import { z } from "zod";
import { MonetaryIdentifierSchema as id, MonetaryCostUnitSchema, MonetaryMinorAmountSchema,
  MonetaryIsoTimestampSchema, MonetaryMaxSpendSpecSchema, MonetaryUsageVerificationResultSchema,
  monetarySha256, type MonetaryMaxSpendSpec, type MonetaryUsageVerificationResult } from "../protocol/index.js";
import { computeMonetaryBudgetSummary, exposedReservation, toMonetaryReservationReceipt } from "../core/router/monetary-budget.js";
import { applyMonetaryUsageTx } from "../core/router/monetary-settlement.js";
import { SqliteStore } from "../core/store/sqlite-store.js";
import type { MonetaryBudgetSummary, MonetaryReservationReceipt } from "./types.js";
import { plain, token } from "./return-keys.js";

const profile = z.union([z.literal("local"), z.object({ provider: id, revision: id }).strict()]);
const profiles = z.object({ assessment: profile, planner: profile, reader: profile, verifier: profile }).strict();
const windowSpec = z.object({
  authorizationId: id, agent: token, scope: token, profiles,
  costUnit: MonetaryCostUnitSchema, capAmount: MonetaryMinorAmountSchema, expiresAt: MonetaryIsoTimestampSchema,
  meterId: id, meterRevision: id,
}).strict();
type Profiles = Readonly<Record<"assessment" | "planner" | "reader" | "verifier",
  "local" | { readonly provider: string; readonly revision: string }>>;

export interface AgentRoleCall {
  readonly role: keyof Profiles;
  readonly provider: string;
  readonly revision: string;
  readonly operationId: string;
  readonly inputVersion: number;
}

export interface AgentAllowanceOptions {
  /** Host-owned persistent SQLite file shared by the trusted local adapters. */
  readonly database: string;
  /** Only the host may initialize a window. Omit on the attaching Worker. */
  readonly principalId?: string;
  readonly agent: string;
  readonly scope: string;
  readonly authorizationId: string;
  readonly capAmount: number;
  readonly costUnit: string;
  readonly expiresAt: string;
  readonly profiles: Profiles;
  /** Synchronous live role grant. Never delegated to the model. */
  authorize(call: AgentRoleCall): boolean;
  readonly meter: {
    readonly id: string;
    readonly revision: string;
    quote(call: AgentRoleCall): MonetaryMaxSpendSpec | undefined;
    /** Independent evidence for exactly this operation, including on restart. */
    lookup(call: AgentRoleCall): (MonetaryUsageVerificationResult & { operationId: string }) | undefined;
  };
}

export interface AgentAllowance {
  summary(): MonetaryBudgetSummary;
  reservations(): MonetaryReservationReceipt[];
  reconcile(operationId: string): void;
  revoke(): void;
  close(): void;
}

interface Operation {
  key: string;
  inputVersion: number;
  scope: string;
  input: unknown;
  turn?: number;
}

export interface RoleGate {
  readonly binding: string;
  readonly scope: string;
  readonly meteredReader: boolean;
  invoke<T>(role: keyof Profiles, operation: Operation, signal: AbortSignal | undefined,
    callback: (operationId?: string) => T | Promise<T>): Promise<T>;
}

// The public handle cannot be replaced with a structurally similar pass-through.
const gates = new WeakMap<AgentAllowance, RoleGate & { agent: string; principalId?: string }>();
export function bindAllowance(allowance: AgentAllowance | undefined, agent: string,
    target: { principalId: string } | { scope: string }): RoleGate | undefined {
  if (allowance === undefined) return;
  const gate = gates.get(allowance);
  if (!gate || gate.agent !== agent || ("principalId" in target
    ? target.principalId !== gate.principalId : gate.scope !== target.scope)) throw Error("Allowance binding mismatch");
  const host = "principalId" in target;
  const { scope, binding, meteredReader } = gate;
  return {
    scope, binding, meteredReader,
    async invoke(role, operation, signal, callback) {
      if (host !== (role === "assessment" || role === "verifier")) throw Error("Wrong role owner");
      return gate.invoke(role, operation, signal, callback);
    },
  };
}

/** Open one immutable allowance. No model callbacks, polling or retries on open. */
export function openAgentAllowance(options: AgentAllowanceOptions): AgentAllowance {
  const { database, principalId, agent, scope, authorizationId, capAmount, costUnit, expiresAt, meter } = options;
  if (token.parse(database) === ":memory:") throw Error("Persistent allowance storage required");
  plain(options.profiles);
  const spec = windowSpec.parse({ agent, scope, authorizationId, capAmount, costUnit, expiresAt,
    profiles: options.profiles, meterId: meter.id, meterRevision: meter.revision });
  const { verifier } = spec.profiles;
  for (const [role, value] of Object.entries(spec.profiles)) {
    if (value !== "local" && (value.provider === spec.meterId || (role !== "verifier" &&
        verifier !== "local" && value.provider === verifier.provider))) throw Error("Independent meter and verifier required");
  }
  const authorize = options.authorize.bind(options);
  const { quote, lookup } = meter;
  const currentMeter = () => meter.id === spec.meterId && meter.revision === spec.meterRevision &&
    meter.quote === quote && meter.lookup === lookup;
  if (typeof quote !== "function" || typeof lookup !== "function") throw Error("Trusted meter required");
  const reader = principalId === undefined ? undefined : monetarySha256(["reader", token.parse(principalId)]);
  const root = "agent:" + monetarySha256(authorizationId);
  const db = new SqliteStore(database);
  const store = db.monetaryBudget;
  const started = performance.now(), wall = Date.now();
  const now = () => store.observeClock(root, Math.max(Date.now(), wall + Math.floor(performance.now() - started)));
  const iso = (ms: number) => new Date(ms).toISOString();

  // Never derive a new budget key from a changed tier, tariff, clock or reader.
  function openWindow() {
    const time = now();
    const existing = store.getLatestAuthorization(root);
    const owner = reader ?? existing?.principalId;
    if (!owner) throw Error("Host allowance not initialized");
    const windowId = existing?.idempotencyKey ?? randomUUID();
    const binding = monetarySha256([spec, owner, windowId]);
    if (existing) {
      if (existing.requestSha256 !== binding) throw Error("Allowance configuration changed");
      return binding;
    }
    store.insertAuthorization({
      rootTaskId: root, version: 1, authorizationId, idempotencyKey: windowId, requestSha256: binding,
      principalId: owner, costUnit, capAmount, expiresAt: spec.expiresAt, meteringAdapter: spec.meterId,
      meteringPrincipalId: spec.meterId, meteringRevision: spec.meterRevision,
      defaultAttemptMaxSpend: null, continuationCallMaxSpend: null, strategyMaxSpendJson: null,
      status: "active", goalDigest: monetarySha256([agent, spec.profiles]), scopeDigest: monetarySha256(scope),
      issuedAt: iso(time), issuedBy: owner, reason: null, revokedAt: null, revokedBy: null,
      revokeReason: null, revokeDecisionRef: null, revokeIdempotencyKey: null, revokeRequestSha256: null,
    });
    return binding;
  }
  let binding: string;
  try { binding = store.transaction(openWindow); }
  catch (error) { db.close(); throw error; }

  function authorization() {
    const auth = store.getLatestAuthorization(root);
    if (!auth || auth.requestSha256 !== binding) throw Error("Stale allowance");
    return auth;
  }

  function summary() {
    const auth = authorization(), time = now(), conflicts = store.listConflicts(root);
    const blockers: string[] = [];
    if (auth.status !== "active") blockers.push("monetary_authorization_revoked");
    if (time >= Date.parse(auth.expiresAt)) blockers.push("monetary_authorization_expired");
    if (!currentMeter()) blockers.push("monetary_meter_missing");
    if (conflicts.some(c => !c.resolved)) blockers.push("monetary_conflict_unresolved");
    return computeMonetaryBudgetSummary(auth, store.listReservations(root), conflicts, blockers, iso(time));
  }

  function describe(role: keyof Profiles, operationId: string, inputVersion: number): AgentRoleCall {
    const value = spec.profiles[role];
    if (!value || value === "local") throw Error("Not a metered role");
    return Object.freeze({ role, ...value, operationId, inputVersion });
  }

  function evidence(call: AgentRoleCall): MonetaryUsageVerificationResult {
    try {
      const raw = currentMeter() && lookup.call(meter, call);
      if (raw && currentMeter()) {
        plain(raw);
        const { operationId, ...result } = raw;
        if (operationId === call.operationId) {
          const proof = MonetaryUsageVerificationResultSchema.parse(result);
          // Do not persist adapter diagnostics or provider output.
          if (proof.status === "verified") return proof;
          if (proof.status === "rejected") return { status: "rejected", reason: "receipt_rejected" };
        }
      }
    } catch { /* A missing or unreadable receipt cannot release any capacity. */ }
    return { status: "indeterminate" };
  }

  const find = (key: string) => store.getReservationByOperation(root, "agent_call", key);
  function settle(call: AgentRoleCall) {
    const result = evidence(call);
    return store.transaction(() => {
      const auth = authorization(), res = find(call.operationId);
      if (!res || res.authorizationVersion !== auth.version || res.authorizationId !== auth.authorizationId ||
          res.costUnit !== auth.costUnit || !res.exposed) throw Error("Unknown reservation");
      const time = now();
      return applyMonetaryUsageTx(db, auth, res, result, costUnit, iso(time), time, summary);
    });
  }

  async function invoke<T>(role: keyof Profiles, operation: Operation, signal: AbortSignal | undefined,
      callback: (operationId?: string) => T | Promise<T>): Promise<T> {
    signal?.throwIfAborted();
    if (operation.scope !== scope) throw Error("Outside allowance scope");
    if (spec.profiles[role] === "local") return callback();
    const { key, inputVersion, turn } = operation;
    // One slot per logical action, even when a replay changes its proposed input.
    const task = monetarySha256([binding, key]);
    const operationId = role + ":" + monetarySha256([task, role, inputVersion, turn ?? 0]);
    const call = describe(role, operationId, inputVersion);
    if (authorize(call) !== true || !currentMeter()) throw Error("Role unavailable");
    const raw = quote.call(meter, call);
    plain(raw);
    const rate = MonetaryMaxSpendSpecSchema.parse(raw);
    if (rate.costUnit !== costUnit) throw Error("Wrong tariff unit");
    const digest = monetarySha256([call, rate, operation.input], 2 * 1024 * 1024);
    if (authorize(call) !== true) throw Error("Role revoked");
    signal?.throwIfAborted();
    const reserved = store.transaction(() => {
      const live = summary();
      if (live.availableAmount < rate.maxAmount || find(operationId)) return false;
      store.insertReservation(exposedReservation(authorization(), "role:" + randomUUID(), task,
        "agent_call", operationId, inputVersion, rate.maxAmount, iso(store.getClock(root)), digest));
      return true;
    });
    if (!reserved) throw Error("Role reservation unavailable");
    // No asynchronous gap before the actual callback. Its promise, never a
    // race with cancellation, owns the reservation until a final meter proof.
    let value: T;
    try { value = await callback(operationId); }
    catch (error) { settle(call); throw error; }
    const receipt = settle(call);
    signal?.throwIfAborted();
    if (receipt.reservation.status !== "settled" || receipt.summary.blockers.length || authorize(call) !== true) {
      throw Error("Role usage unconfirmed");
    }
    return value;
  }

  const handle: AgentAllowance = Object.freeze({
    summary: () => store.transaction(summary),
    reservations: () => store.listReservations(root).map(toMonetaryReservationReceipt),
    reconcile(operationId: string) {
      const res = find(id.parse(operationId));
      if (!res) throw Error("Unknown operation");
      if (res.status === "settled") return;
      const role = operationId.split(":")[0] as keyof Profiles;
      settle(describe(role, operationId, res.inputVersion));
    },
    revoke() {
      store.transaction(() => {
        const auth = authorization();
        store.revokeAuthorization(root, auth.version, {
          revokedAt: iso(now()), revokedBy: auth.principalId, revokeReason: "Host revoked allowance",
          revokeDecisionRef: binding, revokeIdempotencyKey: authorizationId, revokeRequestSha256: binding,
        });
      });
    },
    close: () => db.close(),
  });
  gates.set(handle, { agent, scope, principalId, binding, meteredReader: spec.profiles.reader !== "local", invoke });
  return handle;
}
