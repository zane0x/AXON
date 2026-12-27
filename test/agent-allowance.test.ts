import { describe, expect, it, onTestFinished, vi } from "vitest";
import { bindAllowance, openAgentAllowance, type AgentAllowanceOptions,
  type AgentRoleCall } from "../src/sdk/agent-allowance.js";
import { createTempDbPath } from "./helpers.js";

const request = (key: string) => ({ key, inputVersion: 1, input: { text: "Saturday?" }, scope: "hours" });
const signal = new AbortController().signal;
const receipt = ({ operationId }: AgentRoleCall) => ({ operationId, status: "verified" as const,
  costUnit: "UNIT", providerReceiptId: operationId, actualAmount: 2, final: true, meteredAt: new Date().toISOString() });

function fixture(capAmount = 2) {
  const tmp = createTempDbPath();
  const quote = vi.fn<AgentAllowanceOptions["meter"]["quote"]>(() => ({ costUnit: "UNIT", maxAmount: 2 }));
  const lookup = vi.fn<AgentAllowanceOptions["meter"]["lookup"]>(receipt);
  const authorize = vi.fn((_call: AgentRoleCall) => true);
  const options: AgentAllowanceOptions = {
    database: tmp.dbPath, authorizationId: "weekend", agent: "hours", scope: "hours", principalId: "pat",
    capAmount, costUnit: "UNIT", expiresAt: new Date(Date.now() + 60_000).toISOString(),
    profiles: { assessment: { provider: "intake", revision: "v1" }, planner: { provider: "plan", revision: "v2" },
      reader: { provider: "research", revision: "v1" }, verifier: "local" },
    authorize, meter: { id: "tariff", revision: "m1", quote, lookup },
  };
  const handles = new Set<ReturnType<typeof openAgentAllowance>>();
  onTestFinished(() => {
    for (const h of handles) h.close();
    tmp.cleanup();
  });
  function open(change: Partial<AgentAllowanceOptions> = {}) {
    const h = openAgentAllowance({ ...options, ...change });
    handles.add(h);
    return h;
  }
  const host = open();
  const worker = () => bindAllowance(open({ principalId: undefined }), "hours", { scope: "hours" })!;
  const invoke = vi.fn((_id?: string) => "result");
  return { options, host, open, worker, quote, lookup, authorize, invoke,
    close() { for (const h of handles) h.close(); handles.clear(); } };
}

describe("shared private role allowance", () => {
  it("keeps a slow call charged against competing jobs until its actual return after abort", async () => {
    const { worker, host, invoke, quote, lookup } = fixture();
    const first = worker(), second = worker(), stop = new AbortController();
    let release!: () => void;
    const pending = first.invoke("planner", request("a"), stop.signal, async () => {
      await new Promise<void>(resolve => { release = resolve; });
      return "stale";
    });
    expect(release).toBeTypeOf("function");
    stop.abort();
    await expect(second.invoke("planner", request("a"), signal, invoke)).rejects.toThrow();
    await expect(second.invoke("planner", request("b"), signal, invoke)).rejects.toThrow();
    expect(invoke).not.toHaveBeenCalled();
    expect(host.summary()).toMatchObject({ actualAmount: 0, outstandingAmount: 2, availableAmount: 0 });
    expect(lookup).not.toHaveBeenCalled();
    release();
    await expect(pending).rejects.toThrow();
    expect(host.summary()).toMatchObject({ actualAmount: 2, outstandingAmount: 0, availableAmount: 0 });
    expect(host.reservations()).toHaveLength(1);
    expect(lookup).toHaveBeenCalledExactlyOnceWith(expect.objectContaining({
      role: "planner", provider: "plan", revision: "v2", operationId: host.reservations()[0].operationId,
    }));
    quote.mockClear();
    const local = bindAllowance(host, "hours", { principalId: "pat" })!;
    expect(await local.invoke("verifier", request("a"), signal, invoke)).toBe("result");
    expect(quote).not.toHaveBeenCalled();
    expect(host.reservations()).toHaveLength(1);
  });

  it("keeps unknown and provisional usage reserved, then reconciles once by the original ID", async () => {
    const { worker, host, open, close, lookup, invoke } = fixture(6);
    invoke.mockImplementationOnce(() => { throw Error("lost reply"); });
    lookup.mockReturnValue(undefined);
    await expect(worker().invoke("planner", request("a"), signal, invoke)).rejects.toThrow();
    const operationId = invoke.mock.calls[0][0]!;
    expect(host.summary()).toMatchObject({ actualAmount: 0, outstandingAmount: 2, availableAmount: 4 });
    close();
    const reopened = open(), w = worker();
    await expect(w.invoke("planner", { ...request("a"), input: { text: "Different?" } }, signal, invoke)).rejects.toThrow();
    lookup.mockImplementation(receipt).mockImplementationOnce(call => ({ ...receipt(call), final: false, actualAmount: 1 }));
    reopened.reconcile(operationId);
    expect(reopened.reservations()[0]).toMatchObject({ operationId, provisionalAmount: 1 });
    expect(reopened.summary()).toMatchObject({ actualAmount: 0, outstandingAmount: 2, availableAmount: 4 });
    reopened.reconcile(operationId);
    reopened.reconcile(operationId);
    await expect(w.invoke("planner", request("a"), signal, invoke)).rejects.toThrow();
    expect(invoke).toHaveBeenCalledTimes(1);
    expect(reopened.summary()).toMatchObject({ actualAmount: 2, outstandingAmount: 0, availableAmount: 4 });
    expect(reopened.reservations()).toHaveLength(1);
  });

  it("charges each role and reader turn once regardless of claimed prices in provider output", async () => {
    const { host, worker, invoke } = fixture(8);
    const admission = bindAllowance(host, "hours", { principalId: "pat" })!;
    const w = worker(), op = request("a");
    await expect(admission.invoke("planner", op, signal, invoke)).rejects.toThrow();
    await expect(w.invoke("verifier", op, signal, invoke)).rejects.toThrow();
    await admission.invoke("assessment", op, signal, () => ({ actualAmount: 0, final: true }));
    await w.invoke("planner", op, signal, invoke);
    await w.invoke("reader", { ...op, turn: 0 }, signal, invoke);
    await expect(w.invoke("reader", { ...op, turn: 0 }, signal, invoke)).rejects.toThrow();
    await w.invoke("reader", { ...op, turn: 1 }, signal, invoke);
    expect(invoke).toHaveBeenCalledTimes(3);
    expect(new Set(host.reservations().map(r => r.operationId)).size).toBe(4);
    expect(host.summary()).toMatchObject({ actualAmount: 8, outstandingAmount: 0, availableAmount: 0 });
  });

  it("refuses a changed reader, role, tariff, scope or window under the same authorization", () => {
    const { host, open, options } = fixture();
    const profiles = { ...options.profiles, planner: { provider: "plan", revision: "v3" } };
    for (const change of [{ principalId: "other" }, { scope: "other" }, { profiles }, { capAmount: 5 },
      { expiresAt: new Date(Date.now() + 90_000).toISOString() }, { meter: { ...options.meter, revision: "m2" } }]) {
      expect(() => open(change)).toThrow();
    }
    expect(() => bindAllowance(host, "hours", { principalId: "other" })).toThrow();
    expect(() => bindAllowance(host, "hours", { scope: "other" })).toThrow();
    expect(() => open({ authorizationId: "new", principalId: undefined })).toThrow();
    for (const provider of ["plan", "tariff"]) {
      expect(() => open({ authorizationId: "new", profiles: {
        ...options.profiles, verifier: { provider, revision: "independent" },
      } })).toThrow();
    }
  });

  it("blocks before invocation on missing or invalid quotes, denied roles and stale scope", async () => {
    const { worker, host, quote, authorize, invoke } = fixture();
    const w = worker();
    for (const maxAmount of [undefined, 0, -1, 1.5, Infinity, Number.MAX_SAFE_INTEGER + 1]) {
      quote.mockReturnValueOnce(maxAmount === undefined ? undefined : { costUnit: "UNIT", maxAmount });
      await expect(w.invoke("planner", request("a"), signal, invoke)).rejects.toThrow();
    }
    quote.mockReturnValueOnce({ costUnit: "OTHER", maxAmount: 1 });
    await expect(w.invoke("planner", request("a"), signal, invoke)).rejects.toThrow();
    await expect(w.invoke("planner", { ...request("b"), scope: "other" }, signal, invoke)).rejects.toThrow();
    authorize.mockReturnValueOnce(true).mockReturnValue(false);
    await expect(w.invoke("planner", request("c"), signal, invoke)).rejects.toThrow();
    expect(invoke).not.toHaveBeenCalled();
    expect(host.reservations()).toHaveLength(0);
  });

  it("does not reset revocation or lose late settlement on reopen", async () => {
    const { worker, host, open, close, lookup, invoke } = fixture(6);
    lookup.mockReturnValueOnce(undefined);
    await expect(worker().invoke("planner", request("a"), signal, invoke)).rejects.toThrow();
    host.revoke();
    close();
    const reopened = open();
    await expect(worker().invoke("planner", request("b"), signal, invoke)).rejects.toThrow();
    reopened.reconcile(invoke.mock.calls[0][0]!);
    expect(invoke).toHaveBeenCalledTimes(1);
    expect(reopened.reservations()[0]).toMatchObject({ status: "settled", lateAfterRevocation: true });
    expect(reopened.summary()).toMatchObject({ actualAmount: 2, availableAmount: 0, authorizationStatus: "revoked" });
  });

  it("survives a clock rollback after expiry", async () => {
    vi.useFakeTimers({ toFake: ["Date"] });
    onTestFinished(() => { vi.useRealTimers(); });
    const now = Date.now();
    const { worker, host, close, invoke } = fixture();
    vi.setSystemTime(now + 60_001);
    expect(host.summary().availableAmount).toBe(0);
    close();
    vi.setSystemTime(now);
    await expect(worker().invoke("planner", request("a"), signal, invoke)).rejects.toThrow();
    expect(invoke).not.toHaveBeenCalled();
  });

  it("does not credit a mismatched operation or let another job reuse a verified receipt", async () => {
    const { host, worker, invoke, lookup } = fixture(8);
    const w = worker();
    lookup.mockImplementationOnce(call => ({ ...receipt(call), operationId: "different" }));
    await expect(w.invoke("planner", request("a"), signal, invoke)).rejects.toThrow();
    expect(host.summary()).toMatchObject({ outstandingAmount: 2, actualAmount: 0 });
    host.reconcile(invoke.mock.calls[0][0]!);
    lookup.mockImplementationOnce(call => ({ ...receipt(call), providerReceiptId: invoke.mock.calls[0][0]! }));
    await expect(w.invoke("planner", request("b"), signal, invoke)).rejects.toThrow();
    expect(host.summary()).toMatchObject({ actualAmount: 2, outstandingAmount: 2, unresolvedConflictCount: 1 });
  });

  it("records an overrun and blocks further calls even with nominal headroom", async () => {
    const { worker, host, invoke, lookup } = fixture(8);
    const w = worker();
    lookup.mockImplementationOnce(call => ({ ...receipt(call), actualAmount: 3 }));
    await expect(w.invoke("planner", request("a"), signal, invoke)).rejects.toThrow();
    await expect(w.invoke("planner", request("b"), signal, invoke)).rejects.toThrow();
    expect(invoke).toHaveBeenCalledTimes(1);
    expect(host.summary()).toMatchObject({ actualAmount: 3, overrunAmount: 1, availableAmount: 0 });
  });
});
