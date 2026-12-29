import { isDeepStrictEqual as same } from "node:util";
import { z } from "zod";
import type { TaskPacket } from "../../protocol/index.js";
import type { AgentState } from "../../sdk/agent-planning.js";
import type { AgentTransferInbox, pinTransfers } from "../../sdk/agent-transfers.js";
import { snapshot } from "../../sdk/agent-reader-contract.js";
import { PrincipalSchema } from "../../sdk/super-agent-intake.js";
import { token } from "../../sdk/return-keys.js";
import { transferAnchor, transferHash, transferMaterial, type TransferAnchor, type TransferSelection } from "../store/agent-transfers.js";
import type { Store, TaskRecord } from "../store/types.js";
import { observationReceipt, observationSuccessor, observationTransferBarrier,
  recordedWait, transferAck, type RecordedTransfer } from "./agent-observation-wait.js";
import type { ReturnHost } from "./return-channels.js";

type Policy = ReturnType<typeof pinTransfers>;
const worker = z.string().regex(/^[A-Za-z0-9_.:-]{1,128}$/);
const request = z.object({ principal: PrincipalSchema, conversationRef: token, taskId: token,
  inputVersion: z.number().int().positive().safe(), fromWorkerId: worker, toWorkerId: worker }).strict();
const action = request.extend({ id: token, occurredAt: z.string().datetime({ offset: true }),
  version: z.string().regex(/^[0-9a-f]{64}$/) });

export interface TransferPort {
  compatible(id: string, task: TaskRecord): boolean;
  nextId(): string;
}

export const transferClaim = (c: TransferSelection) =>
  transferHash(JSON.stringify([c.authority, c.source, c.id, c.occurredAt, c.successor]));

// Recompute against the selected input, even when a later fact is available.
// No principal, file name, policy token or host callback travels in the offer.
export function transferAuthority(policy: Policy, ref: string, packet: TaskPacket, checkpoint: string,
    anchor: TransferAnchor, target: string, material: TransferSelection["material"], previous?: TransferSelection) {
  const { route, repair } = packet.context.agent as AgentState;
  if (!route.surface || !route.durable || route.isBot || route.ownership !== "router" || repair ||
      packet.taskId !== anchor.taskId || packet.attemptId !== anchor.attemptId ||
      material.snapshot !== anchor.material.snapshot || anchor.workerId === target) return;
  const permit = policy.check({ conversationRef: ref, taskId: packet.taskId, inputVersion: packet.inputVersion,
    scope: route.scope, attemptId: anchor.attemptId, checkpointId: anchor.checkpointId,
    fromWorkerId: anchor.workerId, toWorkerId: target }, checkpoint, material.snapshot);
  if (!permit) return;
  const input = transferHash(JSON.stringify(packet));
  const authority = transferHash(JSON.stringify(previous ?
    ["axon.observation.reconfirm.v1", permit.grant, anchor, input, material, transferClaim(previous)] :
    ["axon.observation.transfer.v1", permit.grant, anchor, input, material]));
  return { authority, input, epoch: permit.epoch };
}

// A later decision cannot repair a revoked grant or authorize a new pair.
// Rebuild the original and every superseding proof with today's host policy.
export function transferEpoch(store: Store, policy: Policy, ref: string, moved: RecordedTransfer, checkpoint: string) {
  const rules = store.returns?.digests?.alerts;
  let previous: TransferSelection | undefined, epoch: string | undefined;
  for (const { choice, packet } of moved.decisions) {
    if (choice.source !== policy.source || rules?.action(choice.source, choice.id) !== transferClaim(choice)) return;
    const permit = transferAuthority(policy, ref, packet, checkpoint, moved.anchor, choice.target, choice.material, previous);
    if (!permit || permit.input !== choice.input || permit.authority !== choice.authority ||
        (epoch !== undefined && epoch !== permit.epoch)) return;
    epoch = permit.epoch;
    previous = choice;
  }
  if (same(previous, moved.choice)) return epoch;
}

export function privateTransfers(store: Store, host: ReturnHost, policy: Policy, port: TransferPort,
    now: () => string, active: () => boolean, occupied: (id: string, ref: string) => boolean): AgentTransferInbox {
  const links = store.returns?.links;
  const rules = store.returns?.digests?.alerts;
  const { source, principalId } = policy;
  const authorized = (q: z.infer<typeof request>) => active() && q.principal.verified && !q.principal.isBot &&
    q.principal.actorId === principalId && q.fromWorkerId !== q.toWorkerId;

  function inspect(q: z.infer<typeof request>) {
    if (!links || !rules || !authorized(q)) return;
    const task = store.getTask(q.taskId);
    const att = task?.activeAttemptId && store.getAttempt(task.activeAttemptId);
    if (!task || !att || task.status !== "RUNNING" || task.inputVersion !== q.inputVersion ||
        task.approvalGateJson || !same(JSON.parse(task.revokedActionsJson ?? "[]"), [])) return;
    const record = links.transfers.forTask(task.taskId) ?? links.transfers.from(att.attemptId);
    if (!record || record.original.workerId !== q.fromWorkerId) return;
    const anchor = record.original, target = q.toWorkerId;
    const barrier = observationTransferBarrier(store, host, task, att);
    if (!barrier || barrier.origin.source !== source || barrier.origin.principalId !== principalId ||
        barrier.origin.conversationRef !== q.conversationRef || host.agent(barrier.origin)?.transfers !== policy) return;
    const { packet, checkpoint, transfer } = barrier.receipt;
    const previous = transfer?.choice;
    if (previous) {
      if (previous.target !== target || previous.successor !== att.attemptId || !same(transfer.anchor, anchor)) return;
    } else if (record.choice || !same(transferAnchor(att, barrier.wait, anchor.material), anchor)) return;
    const w = store.getWorker(target);
    const material = w?.online && transferMaterial(w.capabilitiesJson);
    if (!material || !port.compatible(target, task) || (previous && !same(previous.material, material))) return;
    // The checkpoint and the stored decision commitments use the donor ID.
    const approved = previous ? { ...packet, attemptId: anchor.attemptId } : packet;
    const proof = transferAuthority(policy, q.conversationRef, approved, checkpoint.json, anchor, target, material, previous);
    if (!proof || (transfer && transferEpoch(store, policy, q.conversationRef, transfer, checkpoint.json) !== proof.epoch) ||
        !same(barrier, observationTransferBarrier(store, host, task, att)) || !active() ||
        !same(task, store.getTask(task.taskId)) || !same(att, store.getAttempt(att.attemptId)) ||
        !port.compatible(target, task) || !same(material, transferMaterial(store.getWorker(target)?.capabilitiesJson ?? ""))) return;
    return { task, att, anchor, packet, target, material, previous, ...proof };
  }

  const inbox: AgentTransferInbox = {
    inspect(raw) {
      try {
        const q = request.parse(snapshot(raw, 4096));
        return store.transaction(() => inspect(q)?.authority);
      } catch { return; }
    },
    lookup(raw) {
      try {
        const a = action.parse(snapshot(raw, 4096));
        if (!links || !authorized(a)) return;
        return store.transaction(() => {
          const record = links.transfers.forTask(a.taskId);
          if (!record?.choice || record.original.workerId !== a.fromWorkerId || record.choice.target !== a.toWorkerId) return;
          const task = store.getTask(a.taskId), origin = store.returns?.destination(a.taskId);
          const att = store.getAttempt(record.choice.successor), wait = links.transfers.wait(record.choice.successor);
          if (!task || !origin || origin.source !== source || origin.principalId !== principalId ||
              origin.conversationRef !== a.conversationRef || !att || !wait || host.agent(origin)?.transfers !== policy ||
              !host.permitsAgent(a.taskId) || !host.agent(origin)?.current(JSON.parse(task.contextJson), a.taskId, true, true)) return;
          const receipt = (wait.released ? recordedWait : observationReceipt)(store, task, att, wait);
          const moved = receipt?.transfer;
          const match = moved?.decisions.find(({ choice }) => choice.id === a.id && choice.source === source &&
            choice.occurredAt === a.occurredAt && choice.authority === a.version && choice.inputVersion === a.inputVersion);
          if (!match || !moved || !receipt || !host.permitsTransfer(task, moved, receipt.checkpoint.json, false) ||
              !active() || !same(task, store.getTask(a.taskId)) || !same(wait, links.transfers.wait(att.attemptId))) return;
          if (match.choice.id !== moved.choice.id) return "superseded" as const;
          if (!wait.released) return moved.needsConfirmation ? "reconfirmation_required" as const : "selected" as const;
          if (att.executionHandle === att.attemptId && att.acceptedInputVersion === task.inputVersion &&
              transferAck(store.listMessagesByTask(a.taskId), a.taskId, wait, moved.choice,
                task.inputVersion, receipt.current.observations ?? [])) return "processed" as const;
        });
      } catch { return; }
    },
    confirm(raw) {
      if (!links || !rules) return false;
      try {
        const a = action.parse(snapshot(raw, 4096));
        return store.transaction(() => {
          const found = inspect(a);
          if (!found || found.authority !== a.version || occupied(a.id, a.conversationRef)) return false;
          const { task, att, packet, target, material, authority, input, anchor, previous } = found;
          const time = now(), at = Date.parse(a.occurredAt), t = Date.parse(time);
          const receipt = store.getMessage(anchor.messageId);
          if (!receipt || !(at >= Date.parse(receipt.createdAt) && at >= Date.parse(task.updatedAt) &&
              at <= t && t - at <= 300000)) return false;
          const choice = { source, id: a.id, occurredAt: a.occurredAt, target, material, input,
            authority, inputVersion: task.inputVersion, successor: previous?.successor ?? port.nextId() };
          if (previous) {
            if (!links.transfers.reconfirm(anchor, previous, choice)) return false;
          } else {
            const next = observationSuccessor(packet, choice, time);
            if (store.getAttempt(next.attemptId) || !links.transfers.select(anchor, choice)) return false;
            store.updateAttempt(att.attemptId, { status: "CANCELLED", updatedAt: time });
            store.insertAttempt(next);
            store.updateTask(task.taskId, { activeAttemptId: next.attemptId, updatedAt: time });
          }
          // Claim and decision roll back together. A new confirmation leaves
          // the old attempt, assignment packet and offer reservation intact.
          if (!rules.claim(source, "", a.id, transferClaim(choice))) throw Error("Transfer action already used");
          return true;
        });
      } catch { return false; }
    },
  };
  return Object.freeze(inbox);
}
