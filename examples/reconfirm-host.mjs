import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { readFileSync, writeFileSync } from "node:fs";
import { defineSuperAgentHost, selectDigestItem } from "axon/sdk";

const combined = process.env.AXON_EXAMPLE_DIGEST === "1";
let busy = true, pullOnly = false;
/** @type {Promise<import("axon/sdk").AgentReceipt> | undefined} */
let progress;
/** @type {(() => void) | undefined} */
let releaseProgress;
const followUp = "Show just the short passing commit";

// Local IPC simulates a private adapter, its authenticated member and CI feed.
/** @typedef {Parameters<import("axon/sdk").AgentTransferInbox["confirm"]>[0]} Click */
/** @typedef {{op:"pair"|"revise"|"startProgress"|"finishProgress"|"lookupRequest"|"available"|"request"|"edit"|"lookupEdit"|"menu"|"amend"|"observe"|"fact"|"inspect"|"confirm"|"lookup"|"report",
 * original:import("axon/sdk").AgentMessage, second:import("axon/sdk").AgentMessage, id:string, taskId:string, text:string, version:number, occurredAt:string,
 * button:import("axon/sdk").AgentDigestSelection, action:Click, amendment:import("axon/sdk").AmendmentAction, revision:number}} Command */
const principal = { actorId: "reader", verified: true }, conversationRef = "desk";
const manifest = { name: "release", sha256: createHash("sha256").update(readFileSync("release.txt")).digest("hex") };
/** @type {(event:import("axon/sdk").InboundEvent) => Promise<void>} */
let publish;
const now = () => new Date().toISOString();

/** @param {import("axon/sdk").AgentReceive} receive @param {import("axon/sdk").AgentInbox} inbox @param {Command} cmd */
async function handle(receive, inbox, cmd) {
  const { op, original, taskId, revision } = cmd;
  const control = inbox.transfers;
  assert.ok(control);
  switch (op) {
    case "pair": {
      assert.ok(combined && inbox.follow);
      const receipts = await Promise.all([
        inbox.follow(original, { source: "ci", thread: "release" }),
        inbox.follow(cmd.second, { source: "ci", thread: "second" }),
      ]);
      for (const receipt of receipts) {
        assert.equal(receipt.stage, "routed");
        assert.equal(receipt.following, true);
      }
      return receipts.map(r => r.taskId);
    }
    case "lookupRequest": return inbox.lookup(original);
    case "revise":
      pullOnly = true;
      return receive({ principal, conversationRef, kind: "revise", id: cmd.id, occurredAt: cmd.occurredAt,
        inReplyTo: cmd.button.inReplyTo, item: cmd.button.item, text: followUp });
    case "startProgress":
      progress = receive({ principal, conversationRef, kind: "request", id: cmd.id, occurredAt: now(), text: "Status?" });
      return true;
    case "finishProgress":
      assert.ok(releaseProgress && progress);
      releaseProgress();
      const reply = progress;
      releaseProgress = progress = undefined;
      return reply;
    case "available":
      busy = false;
      return true;
    case "request": {
      const receipt = await receive(original);
      assert.equal(receipt.disposition, "accepted");
      assert.equal(receipt.stage, "routed");
      assert.equal((await inbox.lookup(original)).taskId, receipt.taskId);
      return receipt.taskId;
    }
    case "menu":
      return receive({ principal, conversationRef, kind: "request", id: cmd.id, occurredAt: now(), text: cmd.text });
    case "amend":
      return receive({ ...cmd.amendment, principal, conversationRef });
    case "edit":
    case "lookupEdit": {
      /** @type {import("axon/sdk").AgentMessage} */
      const edit = { principal, conversationRef, kind: "correction", replyTo: original.id,
        id: cmd.id, occurredAt: cmd.occurredAt, text: cmd.text };
      return op === "edit" ? receive(edit) : inbox.lookup(edit);
    }
    case "fact":
      await publish({ source: "ci", kind: "build", subscriptionKey: original.id === "other" ? "second" : "release",
        eventId: "build-" + revision, occurredAt: now(), payload: { revision, value: cmd.text } });
      return true;
    case "observe": return inbox.observe(original);
    case "inspect": return control.inspect({ principal, conversationRef, taskId, inputVersion: cmd.version,
      fromWorkerId: "primary", toWorkerId: "spare" });
    case "confirm": return control.confirm({ ...cmd.action, principal, conversationRef });
    case "lookup": return control.lookup({ ...cmd.action, principal, conversationRef });
    case "report": return inbox.report({ principal, conversationRef, taskId });
  }
}

/** @param {"chat"|"ci"} source @returns {import("axon/sdk").AgentSurface} */
function surface(source) {
  /** @param {{principalId:string, conversationRef?:string}} target */
  const member = target => target.principalId === principal.actorId &&
    (source === "chat" ? target.conversationRef === conversationRef :
      target.conversationRef === "release" || (combined && target.conversationRef === "second"));
  return {
    ...(source === "chat" && combined && {
      attention: {
        windowMs: 0, maxChars: 360, decide: () => busy ? "hold" : pullOnly ? "available" : "interrupt",
        deliver(digest) {
          // The transport accepted the envelope but its acknowledgement was lost.
          writeFileSync("transport.json", JSON.stringify(digest), { flag: "wx" });
          busy = true;
          process.send?.({ event: "digest", value: { summary: digest.summary, id: digest.deliveryId,
            buttons: digest.items.map(item => ({ taskId: item.taskId, ...selectDigestItem(digest, item) })) } });
          return "unknown";
        },
        receipt(digest) {
          assert.deepEqual(JSON.parse(readFileSync("transport.json", "utf8")), digest);
          process.send?.({ event: "probe", value: digest.deliveryId });
          return "sent";
        },
      },
      successor: { approve: ({ scope, text, previous }) =>
        scope === "builds" && text === followUp && previous.length === 1 &&
        previous[0].history[0].input === "Check the release after CI" &&
        previous[0].history.at(-1)?.kind === "observation" },
    }),
    source: { kind: "library", eventSource: source, instanceId: source,
      principalId: principal.actorId, selfActorId: "bot", revision: "v1",
      start(receive, inbox) {
        if (source !== "chat") return;
        assert.ok(inbox?.transfers);
        process.on("message", async (/** @type {Command} */ cmd) => {
          const value = await handle(receive, inbox, cmd);
          process.send?.({ event: "response", value });
        });
      },
    },
    ...(source === "chat" && {
      overview: true,
      observationWait: { satisfies: (_, fact) => fact.revision >= 8 && fact.value.startsWith("pass ") },
      transfers: { revision: "v1", grant: q => q.principalId === principal.actorId &&
        q.conversationRef === conversationRef && q.scope === "builds" &&
        q.fromWorkerId === "primary" && q.toWorkerId === "spare" ? { epoch: "1", ...manifest } : undefined },
    }),
    durableIntake: { ttlMs: 600000, isMember: member },
    readPolicy: target => ({ revision: "p1", sourceEnabled: true, principalAuthorized: member(target), allowedScopes: ["builds"] }),
    conversation: { name: "ci", replies: {}, questions: {}, authorize: member,
      amendmentIntent: source === "chat" ? message => message.id === "edit2" ? "amend" : "ordinary" : undefined,
      /** @returns {Promise<"sent">} */
      async deliver(reply) {
        if (reply.kind === "progress") {
          if (progress) {
            process.send?.({ event: "progressStarted" });
            await new Promise(resolve => { releaseProgress = () => resolve("ready"); });
          }
          process.send?.({ event: "progress", value: reply.text });
          return "sent";
        }
        assert.ok(reply.amendmentChoices?.length);
        process.send?.({ event: "menu", value: { id: reply.deliveryId, labels: reply.amendmentChoices } });
        return "sent";
      },
      propose: ({ text }) => text === "Status?" ? { kind: "overview" } :
        { kind: "delegate", scope: "builds", summary: "Check release" } },
    authorize: member,
    deliver(reply) {
      assert.equal(reply.kind, "result_ready");
      assert.equal(reply.source, "chat");
      process.send?.({ event: "delivered", value: reply.conclusion });
      return "sent";
    },
  };
}

export default defineSuperAgentHost({
  name: "release-check", execution: { revision: "v1", continuation: "v1" }, ownership: "router", memory: {},
  sources: [surface("chat"), surface("ci")],
  observations: [{ revision: "v1", source: { name: "ci", start(emit) { publish = emit; } },
    authorize: q => q.source === "chat" && q.conversationRef === conversationRef &&
      q.principalId === principal.actorId && q.scope === "builds" && (q.thread === "release" || (combined && q.thread === "second")),
    project: ({ kind, payload }) => kind === "build" && typeof payload.value === "string" &&
      typeof payload.revision === "number" ? { revision: payload.revision, value: payload.value } : null }],
  verify(job, text) {
    if (job.previous) {
      const selected = job.previous[0].history;
      return combined && job.request === followUp && job.previous.length === 1 && selected.length === 5 &&
        selected[0].input === "Check the release after CI" && selected[4].kind === "observation" &&
        selected[4].input === "pass 9ab317f2" && text === "9ab317f";
    }
    const latest = job.observations?.at(-1);
    const valid = combined && job.request === "Check the second release after CI"
      ? job.inputVersion === 2 && job.input === job.request && latest?.inputVersion === 2 &&
        latest.revision === 9 && latest.value === "pass 7f2ac873" && text === readFileSync("release.txt", "utf8") + " 7f2ac87"
      : job.inputVersion === 5 && latest?.inputVersion === 5 && latest.revision === 8 &&
      latest.value === "pass 9ab317f2" && job.input === "Only give me the version and short passing commit; no links" &&
      text === readFileSync("release.txt", "utf8") + " 9ab317f";
    process.send?.({ event: "verified", value: valid });
    return valid;
  },
});
