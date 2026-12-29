import type { Row } from "./store.js";
import type { InboundMessage, ToolPlugin } from "./types.js";

type Operation = "dispatch" | "revise" | "cancel";
type Action = { operation: Operation; runtimeId: string; jobId: string; prompt: string } |
  { operation: "remember" | "update_brief" | "subscription"; name: string; args: Record<string, unknown> };

export type PersonalGrant = {
  channelId: string; threadId: string; userId: string;
  memory?: ("remember" | "update_brief")[];
  subscriptionTools?: ToolPlugin[];
  investigations?: Record<string, Operation[]>;
  authorize?: (message: InboundMessage, action: Action) => boolean;
};

export type PersonalTurn = {
  seq: number;
  tool(tool: ToolPlugin, args: Record<string, unknown>): boolean;
  worker(operation: Operation, runtimeId: string, jobId: string, prompt: string): boolean;
};

// Rules and tool identities come from the host. No MCP argument can select a grant or an actor.
export class PersonalAccess {
  private grants = new Map<string, PersonalGrant>();

  allow(grant: PersonalGrant) {
    const key = [grant.channelId, grant.threadId, grant.userId];
    if (!key.every(s => s?.trim())) throw new Error("Missing personal channel identity");
    this.grants.set(JSON.stringify(key), {
      ...grant, memory: grant.memory?.slice(), subscriptionTools: grant.subscriptionTools?.slice(),
      investigations: structuredClone(grant.investigations),
    });
    return this;
  }

  forTurn(row: Row): PersonalTurn | undefined {
    const channelId = row.receivedVia;
    if (!channelId || row.source !== "user") return;
    const { threadId, userId, seq } = row;
    const grant = this.grants.get(JSON.stringify([channelId, threadId, userId]));
    if (!grant) return;
    let key;
    try { key = JSON.parse(row.dedupKey); } catch { return; }
    if (!Array.isArray(key) || key[0] !== channelId || typeof key[1] !== "string" || !key[1]) return;
    const message = { channelId, threadId, userId, id: key[1], text: row.text, timestamp: row.created };
    const permit = (action: Action) => {
      try { return !grant.authorize || grant.authorize({ ...message }, structuredClone(action)) === true; }
      catch { return false; }
    };
    return {
      seq,
      tool(tool, args) {
        const { name } = tool;
        if (name === "remember" || name === "update_brief") {
          return !!grant.memory?.includes(name) && permit({ operation: name, name, args });
        }
        return !!grant.subscriptionTools?.includes(tool) && permit({ operation: "subscription", name, args });
      },
      worker(operation, runtimeId, jobId, prompt) {
        const rules = grant.investigations;
        return !!rules && Object.hasOwn(rules, runtimeId) && rules[runtimeId].includes(operation) &&
          permit({ operation, runtimeId, jobId, prompt });
      },
    };
  }
}
