import type { ZodObject } from "zod";

export type Level = "L0_SILENT" | "L1_DIGEST" | "L2_INTERRUPT";
export type Role = "manager" | "worker" | "verifier";
export type Turn = {
  role: Role;
  threadId: string;
  prompt: string;
  sessionId?: string;
  mcp: { url: string; token: string; readonly discovered?: boolean };
  signal: AbortSignal;
};
export type Reply = { text: string; sessionId?: string };

export interface RuntimeAdapter {
  readonly id: string;
  readonly capabilities: { mcp: boolean; resume: boolean; sandboxReadOnly: boolean };
  runTurn(turn: Turn): Promise<Reply>;
  status?(sessionId: string): Promise<string>;
  cancel?(sessionId: string): Promise<void>;
}

export type Message = { threadId: string; text: string; dedupKey: string };
export type TriggerEvent = Message & { level: Level };
export type Emit<T> = (event: T) => void;

export interface ChannelPlugin {
  start(emit: Emit<Message>): void | Promise<void>;
  stop(): void | Promise<void>;
  send(threadId: string, text: string, level: Level): Promise<void>;
}

export type ToolContext = { threadId: string; signal: AbortSignal };
export interface ToolPlugin<Args = Record<string, unknown>> {
  name: string;
  description: string;
  access: "read" | "write" | "forbidden";
  parameters: ZodObject;
  summarizeAction?(args: Args): string;
  execute(args: Args, context: ToolContext): Promise<unknown>;
}

export interface TriggerPlugin {
  start(emit: Emit<TriggerEvent>): void | Promise<void>;
  stop?(): void | Promise<void>;
}

export interface LoopTemplate {
  stages: readonly (
    | { kind: "agent"; task: string; runtime?: string }
    | { kind: "script"; command: string }
    | { kind: "human_gate"; question: string }
  )[];
}
