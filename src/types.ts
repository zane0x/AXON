// 1. Agent Runtime adapter (zero custom agent loop)
export interface RuntimeCapabilities {
  mcp: boolean;              // supports direct AXON MCP connection (e.g. Pi=true, remote async worker=false)
  resume: boolean;           // supports resuming an existing sessionId
  sandboxReadOnly: boolean;  // supports native read-only sandbox or tool allowlist
}

export interface RuntimeAdapter {
  id: string;
  capabilities: RuntimeCapabilities;
  runTurn(input: {
    sessionId?: string;
    role: "manager" | "worker" | "verifier";
    readOnly: boolean;
    systemPrompt?: string;
    prompt: string;          // AXON code injects verbatim user request & constraints for workers
    cwd?: string;
    mcpEndpoint?: string;    // AXON built-in MCP + gated business tools endpoint
    skills?: string[];
    signal?: AbortSignal;
  }): Promise<{
    sessionId: string;
    reply: string;           // natural language output; never require rigid JSON-only replies
    artifacts?: Array<{ label: string; uri: string }>;
    status: "completed" | "waiting_gate" | "failed" | "aborted";
  }>;
  status?(sessionId: string): Promise<{ state: "running" | "idle" | "completed" | "failed"; summary?: string }>;
  cancel?(sessionId: string): Promise<void>;
}

// 2. Channel plugin (CLI / IM / chat)
export type NoticeLevel = "L0_SILENT" | "L1_DIGEST" | "L2_INTERRUPT";
export interface InboundMessage {
  id: string; channelId: string; threadId: string; userId: string; text: string; timestamp: number;
}
export interface ChannelPlugin {
  id: string;
  start(onMessage: (msg: InboundMessage) => Promise<void>): Promise<void>;
  stop(): Promise<void>;
  send(threadId: string, text: string, level: NoticeLevel): Promise<{ messageId?: string }>;
}

// 3. Tool plugin (single safety boundary exposed via AXON MCP)
export type ToolAccess = "read" | "write" | "forbidden";
export interface ToolPlugin {
  name: string; description: string; access: ToolAccess;
  parameters: Record<string, unknown>;
  summarizeAction?: (args: Record<string, unknown>) => string;
  execute(args: Record<string, unknown>, ctx: { userId: string; threadId: string; goalId?: string }): Promise<unknown>;
}

// 4. Proactive trigger plugin (PR / issue / alert / cron)
export interface TriggerEvent {
  dedupKey: string; source: string; threadId?: string; goalHint?: string;
  title: string; summary: string; payload: Record<string, unknown>;
}
export interface TriggerPlugin {
  id: string;
  start(emit: (event: TriggerEvent) => Promise<void>): Promise<void>;
  stop(): Promise<void>;
}

// 5. Lightweight declarative LOOP template (activated in Phase 3)
export interface LoopStep {
  id: string;
  kind: "agent" | "script" | "human_gate";
  runtimeId?: string; readOnly?: boolean; promptTemplate?: string;
  command?: string; gateSummary?: string; onFail?: "rework_prev" | "escalate";
}
export interface LoopTemplate { id: string; description: string; steps: LoopStep[]; }
