export type Effort = "low" | "medium" | "high" | "xhigh";
export type EffortProfiles = Partial<Record<Effort, { model?: string; effort?: Effort }>>;

export interface RuntimeCapabilities {
  mcp: boolean;              // Pi/Codex/CC=true，外部异步 Worker=false
  resume: boolean;           // 是否支持按 sessionId 续接/改口
  sandboxReadOnly: boolean;  // 是否支持原生只读物理隔离
  steer?: boolean;
}

export interface RuntimeAdapter {
  id: string;
  capabilities: RuntimeCapabilities;
  runTurn(input: {
    sessionId?: string;
    role: "manager" | "worker" | "verifier";
    readOnly: boolean;
    effort?: Effort;
    systemPrompt?: string;
    prompt: string;
    cwd?: string;
    mcpEndpoint?: string;
    skills?: string[];
    signal?: AbortSignal;
  }): Promise<{
    sessionId: string;
    reply: string;
    artifacts?: Array<{ label: string; uri: string }>;
    status: "completed" | "waiting_gate" | "failed" | "aborted";
  }>;
  status?(sessionId: string): Promise<{ state: "running" | "idle" | "completed" | "failed"; summary?: string }>;
  cancel?(sessionId: string): Promise<void>;
  steer?(sessionId: string, prompt: string): Promise<void>;
}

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

export type ToolAccess = "read" | "write" | "forbidden";
export interface ToolPlugin {
  name: string; description: string; access: ToolAccess;
  roles?: Array<"manager" | "worker" | "verifier">;
  parameters: Record<string, unknown>;
  summarizeAction?: (args: Record<string, unknown>) => string;
  execute(args: Record<string, unknown>, ctx: { userId: string; threadId: string; goalId?: string }): Promise<unknown>;
}

export interface TriggerEvent {
  dedupKey: string; source: string; threadId?: string; goalHint?: string;
  title: string; summary: string; payload: Record<string, unknown>;
}
export interface TriggerPlugin {
  id: string;
  start(emit: (event: TriggerEvent) => Promise<void>): Promise<void>;
  stop(): Promise<void>;
}

export interface LoopStep {
  id: string;
  kind: "agent" | "script" | "human_gate";
  runtimeId?: string; readOnly?: boolean; promptTemplate?: string;
  command?: string; gateSummary?: string; onFail?: "rework_prev" | "escalate";
}
export interface LoopTemplate { id: string; description: string; steps: LoopStep[]; }
