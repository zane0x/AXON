import type { SuperAgentPrincipal } from "./super-agent-intake.js";

export type AgentLanguage = "en" | "zh-CN";
export type AgentWorkReason = "answer" | "stop_pending" | "execution_failed" | "retry_pending" | "verification_failed" | "reconciling" |
  "admission_pending" | "not_admitted" | "reconfirmation" | "observation" | "unlinked" | "capacity" | "no_worker" |
  "input_queued" | "planner_unconfirmed" | "disconnected" | "waiting" | "idle" | "unknown" | "unchanged" | "stalled" |
  "advancing" | "verified";

export interface AgentOverviewItem {
  /** Short-lived private read handle. Never use this for a reply or command. */
  readonly ref: string;
  readonly title: string;
  readonly group: "you" | "blocked" | "work" | "results";
  readonly reason: AgentWorkReason;
  readonly delivery?: "held" | "ready" | "available" | "unknown" | "sent";
  readonly units?: number;
}

export interface AgentWorkEvent {
  readonly kind: "requested" | "admitted" | "attempt" | "input" | "accepted" | "verified" |
    "delivered" | "failed" | "rejected" | "question";
  readonly at?: string;
  readonly version?: number;
}

export interface AgentWorkDetail extends AgentOverviewItem {
  readonly timeline: readonly AgentWorkEvent[];
  readonly question?: string;
  readonly conclusion?: string;
}

export interface AgentOverviewRequest {
  readonly principal: SuperAgentPrincipal;
  readonly conversationRef: string;
  /** From 1 to 10. Defaults to 8. */
  readonly limit?: number;
  readonly cursor?: string;
}
export interface AgentDetailRequest extends Pick<AgentOverviewRequest, "principal" | "conversationRef"> {
  readonly ref: string;
}

export type AgentOverview = { readonly state: "unavailable" } | {
  readonly state: "empty" | "ready" | "partial";
  readonly items: readonly AgentOverviewItem[];
  readonly next?: string;
};

const reasons: Record<AgentWorkReason, [string, string]> = {
  answer: ["Your reply is needed", "请回答已收到的问题"],
  stop_pending: ["Stop unconfirmed", "尚未确认停止"],
  execution_failed: ["Execution failed. No verified result", "执行失败，没有已核验的结果"],
  retry_pending: ["Retry requested. New execution unconfirmed", "已请求重试，尚未确认新的执行"],
  verification_failed: ["Verification failed. Work stopped", "核验未通过，工作已停止"],
  reconciling: ["Prior execution unconfirmed", "执行情况待确认"],
  admission_pending: ["Admission unconfirmed", "尚未确认是否受理"],
  not_admitted: ["Request was not admitted", "请求未受理"],
  reconfirmation: ["Confirm the corrected request for the selected Worker", "更正后请重新确认转交"],
  observation: ["Waiting for outside evidence", "等待外部信息"],
  unlinked: ["Evidence source unlinked", "外部信息来源已解除关联"],
  capacity: ["Waiting for capacity", "等待空闲执行资源"],
  no_worker: ["No compatible worker online", "没有匹配的执行端在线"],
  input_queued: ["Input received, queued for processing", "已收到补充信息，正在排队"],
  planner_unconfirmed: ["Planner missed its deadline. No plan confirmed", "规划超时，尚未确认当前方案"],
  disconnected: ["Worker disconnected", "执行端已断开"],
  waiting: ["Waiting, no confirmed action for you", "等待中，暂不需要你操作"],
  idle: ["No active execution", "尚未执行"],
  unknown: ["Progress unconfirmed", "进展尚未确认"],
  unchanged: ["No new work observed", "未观察到新进展"],
  stalled: ["No measured progress through the review window", "观察期内未见进展"],
  advancing: ["Measurable progress", "已确认有新进展"],
  verified: ["Verified result", "结果已核验"],
};
const deliveries = {
  held: ["held while busy", "忙碌时暂缓投递"], ready: ["ready to read, delivery pending", "可查阅，待投递"],
  available: ["available privately", "可私下查阅"], unknown: ["delivery unconfirmed", "送达情况待确认"],
  sent: ["delivery confirmed", "已确认送达"],
};
const groups = { you: ["Needs you", "需要你处理"], blocked: ["Blocked or waiting", "受阻或等待中"],
  work: ["Observed progress", "进展观察"], results: ["Recent results", "近期结果"] };

/** Only the fixed facts determine responsibility. Render titles as plain text. */
export function describeAgentOverview(view: AgentOverview, language: AgentLanguage = "en"): string {
  const i = language === "zh-CN" ? 1 : 0;
  if (view.state === "unavailable") return ["Overview unavailable.", "暂时无法查看概览。"][i];
  if (view.state === "empty") return ["No visible work in this conversation.", "本次对话中没有可查看的工作。"][i];
  const lines: string[] = [];
  let last;
  for (const item of view.items) {
    if (item.group !== last) lines.push(groups[item.group][i]);
    last = item.group;
    const receipt = item.delivery ? " · " + deliveries[item.delivery][i] : "";
    lines.push("• " + item.title + " — " + reasons[item.reason][i] + receipt);
  }
  if (view.state === "partial") lines.push(["Showing part of the conversation.", "仅显示部分工作。"][i]);
  return lines.join("\n");
}
