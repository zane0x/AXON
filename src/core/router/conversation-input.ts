/** Internal embedding contract, not a transport authentication API. */
export interface ScopedGoalInput {
  readonly actorId: string;
  readonly conversationId: string;
  readonly messageId: string;
  readonly taskId: string;
  readonly expectedVersion: number;
  readonly attemptId: string;
  readonly workerId: string;
  readonly executionHandle: string;
  readonly content: string;
  readonly expiresAt: string;
  readonly child?: { readonly parentTaskId:string; readonly parentInputVersion:number; readonly childKey:string };
  readonly action: { readonly kind: "revision" } |
    { readonly kind: "clarification"; readonly requestId: string; readonly requestedAt: string; readonly requestMessageId: string };
}
export type ScopedGoalInputAuthority = Readonly<Omit<ScopedGoalInput, "content" | "messageId">>;
export interface ScopedGoalInputPolicy {
  /** Synchronous local authority inside the same Router Store transaction. */
  authorize(input: ScopedGoalInputAuthority): boolean;
}
export type ScopedGoalInputResult =
  | { status:"recorded"; receiptId:string; inputVersion:number; duplicate:boolean;
      stage:"pending"|"sent"|"received"|"submitted"|"processed"|"unsupported"|"rejected"|"retired" }
  | { status:"disabled"|"invalid"|"denied"|"stale"|"conflict"|"capacity" };
export interface ScopedInputReceipt {
  id: string;
  fingerprint: string;
  authority: ScopedGoalInputAuthority;
  outboundId: string | null;
  version: number;
  content: string | null;
}
export interface ScopedInputStore {
  byId(id: string): ScopedInputReceipt | undefined;
  byOutbound(message: string): ScopedInputReceipt | undefined;
  count(): number;
  activeForAttempt(attemptId: string): ScopedInputReceipt[];
  expired(now: string): ScopedInputReceipt[];
  proposedVersion(attemptId: string, version: number): boolean;
  redact(receipt: ScopedInputReceipt, accepted?: boolean): void;
  markExposed(receiptId: string): void;
  quarantined(attemptId: string): boolean;
  insert(record: ScopedInputReceipt): void;
}
