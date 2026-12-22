import { conversationDigest as digest, conversationScopeKey } from "./conversation-reference.js";

export interface ConversationBinding {
  readonly actorId: string;
  readonly conversationId: string;
}
export interface ConversationInput {
  /** Set only after the trusted transport verifies actor and conversation membership. */
  readonly binding?: ConversationBinding;
  /** Verified transport metadata identifying the actual overview being referenced, not user text. */
  readonly inReplyTo?: string;
  readonly messageId: string;
  readonly text: string;
}
export type ConversationPhase = "queued" | "running" | "waiting_input" | "waiting_approval" |
  "verifying" | "completed" | "failed" | "cancelled";
export type ConversationBlocker = "none" | "worker" | "dependency" | "input" | "approval" | "verification" | "unknown";
export interface ConversationGoal {
  readonly id: string;
  readonly title: string;
  readonly phase: ConversationPhase;
  readonly blocker: ConversationBlocker;
}
export type ConversationScope = { readonly status: "denied" } |
  { readonly status: "visible"; readonly goals: readonly ConversationGoal[];
    /** True only when the bounded snapshot covers every goal visible to this binding. */
    readonly complete?: boolean };
export type ConversationProposal = { kind: "overview" } | { kind: "read_only" } | { kind: "pending" } | { kind: "blockers" } |
  { kind: "status" | "blocker" | "decision"; target: { title: string } | { previous: number } };
export type ConversationReplyCode = "overview" | "status" | "blocker" | "decision" | "empty" | "denied" |
  "not_found" | "ambiguous" | "read_only" | "unsupported" | "unavailable" | "budget" |
  "pending" | "blockers" | "partial";
export interface ConversationReply {
  readonly id: string;
  readonly code: ConversationReplyCode;
  readonly text: string;
  /** Fixed query metadata for atomic egress validation of filtered results, including absence. */
  readonly query?: { readonly kind: "pending" | "blockers"; readonly complete: boolean };
}
export type ConversationResult =
  | { status: "delivered"; replyId: string; code: ConversationReplyCode }
  | { status: "unauthenticated" | "invalid" | "duplicate" | "conflict" | "budget" | "unavailable" | "uncertain" };
export interface ConversationTransport {
  /** Acquire the actual egress opportunity, before the SDK obtains fresh disclosure scope. */
  ready?(binding: ConversationBinding, signal: AbortSignal): boolean | Promise<boolean>;
  /** Called once for this claim. Return true ONLY upon definitive delivery; false/throw is uncertain.
   * If policy can change asynchronously, enforce disclosure authorization atomically with send.
   * For filtered results also check reply.query against the current bounded scope, including
   * completeness and matching projections, even when disclosure is empty. */
  send(binding: ConversationBinding, reply: ConversationReply, signal: AbortSignal,
    disclosure: readonly ConversationGoal[]): boolean | Promise<boolean>;
}
export interface ConversationJournal {
  /** Atomically claim a previously unclaimed message. Never reissue a live claim after failure. */
  claim(scope: string, key: string, fingerprint: string): { status: "claimed"; sequence: number } |
    { status: "duplicate" | "conflict" | "budget" };
  selection(scope: string, deliveredReplyId: string, before: number): readonly string[];
  /** Only called once the transport confirms this particular overview was delivered. */
  remember(scope: string, sequence: number, goalIds: readonly string[]): void;
}
export interface ConversationOptions {
  readonly journal: ConversationJournal;
  /** Return an already-authorized and deliberately bounded scope, under current host policy.
   * Enforce actor and conversation together. Never use the shared Router bearer as proof of that scope. */
  readonly readScope: (binding: ConversationBinding, signal: AbortSignal) => ConversationScope | Promise<ConversationScope>;
  /** One structured proposal; no authority, goal context, writable tools, or provider callbacks. */
  readonly propose: (text: string, signal: AbortSignal) => unknown;
  readonly timeoutMs?: number;
  readonly maxInFlight?: number;
}

const phases = new Set<ConversationPhase>(["queued","running","waiting_input","waiting_approval","verifying","completed","failed","cancelled"]);
const blockers = new Set<ConversationBlocker>(["none","worker","dependency","input","approval","verification","unknown"]);
export const conversationMaxGoals = 20;
const id = (value: unknown): value is string => typeof value === "string" &&
  value.length > 0 && value.length <= 160 && !/[\p{C}\s]/u.test(value);
const title = (value: unknown): value is string => typeof value === "string" &&
  value.length > 0 && value.length <= 100 && value === value.trim() && !/[\p{C}\p{Zl}\p{Zp}]/u.test(value);
const exact = (obj: object, keys: string[]) => Object.keys(obj).length === keys.length && keys.every(key => Object.hasOwn(obj, key));
const bounded = (n: number, max: number, name: string) => {
  if (!Number.isSafeInteger(n) || n < 1 || n > max) throw new RangeError(`Invalid conversation ${name}`);
  return n;
};

function proposal(value: unknown): ConversationProposal | undefined {
  if (!value || typeof value !== "object") return;
  const p = value as { kind?: string; target?: { title?: unknown; previous?: unknown } };
  if ((p.kind === "overview" || p.kind === "read_only" || p.kind === "pending" || p.kind === "blockers") &&
      exact(p, ["kind"])) return { kind:p.kind };
  if (p.kind !== "status" && p.kind !== "blocker" && p.kind !== "decision") return;
  const t = p.target;
  if (!exact(p, ["kind", "target"]) || !t || typeof t !== "object") return;
  if (exact(t, ["title"]) && title(t.title)) return { kind: p.kind, target: { title: t.title } };
  if (exact(t, ["previous"]) && typeof t.previous === "number" && Number.isSafeInteger(t.previous) &&
      t.previous >= 1 && t.previous <= conversationMaxGoals) return { kind: p.kind, target: { previous: t.previous } };
}

function projection(scope: ConversationScope): { goals: readonly ConversationGoal[]; complete: boolean } | null {
  if (scope?.status === "denied") return null;
  if (scope?.status !== "visible" || !Array.isArray(scope.goals) || scope.goals.length > conversationMaxGoals ||
      (scope.complete !== undefined && typeof scope.complete !== "boolean")) {
    throw new Error("invalid host scope");
  }
  const seen = new Set();
  const goals = scope.goals.map(({ id: goalId, title: name, phase, blocker }) => {
    if (!id(goalId) || seen.has(goalId) || !title(name) || !phases.has(phase) || !blockers.has(blocker)) {
      throw new Error("invalid host goal projection");
    }
    seen.add(goalId);
    return { id: goalId, title: name, phase, blocker };
  });
  return { goals, complete: scope.complete === true };
}

const phaseText: Record<ConversationPhase, string> = {
  queued:"Queued",running:"Running",waiting_input:"Waiting for input",waiting_approval:"Waiting for approval",
  verifying:"Execution finished; result awaiting verification",completed:"Goal completed",failed:"Failed",cancelled:"Cancelled",
};
const blockerText: Record<ConversationBlocker, string> = {
  none:"No blocker reported",worker:"Waiting for a worker",dependency:"Waiting for a dependency",
  input:"Input needed",approval:"Approval needed",verification:"Verification pending",unknown:"Blocker not available",
};
const selectionText = "I couldn't identify a visible goal. Ask for an overview or use a visible title.";
const normalizeTitle = (value: string) => value.normalize("NFC").toLowerCase();

/** Opt-in, structured conversation reader. The only side effects are bounded journal claims and references. */
export class ReadOnlyConversationHost {
  private readonly timeout: number;
  private readonly limit: number;
  private active = 0;
  private callbacks = 0; // keep hung host/model callbacks charged even after the caller times out

  constructor(private readonly options: ConversationOptions) {
    this.timeout = bounded(options.timeoutMs ?? 3000, 30_000, "timeout");
    this.limit = bounded(options.maxInFlight ?? 8, 32, "concurrency");
  }

  async handle(input: ConversationInput, transport: ConversationTransport): Promise<ConversationResult> {
    if (!input.binding || !id(input.binding.actorId) || !id(input.binding.conversationId)) return { status: "unauthenticated" };
    if (!id(input.messageId) || typeof input.text !== "string" || input.text.length > 2000 ||
        (input.inReplyTo !== undefined && !/^[a-f0-9]{64}(?![\s\S])/.test(input.inReplyTo))) return { status: "invalid" };
    const inReplyTo = input.inReplyTo;
    const text = input.text.replace(/\r\n?/g, "\n").trim().normalize("NFC");
    if (!text) return { status: "invalid" };
    if (this.active >= this.limit || this.callbacks >= this.limit) return { status: "budget" };
    const binding = Object.freeze({ actorId: input.binding.actorId, conversationId: input.binding.conversationId });
    const scopeKey = conversationScopeKey(binding);
    const key = digest(["axon.conversation.reply.v1", scopeKey, input.messageId]);
    let claim: ReturnType<ConversationJournal["claim"]>;
    try { claim = this.options.journal.claim(scopeKey, key, digest([text, inReplyTo ?? ""])); }
    catch { return { status:"unavailable" }; }
    if (claim.status !== "claimed") return { status:claim.status };
    const sequence = claim.sequence;
    const budget = new Error("callback budget");
    const abort = new AbortController();
    const end = performance.now() + this.timeout;
    const call = async <T>(fn: () => T | Promise<T>): Promise<T> => {
      if (this.callbacks >= this.limit) throw budget;
      const left = end - performance.now();
      if (left <= 0) throw new Error("conversation timeout");
      this.callbacks++;
      const work = Promise.resolve().then(fn).finally(() => { this.callbacks--; });
      let timer: ReturnType<typeof setTimeout> | undefined;
      try {
        const value = await Promise.race([work, new Promise<never>((_, reject) => {
          timer = setTimeout(() => { abort.abort(); reject(new Error("conversation timeout")); }, left);
        })]);
        if (performance.now() >= end) { abort.abort(); throw new Error("conversation timeout"); }
        return value;
      } finally { clearTimeout(timer); }
    };
    const read = async () => projection(await call(() => this.options.readScope(binding, abort.signal)));
    const delivery = async (reply: ConversationReply, disclosure: readonly ConversationGoal[]): Promise<ConversationResult> => {
      // Once a send starts, any exception/timeout is treated as uncertain; no other send occurs for this claim.
      try {
        const sent = await call(() => transport.send(binding, Object.freeze(reply), abort.signal,
          Object.freeze(disclosure.map(goal => Object.freeze({...goal})))));
        if (sent !== true) return { status:"uncertain" };
      } catch { return { status:"uncertain" }; }
      if (reply.code === "overview") {
        // If the local journal cannot confirm a reference, this already delivered reply still must not be replayed.
        try { this.options.journal.remember(scopeKey, sequence, disclosure.map(goal => digest([scopeKey, goal.id]))); } catch { /* leave reference absent */ }
      }
      return { status:"delivered", replyId:reply.id, code:reply.code };
    };
    const reply = (code: ConversationReplyCode, text: string, disclosure: readonly ConversationGoal[] = []) =>
      delivery({id:key,code,text}, disclosure);
    let ready = false;
    this.active++;
    try {
      const initial = await read();
      const writeIntent = /^(continue|approve|agree|同意|批准|继续)[。.!！]?$/i.test(text);
      const plan = initial && !writeIntent ? proposal(await call(() => this.options.propose(text, abort.signal))) : undefined;
      ready = !transport.ready || (await call(() => transport.ready!(binding, abort.signal))) === true;
      if (!ready) return {status:"unavailable"};

      const snapshot = await read(); // fresh disclosure scope AT egress readiness, before any goal lookup or reply rendering
      if (!initial || !snapshot) return await reply("denied", "This conversation does not have access to goal status.");
      if (writeIntent || plan?.kind === "read_only") {
        return await reply("read_only", "This conversation can only read goal status; it cannot continue or approve work.");
      }
      if (!plan) return await reply("unsupported", "I can only answer supported read-only goal questions.");
      const { goals, complete } = snapshot;
      if (plan.kind === "pending" || plan.kind === "blockers") {
        // Visibility establishes neither input nor approval authority. Report only goal state.
        const pending = plan.kind === "pending";
        const matches = goals.filter(goal => pending ?
          goal.phase === "waiting_input" || goal.phase === "waiting_approval" : goal.blocker !== "none");
        const heading = pending ? "Visible goals waiting for input or approval (not a statement of your authority):" :
          "Reported blockers for visible goals:";
        const items = matches.map(goal => `• ${goal.title}: ${pending ? phaseText[goal.phase] : blockerText[goal.blocker]}`);
        const prefix = complete ? "" : "Partial result: the host has not confirmed complete coverage of visible goals.\n";
        const code = complete ? (matches.length === 0 ? "empty" : plan.kind) : "partial";
        const text = prefix + (matches.length === 0 ?
          (complete ? "No matching visible goals." : "No matches in the available snapshot.") :
          [heading, ...items].join("\n"));
        // These lists intentionally have no ordinal references; only confirmed overviews create them.
        return await delivery({id:key,code,text,query:Object.freeze({kind:plan.kind,complete})}, matches);
      }
      if (plan.kind === "overview") {
        if (goals.length === 0) return await reply("empty", "No visible goals.");
        return await reply("overview", goals.map((goal, index) => `${index + 1}. ${goal.title}: ${phaseText[goal.phase]}`).join("\n"),
          goals);
      }
      let candidates: readonly ConversationGoal[];
      if ("title" in plan.target) {
        const needle = normalizeTitle(plan.target.title);
        candidates = goals.filter(goal => normalizeTitle(goal.title) === needle);
      } else {
        const previous = inReplyTo === undefined ? undefined :
          this.options.journal.selection(scopeKey, inReplyTo, sequence)[plan.target.previous - 1];
        candidates = goals.filter(goal => digest([scopeKey, goal.id]) === previous);
      }
      if (candidates.length > 1) return await reply("ambiguous", "More than one visible goal matches that title. Reply to an overview and choose a number.");
      if (candidates.length === 0) return await reply("not_found", selectionText);
      const goal = candidates[0];
      switch (plan.kind) {
        case "status": return await reply("status", `${goal.title}: ${phaseText[goal.phase]}.`, [goal]);
        case "blocker": return await reply("blocker", `${goal.title}: ${blockerText[goal.blocker]}.`, [goal]);
        case "decision": return await reply("decision", `${goal.title}: ${goal.phase === "waiting_approval" ? "Approval requested" :
          goal.phase === "waiting_input" ? "Input requested" : "No decision requested"}.`, [goal]);
      }
    } catch (error) {
      if (!ready || performance.now() >= end) return { status: error === budget ? "budget" : "unavailable" };
      return await reply("unavailable", "Goal status is temporarily unavailable.");
    } finally { this.active--; abort.abort(); }
  }
}
