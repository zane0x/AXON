import type { AttemptResultPayload } from "../../protocol/index.js";
import {
  type InboundEvent,
  type SourceAdapter,
  type TaskPlan,
  type VerificationDecision,
  type WorkPlugin,
  type WorkPluginContext,
  type WorkPluginEventProposal,
  definePlugin,
} from "../../sdk/index.js";

export interface RawPanicAlert {
  eventId?: string;
  source?: string;
  occurredAt?: string;
  dedupKey?: string;
  subscriptionKey?: string;
  service?: string;
  panicType?: string;
  topFrame?: string;
  message?: string;
  stackTrace?: string;
  requiredResources?: string[];
}

export class PanicSourceAdapter implements SourceAdapter {
  readonly name = "panic-source";

  parse(raw: unknown): InboundEvent {
    const obj = (
      typeof raw === "object" && raw !== null ? raw : {}
    ) as RawPanicAlert;
    return {
      eventId: obj.eventId ?? `evt_${Date.now()}`,
      source: obj.source ?? "panic-webhook",
      kind: "panic_alert",
      occurredAt: obj.occurredAt ?? new Date().toISOString(),
      dedupKey: obj.dedupKey,
      subscriptionKey: obj.subscriptionKey,
      payload: obj as Record<string, unknown>,
      rawText: obj.message ?? obj.stackTrace,
    };
  }
}

export class PanicWorkPlugin implements WorkPlugin {
  readonly name = "panic";

  matches(event: InboundEvent): boolean {
    return (
      event.kind === "panic_alert" || event.kind === "panic_supplement"
    );
  }

  deriveGroupKey(event: InboundEvent): string | undefined {
    const p = event.payload;
    const service =
      typeof p.service === "string" && p.service ? p.service : "unknown-service";
    const panicType =
      typeof p.panicType === "string" && p.panicType
        ? p.panicType
        : "panic";
    const topFrame =
      typeof p.topFrame === "string" && p.topFrame
        ? p.topFrame
        : "unknown-frame";
    return `panic:${service}:${panicType}:${topFrame}`;
  }

  createInitialPlan(event: InboundEvent): TaskPlan {
    const p = event.payload;
    const service =
      typeof p.service === "string" && p.service ? p.service : "unknown-service";
    const panicType =
      typeof p.panicType === "string" && p.panicType
        ? p.panicType
        : "panic";
    const topFrame =
      typeof p.topFrame === "string" && p.topFrame ? p.topFrame : "unknown";
    const requiredResources = Array.isArray(p.requiredResources)
      ? p.requiredResources.filter((v): v is string => typeof v === "string")
      : [];

    return {
      title: `[Panic] ${service}: ${panicType} at ${topFrame}`,
      goal:
        `Investigate panic in service '${service}' (${panicType} at ${topFrame}) ` +
        `in read-only mode, locate root cause in source code and logs, and deliver verifiable evidence.`,
      phase: "investigate",
      authScope: {
        mode: "read_only",
        allowedResources: requiredResources,
        allowedActions: ["read_code", "read_logs", "inspect_recent_commits"],
        forbiddenActions: [
          "write_code",
          "git_commit",
          "git_push",
          "deploy",
          "modify_production",
        ],
        notes:
          "Alert receipt never grants write permission; read-only investigation only.",
      },
      requiredResources,
      deliverableSpec: {
        requiredEvidenceKinds: ["stack_frame", "code_location"],
        outputFormat: "structured_diagnosis",
        instructions:
          "Return conclusion, stack_frame and code_location evidence references, artifact refs, and unresolved items.",
      },
      context: {
        service,
        panicType,
        topFrame,
        initialPayload: p,
        rawText: event.rawText,
      },
    };
  }

  onEvent(
    _ctx: WorkPluginContext,
    event: InboundEvent,
  ): WorkPluginEventProposal {
    if (
      event.kind === "panic_supplement" ||
      event.payload.substantive === true
    ) {
      return {
        action: "update_input",
        substantive: true,
        summary:
          event.rawText ??
          (typeof event.payload.message === "string"
            ? event.payload.message
            : JSON.stringify(event.payload)),
      };
    }
    return {
      action: "attach_evidence",
      summary:
        event.rawText ??
        (typeof event.payload.message === "string"
          ? event.payload.message
          : `Coalesced ${event.kind}`),
    };
  }

  verifyResult(
    _ctx: WorkPluginContext,
    result: AttemptResultPayload,
    taskInputVersion: number,
  ): VerificationDecision {
    if (result.inputVersion < taskInputVersion) {
      return {
        status: "stale",
        summary: `Diagnosis bound to inputVersion ${result.inputVersion} is older than task inputVersion ${taskInputVersion}`,
        reasons: [`stale_input_version:${result.inputVersion}<${taskInputVersion}`],
      };
    }

    const reasons: string[] = [];
    const evidenceKinds = new Set(result.evidence.map((e) => e.kind));
    for (const reqKind of ["stack_frame", "code_location"]) {
      if (!evidenceKinds.has(reqKind)) {
        reasons.push(`missing_evidence:${reqKind}`);
      }
    }

    if (reasons.length > 0) {
      return {
        status: "rejected",
        summary: `Diagnosis rejected: missing required evidence (${reasons.join(", ")})`,
        reasons,
      };
    }

    if (result.unresolved.length > 0) {
      return {
        status: "needs_review",
        summary: `Diagnosis ready for review (${result.unresolved.length} unresolved item(s))`,
        reasons: ["unresolved_items_present"],
      };
    }

    return {
      status: "verified",
      summary: result.conclusion,
      reasons: ["required_evidence_present"],
    };
  }
}

export const panicPlugin = definePlugin({
  name: "panic-plugin",
  register(ctx) {
    ctx.registerSource(new PanicSourceAdapter());
    ctx.registerWorkPlugin(new PanicWorkPlugin());
  },
});
