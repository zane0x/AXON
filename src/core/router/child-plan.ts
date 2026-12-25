import { z } from "zod";
import { AuthScopeSchema, DeliverableSpecSchema, MonetaryMaxSpendSpecSchema } from "../../protocol/index.js";
import type { AuthScope } from "../../protocol/index.js";
import type { ChildPlanLimits, ChildTaskSpec } from "../../sdk/index.js";

const key = z.string().regex(/^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,63}$/);
// Dependency references: a sibling key ("t"), a path from the submitted plan
// root ("/a/t"), or an existing tree node by stable task ID ("task:<taskId>").
const dependencyRef = z.string().regex(
  /^([a-zA-Z0-9][a-zA-Z0-9_.-]{0,63}|\/[a-zA-Z0-9][a-zA-Z0-9_.-]{0,63}(\/[a-zA-Z0-9][a-zA-Z0-9_.-]{0,63})*|task:[A-Za-z0-9][A-Za-z0-9_.-]{0,127})$/,
);

export const OwnerReviewDeadlineSchema = z.string().datetime({ offset: true })
  .refine((value) => Number.isFinite(Date.parse(value)), "invalid goal-owner review cutoff")
  .transform((value) => new Date(value).toISOString());

export const ChildPlanLimitsSchema = z.object({
  maxConcurrent: z.number().int().min(1).max(Number.MAX_SAFE_INTEGER).optional(),
  maxStarts: z.number().int().min(0).max(Number.MAX_SAFE_INTEGER).optional(),
  startBefore: z.string().datetime({ offset: true })
    .refine((value) => Number.isFinite(Date.parse(value)), "invalid absolute start cutoff")
    .transform((value) => new Date(value).toISOString()).optional(),
}).strict();

const metadataId = z.string().regex(/^[a-z][a-z0-9_-]{0,31}$/);
export const ChildTaskMetadataSchema = z.object({
  taskKind: metadataId,
  executionProfile: metadataId,
  evidenceContract: z.string().regex(/^[a-z][a-z0-9_.-]{0,63}$/).optional(),
}).strict();

export const TaskReworkPolicySchema = z.object({
  affinity: z.enum(["none", "same_worker"]),
  maxReworks: z.number().int().min(0).max(Number.MAX_SAFE_INTEGER).optional(),
  reworkBefore: z.string().datetime({ offset: true })
    .refine((value) => Number.isFinite(Date.parse(value)), "invalid absolute rework cutoff")
    .transform((value) => new Date(value).toISOString()).optional(),
}).strict();

const childTaskSpecSchema: z.ZodType<ChildTaskSpec, z.ZodTypeDef, unknown> = z.lazy(() => z.object({
  key,
  title: z.string().min(1).max(200),
  goal: z.string().min(1).max(8000),
  phase: z.string().min(1).max(100),
  kind: z.enum(["task", "planning"]).optional(),
  dependsOn: z.array(dependencyRef).max(32).default([]),
  authScope: AuthScopeSchema,
  deliverableSpec: DeliverableSpecSchema,
  approvalPrompt: z.string().min(1).max(2000).optional(),
  ownerReviewBefore: OwnerReviewDeadlineSchema.optional(),
  ownerHandoffToParent: z.boolean().optional(),
  ownerParentStopHandoff: z.boolean().optional(),
  metadata: ChildTaskMetadataSchema.optional(),
  exclusiveWriteResources: z.object({
    resources: z.array(z.string().regex(/^[A-Za-z0-9][A-Za-z0-9_.:/-]{0,127}$/)).min(1).max(16),
    startBefore: OwnerReviewDeadlineSchema,
  }).strict().optional(),
  monetaryMaxSpend: MonetaryMaxSpendSpecSchema.optional(),
  reworkPolicy: TaskReworkPolicySchema.optional(),
  children: z.array(childTaskSpecSchema).min(1).max(32).optional(),
  childPlanLimits: ChildPlanLimitsSchema.optional(),
}).strict());

export const ChildPlanSchema = z.array(childTaskSpecSchema).min(1).max(32);

export function childPlanLimits(ceiling: ChildPlanLimits, requested: ChildPlanLimits): ChildPlanLimits {
  const limits: ChildPlanLimits = {};
  for (const key of ["maxConcurrent", "maxStarts"] as const) {
    const upper = ceiling[key];
    const proposed = requested[key];
    if (upper !== undefined && proposed !== undefined && proposed > upper) {
      throw new Error(`child plan exceeds configured ${key}`);
    }
    const value = proposed ?? upper;
    if (value !== undefined) limits[key] = value;
  }
  if (ceiling.startBefore !== undefined && requested.startBefore !== undefined &&
      Date.parse(requested.startBefore) > Date.parse(ceiling.startBefore)) {
    throw new Error("child plan exceeds configured startBefore");
  }
  const startBefore = requested.startBefore ?? ceiling.startBefore;
  if (startBefore !== undefined) limits.startBefore = startBefore;
  return limits;
}

export function scopeWithin(child: AuthScope, parent: AuthScope): boolean {
  return child.mode === parent.mode &&
    child.allowedResources.every((resource) => parent.allowedResources.includes(resource)) &&
    child.allowedActions.every((action) =>
      parent.allowedActions.includes(action) && !parent.forbiddenActions.includes(action)) &&
    parent.forbiddenActions.every((action) => child.forbiddenActions.includes(action));
}

/** A child spec after Router normalization: kind is explicit and nested
 * planning children are normalized recursively. `path` is relative to the
 * submitted plan root (for example "a/t"). */
export interface NormalizedChildTaskSpec extends Omit<ChildTaskSpec, "kind" | "children" | "dependsOn"> {
  kind: "task" | "planning";
  dependsOn: string[];
  path: string;
  children?: NormalizedChildTaskSpec[];
}

export const MAX_GOAL_TREE_DEPTH = 8;
export const MAX_GOAL_TREE_NODES = 128;

export function normalizeChildPlan(children: ChildTaskSpec[], parent: AuthScope): NormalizedChildTaskSpec[] {
  const sorted = (values: string[]) => [...new Set(values)].sort();
  let nodeCount = 0;

  const normalizeLevel = (
    specs: ChildTaskSpec[],
    parentScope: AuthScope,
    parentPath: string,
    depth: number,
  ): NormalizedChildTaskSpec[] => {
    if (depth > MAX_GOAL_TREE_DEPTH) throw new Error("goal tree exceeds maximum depth");
    const plan = specs.map((child): NormalizedChildTaskSpec => {
      nodeCount += 1;
      if (nodeCount > MAX_GOAL_TREE_NODES) throw new Error("goal tree exceeds maximum node count");
      const kind = child.kind ?? "task";
      if (kind === "task" && child.children !== undefined) {
        throw new Error(`child '${child.key}' is not a planning node but declares children`);
      }
      if (kind === "task" && child.childPlanLimits !== undefined) {
        throw new Error(`child '${child.key}' is not a planning node but declares childPlanLimits`);
      }
      if (kind === "planning" && child.reworkPolicy !== undefined) {
        throw new Error(`child '${child.key}' is a planning node and cannot declare reworkPolicy`);
      }
      if (kind === "planning" && child.monetaryMaxSpend !== undefined) {
        throw new Error(`child '${child.key}' is a planning node and cannot declare monetaryMaxSpend`);
      }
      const path = parentPath ? `${parentPath}/${child.key}` : child.key;
      const authScope: AuthScope = {
        ...child.authScope,
        allowedResources: sorted(child.authScope.allowedResources),
        allowedActions: sorted(child.authScope.allowedActions),
        forbiddenActions: sorted([...parentScope.forbiddenActions, ...child.authScope.forbiddenActions]),
      };
      if (!scopeWithin(authScope, parentScope)) {
        throw new Error(`child '${path}' exceeds parent authorization`);
      }
      if (authScope.allowedActions.some((act) => authScope.forbiddenActions.includes(act))) {
        throw new Error(`child '${path}' both allows and forbids an action`);
      }
      const { children: nested, metadata, reworkPolicy, exclusiveWriteResources, monetaryMaxSpend, ...rest } = child;
      if (exclusiveWriteResources && (kind !== "task" || authScope.mode !== "write_scoped" ||
          !exclusiveWriteResources.resources.every((resource) => authScope.allowedResources.includes(resource)) ||
          new Set(exclusiveWriteResources.resources).size !== exclusiveWriteResources.resources.length)) {
        throw new Error(`child '${path}' has an invalid exclusive write-resource declaration`);
      }
      let normalizedMetadata: ChildTaskSpec["metadata"];
      if (metadata !== undefined) {
        const parsed = ChildTaskMetadataSchema.safeParse(metadata);
        if (!parsed.success) throw new Error(`child '${path}' has invalid metadata`);
        normalizedMetadata = {
          taskKind: parsed.data.taskKind,
          executionProfile: parsed.data.executionProfile,
          ...(parsed.data.evidenceContract !== undefined
            ? { evidenceContract: parsed.data.evidenceContract } : {}),
        };
      }
      const normalizedReworkPolicy = reworkPolicy !== undefined
        ? {
            affinity: reworkPolicy.affinity,
            ...(reworkPolicy.maxReworks === undefined ? {} : { maxReworks: reworkPolicy.maxReworks }),
            ...(reworkPolicy.reworkBefore === undefined ? {} : { reworkBefore: reworkPolicy.reworkBefore }),
          }
        : undefined;
      return {
        ...rest,
        ...(exclusiveWriteResources ? { exclusiveWriteResources: {
          resources: sorted(exclusiveWriteResources.resources), startBefore: exclusiveWriteResources.startBefore,
        } } : {}),
        ...(monetaryMaxSpend !== undefined ? { monetaryMaxSpend: {
          costUnit: monetaryMaxSpend.costUnit, maxAmount: monetaryMaxSpend.maxAmount,
        } } : {}),
        ...(normalizedMetadata !== undefined ? { metadata: normalizedMetadata } : {}),
        ...(normalizedReworkPolicy !== undefined ? { reworkPolicy: normalizedReworkPolicy } : {}),
        kind,
        path,
        dependsOn: sorted(child.dependsOn ?? []),
        authScope,
        ...(nested !== undefined
          ? { children: normalizeLevel(nested, authScope, path, depth + 1) }
          : {}),
      };
    }).sort((a, b) => a.key < b.key ? -1 : a.key > b.key ? 1 : 0);
    if (new Set(plan.map((child) => child.key)).size !== plan.length) {
      throw new Error("duplicate child key");
    }
    return plan;
  };

  const plan = normalizeLevel(children, parent, "", 1);

  // Resolve in-tree dependency references and reject cycles. A planning node
  // also depends on each of its children for completion, so containment edges
  // participate in cycle detection (depending on your own descendant, or on
  // an ancestor, can never be satisfied).
  const byPath = new Map<string, NormalizedChildTaskSpec>();
  const collect = (nodes: NormalizedChildTaskSpec[]) => {
    for (const node of nodes) {
      byPath.set(node.path, node);
      if (node.children) collect(node.children);
    }
  };
  collect(plan);

  const resolveRef = (node: NormalizedChildTaskSpec, ref: string): string | null => {
    if (ref.startsWith("task:")) return null; // existing node, checked by the Router
    if (ref.startsWith("/")) {
      const target = ref.slice(1);
      if (!byPath.has(target)) throw new Error(`unknown dependency '${ref}'`);
      return target;
    }
    const parentPath = node.path.includes("/") ? node.path.slice(0, node.path.lastIndexOf("/")) : "";
    const target = parentPath ? `${parentPath}/${ref}` : ref;
    if (!byPath.has(target)) throw new Error(`unknown dependency '${ref}'`);
    return target;
  };

  const visiting = new Set<string>();
  const visited = new Set<string>();
  const visit = (path: string) => {
    if (visiting.has(path)) throw new Error("cyclic child dependencies");
    if (visited.has(path)) return;
    const node = byPath.get(path)!;
    visiting.add(path);
    for (const ref of node.dependsOn) {
      const target = resolveRef(node, ref);
      if (target !== null) visit(target);
    }
    for (const child of node.children ?? []) visit(child.path);
    visiting.delete(path);
    visited.add(path);
  };
  for (const path of byPath.keys()) visit(path);

  return plan;
}
