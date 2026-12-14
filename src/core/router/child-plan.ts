import { z } from "zod";
import { AuthScopeSchema, DeliverableSpecSchema } from "../../protocol/index.js";
import type { AuthScope } from "../../protocol/index.js";
import type { ChildPlanLimits, ChildTaskSpec } from "../../sdk/index.js";

const key = z.string().regex(/^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,63}$/);
export const ChildPlanSchema = z.array(z.object({
  key,
  title: z.string().min(1).max(200),
  goal: z.string().min(1).max(8000),
  phase: z.string().min(1).max(100),
  dependsOn: z.array(key).max(32).default([]),
  authScope: AuthScopeSchema,
  deliverableSpec: DeliverableSpecSchema,
  approvalPrompt: z.string().min(1).max(2000).optional(),
})).min(1).max(32);

export const ChildPlanLimitsSchema = z.object({
  maxConcurrent: z.number().int().min(1).max(Number.MAX_SAFE_INTEGER).optional(),
  maxStarts: z.number().int().min(0).max(Number.MAX_SAFE_INTEGER).optional(),
  startBefore: z.string().datetime({ offset: true })
    .refine((value) => Number.isFinite(Date.parse(value)), "invalid absolute start cutoff")
    .transform((value) => new Date(value).toISOString()).optional(),
}).strict();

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

export function normalizeChildPlan(children: ChildTaskSpec[], parent: AuthScope) {
  const sorted = (values: string[]) => [...new Set(values)].sort();
  const plan = children.map((child) => ({
    ...child,
    dependsOn: sorted(child.dependsOn ?? []),
    authScope: {
      ...child.authScope,
      allowedResources: sorted(child.authScope.allowedResources),
      allowedActions: sorted(child.authScope.allowedActions),
      forbiddenActions: sorted([...parent.forbiddenActions, ...child.authScope.forbiddenActions]),
    },
  })).sort((a, b) => a.key < b.key ? -1 : a.key > b.key ? 1 : 0);
  const byKey = new Map(plan.map((child) => [child.key, child]));
  if (byKey.size !== plan.length) throw new Error("duplicate child key");
  const path = new Set<string>();
  const visited = new Set<string>();
  const visit = (id: string) => {
    if (path.has(id)) throw new Error("cyclic child dependencies");
    if (visited.has(id)) return;
    const child = byKey.get(id);
    if (!child) throw new Error(`unknown dependency '${id}'`);
    path.add(id);
    for (const dep of child.dependsOn) visit(dep);
    path.delete(id);
    visited.add(id);
  };
  for (const child of plan) {
    if (!scopeWithin(child.authScope, parent)) throw new Error(`child '${child.key}' exceeds parent authorization`);
    if (child.authScope.allowedActions.some((act) => child.authScope.forbiddenActions.includes(act))) {
      throw new Error(`child '${child.key}' both allows and forbids an action`);
    }
    visit(child.key);
  }
  return plan;
}
