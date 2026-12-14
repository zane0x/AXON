import { z } from "zod";
import { AuthScopeSchema, DeliverableSpecSchema } from "../../protocol/index.js";
import type { AuthScope } from "../../protocol/index.js";
import type { ChildTaskSpec } from "../../sdk/index.js";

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
