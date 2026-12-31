import { z } from "zod";
import type { Effort, EffortProfiles } from "./types.js";

export const effortSchema = z.enum(["low", "medium", "high", "xhigh"]);

export function resolveProfile(input: { effort?: Effort }, options: {
  model?: string; effort?: Effort; profiles?: EffortProfiles;
}) {
  const requested = input.effort ?? options.effort;
  if (requested !== undefined) effortSchema.parse(requested);
  const profile = requested && options.profiles?.[requested];
  if (profile?.effort !== undefined) effortSchema.parse(profile.effort);
  const model = profile?.model ?? options.model;
  if (model !== undefined && !model.trim()) throw new Error("Empty runtime model");
  return { model, effort: profile?.effort ?? requested };
}
