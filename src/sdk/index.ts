export * from "./types.js";
export { createActionableNotificationPolicy } from "./notification-policy.js";
import type { AxonPlugin } from "./types.js";

/**
 * Helper to define a typed Router-side AXON plugin.
 */
export function definePlugin(plugin: AxonPlugin): AxonPlugin {
  return plugin;
}
