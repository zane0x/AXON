export * from "./types.js";
import type { AxonPlugin } from "./types.js";

/**
 * Helper to define a typed Router-side AXON plugin.
 */
export function definePlugin(plugin: AxonPlugin): AxonPlugin {
  return plugin;
}
