import path from "node:path";
import { pathToFileURL } from "node:url";
import type {
  AxonPlugin,
  InboundEvent,
  Notifier,
  PluginContext,
  SourceAdapter,
  WorkPlugin,
} from "../../sdk/index.js";

/**
 * Holds Router-process plugins (SourceAdapters, WorkPlugins, Notifiers).
 */
export class PluginRegistry {
  private readonly sources = new Map<string, SourceAdapter>();
  private readonly workPlugins: WorkPlugin[] = [];
  private readonly workPluginNames = new Set<string>();
  private readonly notifiers = new Map<string, Notifier>();

  async use(plugin: AxonPlugin): Promise<void> {
    const ctx: PluginContext = {
      registerSource: (source) => {
        this.sources.set(source.name, source);
      },
      registerWorkPlugin: (wp) => {
        if (this.workPluginNames.has(wp.name)) {
          const idx = this.workPlugins.findIndex((p) => p.name === wp.name);
          if (idx >= 0) this.workPlugins[idx] = wp;
        } else {
          this.workPluginNames.add(wp.name);
          this.workPlugins.push(wp);
        }
      },
      registerNotifier: (notifier) => {
        this.notifiers.set(notifier.name, notifier);
      },
    };
    await plugin.register(ctx);
  }

  async loadFromPaths(pluginPaths: string[]): Promise<void> {
    for (const rawPath of pluginPaths) {
      const resolved = rawPath.startsWith(".") || rawPath.startsWith("/")
        ? pathToFileURL(path.resolve(rawPath)).href
        : rawPath;
      const mod = (await import(resolved)) as {
        default?: AxonPlugin;
        plugin?: AxonPlugin;
      };
      const candidate = mod.default ?? mod.plugin;
      if (!candidate || typeof candidate.register !== "function") {
        throw new Error(
          `Plugin module ${rawPath} does not export a valid AxonPlugin as default or named 'plugin'`,
        );
      }
      await this.use(candidate);
    }
  }

  getSource(name: string): SourceAdapter | undefined {
    return this.sources.get(name);
  }

  listSources(): SourceAdapter[] {
    return [...this.sources.values()];
  }

  getWorkPlugin(name: string): WorkPlugin | undefined {
    return this.workPlugins.find((p) => p.name === name);
  }

  matchWorkPlugin(event: InboundEvent): WorkPlugin | undefined {
    return this.workPlugins.find((p) => p.matches(event));
  }

  listNotifiers(): Notifier[] {
    return [...this.notifiers.values()];
  }
}
