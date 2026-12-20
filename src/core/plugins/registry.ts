import path from "node:path";
import { pathToFileURL } from "node:url";
import type {
  AxonPlugin,
  ContinuationExecutor,
  DecisionPolicy,
  DecisionPolicyContext,
  GoalArbiter,
  InboundEvent,
  Notifier,
  NotificationDecisionContext,
  NotificationPolicy,
  PluginContext,
  SourceAdapter,
  WorkPlugin,
  TrustedGoalPrincipal,
} from "../../sdk/index.js";

/**
 * Holds Router-process plugins (SourceAdapters, WorkPlugins, DecisionPolicies, Notifiers).
 */
export class PluginRegistry {
  private readonly sources = new Map<string, SourceAdapter>();
  private readonly workPlugins: WorkPlugin[] = [];
  private readonly workPluginNames = new Set<string>();
  private decisionPolicies: DecisionPolicy[] = [];
  private decisionPolicyNames = new Set<string>();
  private readonly notificationPolicies = new Map<string, NotificationPolicy>();
  private readonly continuationExecutors = new Map<string, ContinuationExecutor>();
  private readonly arbiters = new Map<string, GoalArbiter>();
  private readonly arbiterPrincipals = new WeakMap<GoalArbiter, { principal: TrustedGoalPrincipal; name: string; callback: GoalArbiter["decide"] }>();
  private readonly notifiers = new Map<string, Notifier>();
  private readonly trustedPrincipalIds = new Set<string>();
  private readonly trustedPlugins = new WeakSet<AxonPlugin>();
  private readonly loadedPlugins = new WeakSet<AxonPlugin>();
  private readonly trustedCallbacks = new WeakSet<Function>();
  private readonly verifierPrincipals = new WeakMap<WorkPlugin, { principal: TrustedGoalPrincipal; name: string; callback: WorkPlugin["verifyResult"] }>();
  private readonly executorPrincipals = new WeakMap<ContinuationExecutor, { principal: TrustedGoalPrincipal; name: string; callback: ContinuationExecutor["decide"] }>();

  /** The embedding host assigns a stable administrative principal. Plugin manifests/aliases do not. */
  async use(plugin: AxonPlugin, options?: { goalPrincipal?: TrustedGoalPrincipal }): Promise<void> {
    const identity = options?.goalPrincipal;
    const principal = identity ? Object.freeze({ principalId: identity.principalId, revision: identity.revision }) : undefined;
    const trustedWork: WorkPlugin[] = [];
    const trustedExecutors: ContinuationExecutor[] = [];
    const trustedArbiters: GoalArbiter[] = [];
    const pendingSources = new Map<string, SourceAdapter>();
    const pendingDecisions = new Map<string, DecisionPolicy>();
    const pendingNotifications = new Map<string, NotificationPolicy>();
    const pendingNotifiers = new Map<string, Notifier>();
    let registrationOpen = true;
    const assertOpen = () => {
      if (principal && !registrationOpen) throw new Error("trusted plugin registration context is closed");
    };
    if (this.trustedPlugins.has(plugin)) throw new Error("trusted goal plugin cannot be re-registered");
    if (principal) {
      if (!/^[a-zA-Z0-9][a-zA-Z0-9_.:-]{0,127}$/.test(principal.principalId) ||
          !/^[a-zA-Z0-9][a-zA-Z0-9_.:-]{0,127}$/.test(principal.revision)) {
        throw new Error("invalid trusted goal principal id or revision");
      }
      if (this.loadedPlugins.has(plugin) || this.trustedPrincipalIds.has(principal.principalId)) {
        throw new Error("duplicate trusted goal principal or plugin registration");
      }
      this.trustedPrincipalIds.add(principal.principalId);
      this.trustedPlugins.add(plugin);
    } else {
      // A concurrently running (or partially failed) legacy load cannot be
      // promoted to a second, trusted interpretation of the same object.
      this.loadedPlugins.add(plugin);
    }
    const ctx: PluginContext = {
      registerSource: (source) => {
        assertOpen();
        (principal ? pendingSources : this.sources).set(source.name, source);
      },
      registerWorkPlugin: (wp) => {
        assertOpen();
        if (principal) { trustedWork.push(wp); return; }
        if (this.workPluginNames.has(wp.name)) {
          const idx = this.workPlugins.findIndex((p) => p.name === wp.name);
          if (idx >= 0) {
            if (this.verifierPrincipals.has(this.workPlugins[idx])) throw new Error("trusted verifier cannot be replaced");
            this.workPlugins[idx] = wp;
          }
        } else {
          this.workPluginNames.add(wp.name);
          this.workPlugins.push(wp);
        }
      },
      registerContinuationExecutor: (executor) => {
        assertOpen();
        if (principal) { trustedExecutors.push(executor); return; }
        if (this.continuationExecutors.has(executor.name)) throw new Error(`duplicate continuation executor '${executor.name}'`);
        this.continuationExecutors.set(executor.name, executor);
      },
      registerGoalArbiter: (arbiter) => {
        assertOpen();
        if (!principal) throw new Error("goal arbiter requires an explicit host principal");
        trustedArbiters.push(arbiter);
      },
      registerDecisionPolicy: (dp) => {
        assertOpen();
        if (principal) { pendingDecisions.set(dp.name, dp); return; }
        if (this.decisionPolicyNames.has(dp.name)) {
          const idx = this.decisionPolicies.findIndex((p) => p.name === dp.name);
          if (idx >= 0) this.decisionPolicies[idx] = dp;
        } else {
          this.decisionPolicyNames.add(dp.name);
          this.decisionPolicies.push(dp);
        }
      },
      registerNotificationPolicy: (policy) => {
        assertOpen();
        (principal ? pendingNotifications : this.notificationPolicies).set(policy.name, policy);
      },
      registerNotifier: (notifier) => {
        assertOpen();
        (principal ? pendingNotifiers : this.notifiers).set(notifier.name, notifier);
      },
    };
    try {
      await plugin.register(ctx);
      registrationOpen = false;
      if (principal) {
        const verifiers = trustedWork.map((wp) => ({ wp, name: wp.name, callback: wp.verifyResult }));
        const executors = trustedExecutors.map((executor) => ({ executor, name: executor.name, callback: executor.decide }));
        const arbiters = trustedArbiters.map((arbiter) => ({ arbiter, name: arbiter.name, callback: arbiter.decide }));
        const callbacks = [...verifiers.map((entry) => entry.callback), ...executors.map((entry) => entry.callback),
          ...arbiters.map((entry) => entry.callback)];
        if (new Set(callbacks).size !== callbacks.length ||
            callbacks.some((cb) => typeof cb !== "function" || this.trustedCallbacks.has(cb)) ||
            new Set(verifiers.map((entry) => entry.name)).size !== verifiers.length ||
            new Set(executors.map((entry) => entry.name)).size !== executors.length ||
            verifiers.some((entry) => this.workPluginNames.has(entry.name)) ||
            executors.some((entry) => this.continuationExecutors.has(entry.name)) ||
            new Set(arbiters.map((entry) => entry.name)).size !== arbiters.length ||
            arbiters.some((entry) => this.arbiters.has(entry.name))) {
          throw new Error("trusted goal roles cannot be aliased, duplicated, or replace an existing registration");
        }
        const decisions = [...this.decisionPolicies];
        const decisionNames = new Set(this.decisionPolicyNames);
        for (const [name, policy] of pendingDecisions) {
          const index = decisions.findIndex((entry) => entry.name === name);
          if (index < 0) decisions.push(policy);
          else decisions[index] = policy;
          decisionNames.add(name);
        }

        // Commit every staged registration together after all plugin code and validation.
        for (const { wp, name, callback } of verifiers) {
          this.workPlugins.push(wp);
          this.workPluginNames.add(name);
          this.verifierPrincipals.set(wp, { principal, name, callback });
        }
        for (const { executor, name, callback } of executors) {
          this.continuationExecutors.set(name, executor);
          this.executorPrincipals.set(executor, { principal, name, callback });
        }
        for (const { arbiter, name, callback } of arbiters) {
          this.arbiters.set(name, arbiter);
          this.arbiterPrincipals.set(arbiter, { principal, name, callback });
        }
        for (const cb of callbacks) this.trustedCallbacks.add(cb);
        for (const [name, source] of pendingSources) this.sources.set(name, source);
        for (const [name, policy] of pendingNotifications) this.notificationPolicies.set(name, policy);
        for (const [name, notifier] of pendingNotifiers) this.notifiers.set(name, notifier);
        if (pendingDecisions.size) {
          this.decisionPolicies = decisions;
          this.decisionPolicyNames = decisionNames;
        }
      }
      this.loadedPlugins.add(plugin);
    } catch (err) {
      registrationOpen = false;
      if (principal) {
        this.trustedPlugins.delete(plugin);
        this.trustedPrincipalIds.delete(principal.principalId);
      }
      throw err;
    }
  }

  /** Legacy file loading is intentionally unprivileged for goal ownership. */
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

  matchDecisionPolicy(ctx: DecisionPolicyContext): DecisionPolicy | undefined {
    return this.decisionPolicies.find((p) => (p.matches ? p.matches(ctx) : true));
  }

  getContinuationExecutor(name: string): ContinuationExecutor | undefined {
    return this.continuationExecutors.get(name);
  }

  getTrustedVerifierPrincipal(plugin: WorkPlugin): TrustedGoalPrincipal | undefined {
    const registered = this.verifierPrincipals.get(plugin);
    return registered?.name === plugin.name && registered.callback === plugin.verifyResult ? registered.principal : undefined;
  }

  getTrustedOwnerPrincipal(executor: ContinuationExecutor): TrustedGoalPrincipal | undefined {
    const registered = this.executorPrincipals.get(executor);
    return registered?.name === executor.name && registered.callback === executor.decide ? registered.principal : undefined;
  }

  getGoalArbiter(name: string): GoalArbiter | undefined {
    return this.arbiters.get(name);
  }

  getTrustedArbiterRegistration(arbiter: GoalArbiter): { principal: TrustedGoalPrincipal; invoke: GoalArbiter["decide"] } | undefined {
    const registered = this.arbiterPrincipals.get(arbiter);
    if (registered?.name === arbiter.name && registered.callback === arbiter.decide) {
      return { principal: registered.principal, invoke: registered.callback.bind(arbiter) };
    }
    return undefined;
  }

  hasDecisionPolicies(): boolean {
    return this.decisionPolicies.length > 0;
  }

  hasNotificationPolicies(): boolean {
    return this.notificationPolicies.size > 0;
  }

  matchNotificationPolicy(context: NotificationDecisionContext): NotificationPolicy | undefined {
    return [...this.notificationPolicies.values()].find((p) => p.matches?.(context) ?? true);
  }

  listNotifiers(): Notifier[] {
    return [...this.notifiers.values()];
  }
}
