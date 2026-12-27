import fs from "node:fs";
import path from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import type {
  AxonPlugin,
  ContinuationExecutor,
  DecisionPolicy,
  DecisionPolicyContext,
  GoalArbiter,
  GoalParentDecisionHandler,
  GoalParentNativeVerifier,
  InboundEvent,
  MonetaryMeteringAdapter,
  Notifier,
  NotificationDecisionContext,
  NotificationPolicy,
  PluginContext,
  SourceAdapter,
  WorkPlugin,
  TrustedGoalPrincipal,
} from "../../sdk/index.js";

/** An operator-controlled module path and its exact administrative identity. */
export type ModuleGoalPrincipal = readonly [modulePath: string, principalId: string, revision: string];
const principalComponent = /^[a-zA-Z0-9][a-zA-Z0-9_.:-]{0,127}(?![\s\S])/;
const localPath = (value: string) => path.isAbsolute(value) || value.startsWith("./") || value.startsWith("../");

function guardedFile(specifier: string): { url: string; identity: string } {
  const url = new URL(localPath(specifier) ? pathToFileURL(path.resolve(specifier)).href : import.meta.resolve(specifier));
  if (url.protocol !== "file:" || url.search || url.hash) throw new Error("trusted plugin startup requires local files");
  const filename = fs.realpathSync(fileURLToPath(url));
  const stat = fs.statSync(filename, { bigint: true });
  if (!stat.isFile()) throw new Error("trusted plugin startup requires regular module files");
  return { url: pathToFileURL(filename).href, identity: `${stat.dev}:${stat.ino}` };
}

/**
 * Holds Router-process plugins (SourceAdapters, WorkPlugins, DecisionPolicies, Notifiers).
 */
export class PluginRegistry {
  private readonly sources = new Map<string, SourceAdapter>();
  private readonly ambiguousSources = new Set<string>();
  private readonly workPlugins: WorkPlugin[] = [];
  private readonly workPluginNames = new Set<string>();
  private decisionPolicies: DecisionPolicy[] = [];
  private decisionPolicyNames = new Set<string>();
  private readonly notificationPolicies = new Map<string, NotificationPolicy>();
  private readonly continuationExecutors = new Map<string, ContinuationExecutor>();
  private readonly parentHandlers = new Map<string, GoalParentDecisionHandler>();
  private readonly parentHandlerPrincipals = new WeakMap<GoalParentDecisionHandler, {
    principal: TrustedGoalPrincipal; name: string; callback: GoalParentDecisionHandler["decide"];
    nativeCallback?: GoalParentDecisionHandler["decideNativeRoot"];
  }>();
  private readonly arbiters = new Map<string, GoalArbiter>();
  private readonly arbiterPrincipals = new WeakMap<GoalArbiter, { principal: TrustedGoalPrincipal; name: string; callback: GoalArbiter["decide"] }>();
  private readonly parentNativeVerifiers = new Map<string, GoalParentNativeVerifier>();
  private readonly parentNativePrincipals = new WeakMap<GoalParentNativeVerifier, {
    principal: TrustedGoalPrincipal; name: string; callback: GoalParentNativeVerifier["verify"];
  }>();
  private readonly monetaryMeters = new Map<string, MonetaryMeteringAdapter>();
  private readonly monetaryMeterPrincipals = new WeakMap<MonetaryMeteringAdapter, {
    principal: TrustedGoalPrincipal;
    name: string;
    verifyCallback: MonetaryMeteringAdapter["verifyUsageReceipt"];
    readCallback?: MonetaryMeteringAdapter["readUsageReceipt"];
  }>();
  private readonly goalDecisionNotifiers = new Map<string, Notifier>();
  private readonly goalDecisionNotifierPrincipals = new WeakMap<Notifier, {
    principal: TrustedGoalPrincipal; name: string; callback: Notifier["notify"];
  }>();
  private readonly notifiers = new Map<string, Notifier>();
  private readonly trustedPrincipalIds = new Set<string>();
  private readonly trustedPlugins = new WeakSet<AxonPlugin>();
  private readonly loadedPlugins = new WeakSet<AxonPlugin>();
  private readonly trustedCallbacks = new WeakSet<Function>();
  private readonly nativeResultPrincipals = new WeakMap<WorkPlugin,{principal:TrustedGoalPrincipal; callback:NonNullable<WorkPlugin["readNativeResult"]>}>();
  private readonly capabilityPolicies = new WeakMap<WorkPlugin, NonNullable<WorkPlugin["authorizeCapabilityGrant"]>>();
  private readonly verifierPrincipals = new WeakMap<WorkPlugin, { principal: TrustedGoalPrincipal; name: string; callback: WorkPlugin["verifyResult"] }>();
  private readonly followUps = new WeakMap<WorkPlugin, NonNullable<WorkPlugin["followUpRejected"]>>();
  private readonly executorPrincipals = new WeakMap<ContinuationExecutor, { principal: TrustedGoalPrincipal; name: string; callback: ContinuationExecutor["decide"] }>();

  /** The embedding host assigns a stable administrative principal. Plugin manifests/aliases do not. */
  async use(plugin: AxonPlugin, options?: { goalPrincipal?: TrustedGoalPrincipal }): Promise<void> {
    const identity = options?.goalPrincipal;
    const principal = identity ? Object.freeze({ principalId: identity.principalId, revision: identity.revision }) : undefined;
    // Once a protected route exists, stage legacy installs too: a later alias
    // in the same install must not leave an earlier public registration live.
    const stageLegacy = !principal && this.goalDecisionNotifiers.size > 0;
    const staged = !!principal || stageLegacy;
    const trustedWork: WorkPlugin[] = [];
    const legacyWork: WorkPlugin[] = [];
    const legacyExecutors = new Map<string, ContinuationExecutor>();
    const trustedExecutors: ContinuationExecutor[] = [];
    const trustedArbiters: GoalArbiter[] = [];
    const trustedParentHandlers: GoalParentDecisionHandler[] = [];
    const trustedGoalNotifiers: Notifier[] = [];
    const trustedParentNative: GoalParentNativeVerifier[] = [];
    const trustedMonetaryMeters: MonetaryMeteringAdapter[] = [];
    const pendingSources: [string, SourceAdapter][] = [];
    const pendingDecisions = new Map<string, DecisionPolicy>();
    const pendingNotifications = new Map<string, NotificationPolicy>();
    const pendingNotifiers = new Map<string, Notifier>();
    const stagedGenericNotifiers: Array<{ name: string; notifier: Notifier; callback: Notifier["notify"] }> = [];
    let registrationOpen = true;
    const assertOpen = () => {
      if (staged && !registrationOpen) throw new Error("trusted plugin registration context is closed");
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
        if (staged) pendingSources.push([source.name, source]);
        else this.installSource(source.name, source);
      },
      registerWorkPlugin: (wp) => {
        assertOpen();
        if (principal) { trustedWork.push(wp); return; }
        if (stageLegacy) { legacyWork.push(wp); return; }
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
        if (this.continuationExecutors.has(executor.name) || legacyExecutors.has(executor.name)) {
          throw new Error(`duplicate continuation executor '${executor.name}'`);
        }
        (stageLegacy ? legacyExecutors : this.continuationExecutors).set(executor.name, executor);
      },
      registerGoalArbiter: (arbiter) => {
        assertOpen();
        if (!principal) throw new Error("goal arbiter requires an explicit host principal");
        trustedArbiters.push(arbiter);
      },
      registerGoalParentDecisionHandler: (handler) => {
        assertOpen();
        if (!principal) throw new Error("goal parent decision handler requires an explicit host principal");
        trustedParentHandlers.push(handler);
      },
      registerGoalDecisionNotifier: (notifier) => {
        assertOpen();
        if (!principal) throw new Error("protected goal decision notifier requires an explicit host principal");
        trustedGoalNotifiers.push(notifier);
      },
      registerGoalParentNativeVerifier: (verifier) => {
        assertOpen();
        if (!principal) throw new Error("parent-native verification requires an explicit host principal");
        trustedParentNative.push(verifier);
      },
      registerMonetaryMeteringAdapter: (adapter) => {
        assertOpen();
        if (!principal) throw new Error("monetary metering adapter requires an explicit host principal");
        trustedMonetaryMeters.push(adapter);
      },
      registerDecisionPolicy: (dp) => {
        assertOpen();
        if (staged) { pendingDecisions.set(dp.name, dp); return; }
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
        (staged ? pendingNotifications : this.notificationPolicies).set(policy.name, policy);
      },
      registerNotifier: (notifier) => {
        assertOpen();
        const name = notifier.name;
        const callback = notifier.notify;
        if (this.goalNotifierConflictsWithGeneric(name, notifier, callback)) {
          throw new Error("protected goal notifier cannot alias a generic notifier");
        }
        if (staged) stagedGenericNotifiers.push({ name, notifier, callback });
        (staged ? pendingNotifiers : this.notifiers).set(name, notifier);
      },
    };
    try {
      await plugin.register(ctx);
      registrationOpen = false;
      if (principal) {
        const verifiers = trustedWork.map((wp) => ({ wp, name: wp.name, callback: wp.verifyResult,
          native: wp.readNativeResult, capability: wp.authorizeCapabilityGrant, followUp: wp.followUpRejected }));
        const executors = trustedExecutors.map((executor) => ({ executor, name: executor.name, callback: executor.decide }));
        const arbiters = trustedArbiters.map((arbiter) => ({ arbiter, name: arbiter.name, callback: arbiter.decide }));
        const parentHandlers = trustedParentHandlers.map((handler) => ({
          handler, name: handler.name, callback: handler.decide, nativeCallback: handler.decideNativeRoot,
        }));
        const goalNotifiers = trustedGoalNotifiers.map((notifier) => ({ notifier, name: notifier.name, callback: notifier.notify }));
        const genericStage = [...stagedGenericNotifiers,
          ...stagedGenericNotifiers.map(({ name, notifier }) => ({ name, notifier, callback: notifier.notify }))];
        const generic = [...genericStage,
          ...[...this.notifiers].map(([name, notifier]) => ({ name, notifier, callback: notifier.notify }))];
        if (genericStage.some(({ name, notifier, callback }) =>
          this.goalNotifierConflictsWithGeneric(name, notifier, callback)) ||
          goalNotifiers.some((candidate) => generic.some(({ name, notifier, callback }) =>
            candidate.name === name || candidate.name === notifier.name ||
            candidate.notifier === notifier || candidate.callback === callback))) {
          throw new Error("protected goal notifier cannot alias a generic notifier");
        }

        const parentNative = trustedParentNative.map((verifier) => ({ verifier, name: verifier.name, callback: verifier.verify }));
        const monetaryMeters = trustedMonetaryMeters.map((adapter) => ({
          adapter,
          name: adapter.name,
          verifyCallback: adapter.verifyUsageReceipt,
          readCallback: adapter.readUsageReceipt,
        }));
        const callbacks = [...verifiers.map((entry) => entry.callback), ...verifiers.flatMap(entry=>entry.native===undefined?[]:[entry.native]), ...verifiers.flatMap(entry=>entry.capability===undefined?[]:[entry.capability]), ...executors.map((entry) => entry.callback),
          ...verifiers.flatMap(entry => entry.followUp === undefined ? [] : [entry.followUp]),
          ...arbiters.map((entry) => entry.callback), ...parentHandlers.map((entry) => entry.callback),
          ...parentHandlers.flatMap((entry) => entry.nativeCallback === undefined ? [] : [entry.nativeCallback]),
          ...goalNotifiers.map((entry) => entry.callback), ...parentNative.map((entry) => entry.callback),
          ...monetaryMeters.map((entry) => entry.verifyCallback),
          ...monetaryMeters.flatMap((entry) => entry.readCallback === undefined ? [] : [entry.readCallback])];
        if (new Set(callbacks).size !== callbacks.length ||
            callbacks.some((cb) => typeof cb !== "function" || this.trustedCallbacks.has(cb)) ||
            new Set(verifiers.map((entry) => entry.name)).size !== verifiers.length ||
            new Set(executors.map((entry) => entry.name)).size !== executors.length ||
            verifiers.some((entry) => this.workPluginNames.has(entry.name)) ||
            executors.some((entry) => this.continuationExecutors.has(entry.name)) ||
            new Set(arbiters.map((entry) => entry.name)).size !== arbiters.length ||
            arbiters.some((entry) => this.arbiters.has(entry.name)) ||
            new Set(parentHandlers.map((entry) => entry.name)).size !== parentHandlers.length ||
            parentHandlers.some((entry) => this.parentHandlers.has(entry.name)) ||
            new Set(goalNotifiers.map((entry) => entry.name)).size !== goalNotifiers.length ||
            goalNotifiers.some((entry) => this.goalDecisionNotifiers.has(entry.name)) ||
            new Set(parentNative.map((entry) => entry.name)).size !== parentNative.length ||
            parentNative.some((entry) => this.parentNativeVerifiers.has(entry.name)) ||
            new Set(monetaryMeters.map((entry) => entry.name)).size !== monetaryMeters.length ||
            monetaryMeters.some((entry) => this.monetaryMeters.has(entry.name))) {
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
        for (const { wp, name, callback, native, capability, followUp } of verifiers) {
          if (typeof followUp === "function") this.followUps.set(wp, followUp);
          this.workPlugins.push(wp);
          this.workPluginNames.add(name);
          this.verifierPrincipals.set(wp, { principal, name, callback });
          if (native) this.nativeResultPrincipals.set(wp,{principal,callback:native});
          if (capability) this.capabilityPolicies.set(wp,capability);
        }
        for (const { executor, name, callback } of executors) {
          this.continuationExecutors.set(name, executor);
          this.executorPrincipals.set(executor, { principal, name, callback });
        }
        for (const { arbiter, name, callback } of arbiters) {
          this.arbiters.set(name, arbiter);
          this.arbiterPrincipals.set(arbiter, { principal, name, callback });
        }
        for (const { handler, name, callback, nativeCallback } of parentHandlers) {
          this.parentHandlers.set(name, handler);
          this.parentHandlerPrincipals.set(handler, { principal, name, callback, nativeCallback });
        }
        for (const { notifier, name, callback } of goalNotifiers) {
          this.goalDecisionNotifiers.set(name, notifier);
          this.goalDecisionNotifierPrincipals.set(notifier, { principal, name, callback });
        }
        for (const { verifier, name, callback } of parentNative) {
          this.parentNativeVerifiers.set(name, verifier);
          this.parentNativePrincipals.set(verifier, { principal, name, callback });
        }
        for (const { adapter, name, verifyCallback, readCallback } of monetaryMeters) {
          this.monetaryMeters.set(name, adapter);
          this.monetaryMeterPrincipals.set(adapter, { principal, name, verifyCallback, readCallback });
        }
        for (const cb of callbacks) this.trustedCallbacks.add(cb);
        for (const [name, source] of pendingSources) this.installSource(name, source);
        for (const [name, policy] of pendingNotifications) this.notificationPolicies.set(name, policy);
        for (const [name, notifier] of pendingNotifiers) this.notifiers.set(name, notifier);
        if (pendingDecisions.size) {
          this.decisionPolicies = decisions;
          this.decisionPolicyNames = decisionNames;
        }
      }
      if (stageLegacy) {
        if (stagedGenericNotifiers.some(({ name, notifier, callback }) =>
          this.goalNotifierConflictsWithGeneric(name, notifier, callback) ||
          this.goalNotifierConflictsWithGeneric(notifier.name, notifier, notifier.notify))) {
          throw new Error("protected goal notifier cannot alias a generic notifier");
        }
        const work = legacyWork.map((plugin) => ({ name: plugin.name, plugin }));
        if (work.some(({ name }) => this.workPlugins.some((plugin) => plugin.name === name && this.verifierPrincipals.has(plugin)))) {
          throw new Error("trusted verifier cannot be replaced");
        }
        if ([...legacyExecutors.keys()].some((name) => this.continuationExecutors.has(name))) {
          throw new Error("duplicate continuation executor");
        }
        for (const { name, plugin } of work) {
          const index = this.workPlugins.findIndex((entry) => entry.name === name);
          if (index >= 0) this.workPlugins[index] = plugin;
          else { this.workPlugins.push(plugin); this.workPluginNames.add(name); }
        }
        for (const [name, executor] of legacyExecutors) this.continuationExecutors.set(name, executor);
        for (const [name, source] of pendingSources) this.installSource(name, source);
        for (const [name, policy] of pendingNotifications) this.notificationPolicies.set(name, policy);
        for (const [name, notifier] of pendingNotifiers) this.notifiers.set(name, notifier);
        for (const [name, policy] of pendingDecisions) {
          const index = this.decisionPolicies.findIndex((item) => item.name === name);
          if (index >= 0) this.decisionPolicies[index] = policy;
          else { this.decisionPolicies.push(policy); this.decisionPolicyNames.add(name); }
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

  /** Trust is assigned only by the host. Omitting bindings preserves legacy loading. */
  async loadFromPaths(pluginPaths: string[], bindings?: readonly ModuleGoalPrincipal[]): Promise<void> {
    const plan = pluginPaths.map(rawPath => ({ rawPath, resolved: rawPath.startsWith(".") || rawPath.startsWith("/")
      ? pathToFileURL(path.resolve(rawPath)).href : rawPath, principal: undefined as TrustedGoalPrincipal | undefined }));
    if (bindings !== undefined) {
      const byUrl = new Map<string, typeof plan[number]>();
      const inodeKeys = new Set<string>();
      const principals = new Set(this.trustedPrincipalIds);
      for (const entry of plan) {
        const { url, identity } = guardedFile(entry.rawPath);
        if (byUrl.has(url) || inodeKeys.has(identity)) throw new Error("duplicate or aliased plugin module path");
        byUrl.set(url, entry);
        inodeKeys.add(identity);
        entry.resolved = url;
      }
      for (const binding of bindings) {
        if (!Array.isArray(binding) || binding.length !== 3 ||
            !binding.every(value => typeof value === "string") || !localPath(binding[0]) ||
            !principalComponent.test(binding[1]) || !principalComponent.test(binding[2])) {
          throw new Error("expected [local module path, principalId, revision] for each trusted plugin");
        }
        const entry = byUrl.get(guardedFile(binding[0]).url);
        if (!entry) throw new Error("trusted plugin binding does not match an explicit --plugin module");
        if (!localPath(entry.rawPath)) throw new Error("trusted plugins must be explicitly loaded by local path");
        if (entry.principal || principals.has(binding[1])) throw new Error("duplicate plugin binding or trusted goal principal");
        principals.add(binding[1]);
        entry.principal = { principalId: binding[1], revision: binding[2] };
      }
    }
    for (const { rawPath, resolved, principal } of plan) {
      const mod = (await import(resolved)) as {
        default?: AxonPlugin;
        plugin?: AxonPlugin;
      };
      if (principal && mod.default !== undefined && mod.plugin !== undefined && mod.default !== mod.plugin) {
        throw new Error(`Trusted plugin module ${rawPath} has ambiguous default and named exports`);
      }
      const candidate = mod.default ?? mod.plugin;
      if (!candidate || typeof candidate.register !== "function") {
        throw new Error(
          `Plugin module ${rawPath} does not export a valid AxonPlugin as default or named 'plugin'`,
        );
      }
      await this.use(candidate, principal ? { goalPrincipal: principal } : undefined);
    }
  }

  private installSource(name: string, source: SourceAdapter): void {
    // Passive lookup keeps its last-registration behavior. Execution requires
    // a unique name, including registrations in the same staged plugin.
    if (this.sources.has(name)) this.ambiguousSources.add(name);
    this.sources.set(name, source);
  }

  getUniqueSource(name: string): SourceAdapter | undefined {
    if (this.ambiguousSources.has(name)) throw new Error("Ambiguous --source registration");
    return this.sources.get(name);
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

  getTrustedNativeResultPrincipal(plugin:WorkPlugin):TrustedGoalPrincipal|undefined {
    const registration=this.nativeResultPrincipals.get(plugin);
    return registration?.callback===plugin.readNativeResult && registration?.principal===this.getTrustedVerifierPrincipal(plugin) ? registration?.principal : undefined;
  }

  getTrustedCapabilityPolicy(plugin: WorkPlugin) {
    const callback = this.capabilityPolicies.get(plugin);
    return callback && callback === plugin.authorizeCapabilityGrant && this.getTrustedVerifierPrincipal(plugin) ? callback.bind(plugin) : undefined;
  }

  getTrustedVerifierPrincipal(plugin: WorkPlugin): TrustedGoalPrincipal | undefined {
    const registered = this.verifierPrincipals.get(plugin);
    return registered?.name === plugin.name && registered.callback === plugin.verifyResult ? registered.principal : undefined;
  }

  getTrustedFollowUp(plugin: WorkPlugin) {
    const callback = this.followUps.get(plugin);
    const principal = this.getTrustedVerifierPrincipal(plugin);
    return principal && callback && callback === plugin.followUpRejected
      ? { principal, decide: callback.bind(plugin) } : undefined;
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

  getTrustedParentDecisionHandler(name: string):
      { principal: TrustedGoalPrincipal; invoke: GoalParentDecisionHandler["decide"];
        invokeNativeRoot?: GoalParentDecisionHandler["decideNativeRoot"] } | undefined {
    const handler = this.parentHandlers.get(name);
    const registered = handler && this.parentHandlerPrincipals.get(handler);
    if (handler && registered?.name === handler.name && registered.callback === handler.decide) {
      return { principal: registered.principal, invoke: registered.callback.bind(handler),
        ...(registered.nativeCallback && registered.nativeCallback === handler.decideNativeRoot
          ? { invokeNativeRoot: registered.nativeCallback.bind(handler) } : {}),
      };
    }
    return undefined;
  }

  private goalNotifierConflictsWithGeneric(name: string, notifier: Notifier, callback: Notifier["notify"]): boolean {
    return this.goalDecisionNotifiers.has(name) || [...this.goalDecisionNotifiers.values()].some((protectedRoute) =>
      protectedRoute === notifier || this.goalDecisionNotifierPrincipals.get(protectedRoute)?.callback === callback);
  }

  /** Capture the actual generic callback immediately before dispatch; a changed alias cannot enter fan-out. */
  getGenericNotifierInvoker(notifier: Notifier): Notifier["notify"] | undefined {
    const name = notifier.name;
    const callback = notifier.notify;
    return this.goalNotifierConflictsWithGeneric(name, notifier, callback) ? undefined : callback.bind(notifier);
  }

  getTrustedGoalDecisionNotifier(name: string):
      { principal: TrustedGoalPrincipal; invoke: Notifier["notify"] } | undefined {
    const notifier = this.goalDecisionNotifiers.get(name);
    const registered = notifier && this.goalDecisionNotifierPrincipals.get(notifier);
    if (notifier && registered?.name === notifier.name && registered.callback === notifier.notify) {
      return { principal: registered.principal, invoke: registered.callback.bind(notifier) };
    }
    return undefined;
  }

  getTrustedParentNativeVerifier(name: string):
      { principal: TrustedGoalPrincipal; invoke: GoalParentNativeVerifier["verify"] } | undefined {
    const verifier = this.parentNativeVerifiers.get(name);
    const registered = verifier && this.parentNativePrincipals.get(verifier);
    if (verifier && registered?.name === verifier.name && registered.callback === verifier.verify) {
      return { principal: registered.principal, invoke: registered.callback.bind(verifier) };
    }
    return undefined;
  }

  getTrustedMonetaryMeteringAdapter(name: string):
      {
        principal: TrustedGoalPrincipal;
        verify: MonetaryMeteringAdapter["verifyUsageReceipt"];
        read?: MonetaryMeteringAdapter["readUsageReceipt"];
      } | undefined {
    const adapter = this.monetaryMeters.get(name);
    const registered = adapter && this.monetaryMeterPrincipals.get(adapter);
    if (
      adapter &&
      registered?.name === adapter.name &&
      registered.verifyCallback === adapter.verifyUsageReceipt &&
      registered.readCallback === adapter.readUsageReceipt
    ) {
      return {
        principal: registered.principal,
        verify: registered.verifyCallback.bind(adapter),
        ...(registered.readCallback ? { read: registered.readCallback.bind(adapter) } : {}),
      };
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
