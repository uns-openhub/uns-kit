import { readQueuedMqttHandoverGrant } from "../runtime/queued-handover-mqtt.js";
import { retainedStoreDigest } from "../runtime/retained-store-files.js";
import { validateApplicationHandoverContract, type ApplicationHandoverState } from "../runtime/application-handover-state.js";
import { MQTT_DRAIN_HANDLER, MQTT_DRAIN_READY_EVENT, mqttCooperativeStopRequestSchema, drainMqttForMigration, type MqttDrainReceipt } from "../runtime/mqtt-drain.js";
import {
  QueuedHandoverRuntime, queuedHandoverSourceRecoveryLaunch, queuedHandoverTargetLaunch,
  readQueuedHandoverState, type QueuedHandoverAdapter,
} from "../runtime/queued-handover.js";
import { randomBytes } from "crypto";

import logger from "../logger.js";
import { IMqttParameters } from "../uns-mqtt/mqtt-interfaces.js";
import MqttProxy from "../uns-mqtt/mqtt-proxy.js";
import type { MqttSubscriptionStatus } from "../uns-mqtt/subscription-readiness.js";
import { MqttTopicBuilder } from "../uns-mqtt/mqtt-topic-builder.js";
import UnsMqttProxy from "../uns-mqtt/uns-mqtt-proxy.js";
import type { UnsMqttProxyStopOptions } from "../uns-mqtt/uns-mqtt-proxy.js";
import { HandoverManager } from "./handover-manager.js";
import { validateHandoverShutdown, type HandoverShutdownHooks } from "./handover-shutdown.js";
// Import configuration and initialization modules.
import { MQTT_UPDATE_INTERVAL, PACKAGE_INFO } from "./process-config.js";
import { type UnsServiceMetadata, type UnsServiceMetadataInput, buildUnsServiceMetadata } from "./service-metadata.js";
import { StatusMonitor } from "./status-monitor.js";
import { IUnsMessage, IUnsParameters, IUnsProcessParameters, UnsEvents } from "./uns-interfaces.js";
import { UnsPacket } from "./uns-packet.js";

/**
 * UnsProxyProcess is responsible for managing the process lifecycle,
 * configuring MQTT (subscriptions and publishing for status updates), and
 * handling UNS proxy instances.
 *
 * It leverages HandoverManager for handover events and StatusMonitor for health reporting.
 */
export type UnsProxyProcessPluginMethod = (this: UnsProxyProcess, ...args: unknown[]) => unknown;

export type UnsProxyProcessPluginMethods = Record<string, UnsProxyProcessPluginMethod>;

export interface UnsProxyProcessPluginApi {
  version: number;
  define(methods: UnsProxyProcessPluginMethods): void;
  UnsProxyProcess: typeof UnsProxyProcess;
}

export type UnsProxyProcessPlugin = (api: UnsProxyProcessPluginApi) => void;

class UnsProxyProcess {
  private active: boolean = false;
  /** Ownership gate for timers/pollers. Not transport readiness or durability. */
  public isActive(): boolean { return this.active && !this.shutdownPromise && !this.migrationDrainPromise; }
  private processStatusTopic: string;
  private readonly mqttSubscriptions = new Map<string, { subscriptions: MqttSubscriptionStatus[]; omitted: number }>();
  private mqttSubscriptionTimer?: ReturnType<typeof setInterval>;
  private processName: string;
  private processId: string;
  private handoverId: string | undefined;
  private readonly queuedHandoverTarget = queuedHandoverTargetLaunch();
  private readonly queuedHandoverRecovery = queuedHandoverSourceRecoveryLaunch();
  private queuedHandover?: QueuedHandoverRuntime;
  private queuedHandoverAutoObserver = false;
  private stopQueuedMqttHandover?: () => void;
  private queuedHandoverFenced = false;
  private statefulHandover: boolean = false;
  private applicationHandoverState?: ApplicationHandoverState;
  private handoverReady = true;
  private cooperativeStopHandler?: (message: unknown) => void;
  private signalStopHandler?: () => void;
  private pendingHandover?: { instanceMode: string; handover: boolean };
  private readyToActivate: Promise<void> = Promise.resolve();
  private markReady?: () => void;
  private signalCleanupInstalled = false;
  private lifecycleParticipants: HandoverShutdownHooks[] = [];
  public usesStatefulHandover(): boolean { return this.statefulHandover; }
  public registerLifecycleParticipant(hooks: HandoverShutdownHooks): void {
    validateHandoverShutdown(hooks);
    this.lifecycleParticipants.push(hooks);
  }
  /** API-only runtimes explicitly initialize the same ownership protocol as MQTT apps. */
  public async prepareHandover(instanceMode: string, handover: boolean): Promise<void> {
    await this.waitForProcessConnection();
    if (!this.handoverManager) {
      if (!this.handoverReady) {
        if (this.pendingHandover && (this.pendingHandover.instanceMode !== instanceMode || this.pendingHandover.handover !== handover))
          throw Error("All proxies in one owner must use the same handover configuration");
        this.pendingHandover = { instanceMode, handover };
      } else this.initHandoverManager(instanceMode, handover, this.handoverId);
    }
  }
  private handoverShutdown: HandoverShutdownHooks | undefined;
  private unsMqttProxies: UnsMqttProxy[];
  private unsApiProxies: unknown[];
  private processMqttProxy: MqttProxy;
  private handoverManager: HandoverManager;
  private statusMonitor: StatusMonitor;
  private serviceMetadataTopic: string;
  private shutdownPromise: Promise<void> | null = null;
  private migrationDrainPromise: Promise<MqttDrainReceipt> | null = null;
  private migrationDrainHandler?: () => Promise<MqttDrainReceipt>;

  // Plugin
  static pluginApiVersion = 1;
  private static registered = new Set<UnsProxyProcessPlugin>();
  private static registeredMethodNames = new Set<string>();
  private static applied = false;

  static use(plugin: UnsProxyProcessPlugin) {
    if (this.registered.has(plugin)) return this;
    this.registered.add(plugin);
    if (this.applied) this.applyPlugin(plugin);
    return this;
  }

  private static applyPlugin(plugin: UnsProxyProcessPlugin) {
    const define: UnsProxyProcessPluginApi["define"] = (methods) => {
      for (const [name, fn] of Object.entries(methods)) {
        if (typeof fn !== "function") {
          throw new TypeError(`UnsProxyProcess plugin attempted to register non-function member \"${name}\".`);
        }
        if (this.registeredMethodNames.has(name) || Reflect.has(this.prototype, name)) {
          throw new Error(`UnsProxyProcess plugin attempted to overwrite existing member \"${name}\".`);
        }
        Object.defineProperty(this.prototype, name, {
          value: fn,
          writable: true,
          configurable: true,
          enumerable: false,
        });
        this.registeredMethodNames.add(name);
      }
    };

    plugin({
      define,
      version: this.pluginApiVersion,
      UnsProxyProcess: this,
    });
  }

  private static applyAll() {
    if (this.applied) return;
    this.applied = true;
    for (const p of this.registered) this.applyPlugin(p);
  }

  // References for cleanup.
  private mqttInputHandler: (event: any) => void;

  constructor(mqttHost: string, unsProxyProcessParameters: IUnsProcessParameters) {
    const priorQueuedHandover = readQueuedHandoverState(process.cwd());
    if (!this.queuedHandoverTarget && !this.queuedHandoverRecovery && priorQueuedHandover &&
        (priorQueuedHandover.pending || priorQueuedHandover.role !== "target" ||
          priorQueuedHandover.evidence.at(-1)?.phase !== "target-released"))
      throw Error("Previous queued handover still fences this process");
    if (this.queuedHandoverTarget && this.queuedHandoverRecovery) throw Error("Conflicting queued handover launch roles");
    (this.constructor as typeof UnsProxyProcess).applyAll(); // Activate all the plugins

    this.unsMqttProxies = [];
    this.unsApiProxies = [];
    if (!unsProxyProcessParameters?.processName) {
      throw new Error("UnsProxyProcess requires a processName in configuration.");
    }
    validateHandoverShutdown(unsProxyProcessParameters.handoverShutdown);
    validateApplicationHandoverContract(unsProxyProcessParameters.handoverState);
    this.applicationHandoverState = unsProxyProcessParameters.handoverState;
    if (unsProxyProcessParameters.deferHandoverUntilReady) {
      this.handoverReady = false;
      this.readyToActivate = new Promise(resolve => { this.markReady = resolve; });
    }
    const suppliedHooks = unsProxyProcessParameters.handoverShutdown;
    this.handoverShutdown = {
      timeoutMs: suppliedHooks?.timeoutMs ?? 30_000,
      onRelease: () => {
        suppliedHooks?.onRelease?.();
        for (const hooks of this.lifecycleParticipants) hooks.onRelease?.();
      },
      onActivate: async () => {
        await this.readyToActivate;
        await suppliedHooks?.onActivate?.();
        for (const hooks of this.lifecycleParticipants) await hooks.onActivate?.();
      },
      drain: async () => {
        // HTTP requests finish before application-owned resources are closed.
        for (const hooks of this.lifecycleParticipants) await hooks.drain();
        await suppliedHooks?.drain();
      },
    };
    this.statefulHandover = unsProxyProcessParameters.handoverProtocol === "correlated-v2";
    this.processName = unsProxyProcessParameters.processName;
    this.processId = randomBytes(16).toString("hex");
    this.handoverId = unsProxyProcessParameters.handoverId ?? process.env["UNS_HANDOVER_ID"];
    const { name: packageName, version } = PACKAGE_INFO;

    // Instantiate the topic builder.
    const topicBuilder = new MqttTopicBuilder(
      `uns-infra/${MqttTopicBuilder.sanitizeTopicPart(packageName)}/${MqttTopicBuilder.sanitizeTopicPart(version)}/${MqttTopicBuilder.sanitizeTopicPart(this.processName)}/`,
    );

    // Generate topics.
    const processStatusTopic = topicBuilder.getProcessStatusTopic();
    const handoverTopic = topicBuilder.getHandoverTopic();
    const wildcardActiveTopic = topicBuilder.getWildcardActiveTopic();
    const serviceMetadataTopic = topicBuilder.getServiceMetadataTopic();

    this.processStatusTopic = processStatusTopic;
    this.serviceMetadataTopic = serviceMetadataTopic;

    // Configure MQTT topics for subscription.
    const mqttSubToTopics = unsProxyProcessParameters?.mqttSubToTopics ?? [wildcardActiveTopic, handoverTopic];
    const mqttParameters: IMqttParameters = {
      mqttSubToTopics,
      username: unsProxyProcessParameters?.username ?? "",
      password: unsProxyProcessParameters?.password ?? "",
      mqttSSL: unsProxyProcessParameters?.mqttSSL ?? false,
      statusTopic: this.processStatusTopic,
      clientId: unsProxyProcessParameters?.clientId ?? `${this.processName}-${this.processId}`,
      hosts: unsProxyProcessParameters?.hosts,
      servers: unsProxyProcessParameters?.servers,
      port: unsProxyProcessParameters?.port,
      protocol: unsProxyProcessParameters?.protocol,
      keepalive: unsProxyProcessParameters?.keepalive,
      clean: unsProxyProcessParameters?.clean,
      connectTimeout: unsProxyProcessParameters?.connectTimeout,
      reconnectPeriod: unsProxyProcessParameters?.reconnectPeriod,
      reconnectOnConnackError: unsProxyProcessParameters?.reconnectOnConnackError,
      resubscribe: unsProxyProcessParameters?.resubscribe,
      queueQoSZero: unsProxyProcessParameters?.queueQoSZero,
      rejectUnauthorized: unsProxyProcessParameters?.rejectUnauthorized ?? false,
      properties: unsProxyProcessParameters?.properties,
      ca: unsProxyProcessParameters?.ca,
      cert: unsProxyProcessParameters?.cert,
      key: unsProxyProcessParameters?.key,
      servername: unsProxyProcessParameters?.servername,
    };

    // Initialize MQTT proxy and start connection.
    this.processMqttProxy = new MqttProxy(mqttHost, this.processName, mqttParameters);
    this.processMqttProxy.start();

    // Instantiate and start the StatusMonitor for memory and status updates.
    this.statusMonitor = new StatusMonitor(
      this.processMqttProxy,
      this.processStatusTopic,
      () => this.active,
      MQTT_UPDATE_INTERVAL,
      MQTT_UPDATE_INTERVAL,
      { processName: this.processName, processId: this.processId },
    );
    this.statusMonitor.start();
  }

  /**
   * Initializes the HandoverManager instance and sets up event listeners for handover and MQTT input events.
   * Determines handover and force start modes based on process arguments.
   */
  private initHandoverManager(instanceMode: string, handover: boolean, handoverId?: string) {
    const handoverRequestEnabled = instanceMode == "handover" ? true : false;
    const forceStartEnabled = instanceMode == "force" ? true : false;

    this.handoverManager = new HandoverManager(
      this.processName,
      this.processId,
      this.processMqttProxy,
      this.unsMqttProxies,
      handoverRequestEnabled,
      handover ?? true,
      forceStartEnabled,
      handoverId,
      this.handoverShutdown,
      this.statefulHandover,
      this.applicationHandoverState,
      Boolean(this.queuedHandoverTarget || this.queuedHandoverRecovery) || this.queuedHandoverFenced,
    );

    // Listen for handover events.
    this.handoverManager.event.on("handoverManager", (event) => {
      this.active = event.active;
    });

    // Delegate MQTT events to the HandoverManager.
    this.mqttInputHandler = async (event: UnsEvents["input"]) => {
      if (this.handoverReady === false) return;
      await this.handoverManager.handleMqttMessage(event);
    };
    this.processMqttProxy.event.on("input", this.mqttInputHandler);
  }

  /**
   * Creates a new UNS proxy instance and stores it for future management.
   */
  public async createUnsMqttProxy(
    mqttHost: string,
    instanceName: string,
    instanceMode: string,
    handover: boolean,
    unsParameters?: IUnsParameters,
  ): Promise<UnsMqttProxy> {
    if (unsParameters?.publishQueue && unsParameters.publishQueue.enabled !== false && handover) {
      throw new Error("Persistent MQTT output requires handover=false and one owner; legacy RAM handover does not transfer an outbox");
    }
    // Wait until the MQTT connection is established before proceeding.
    await this.waitForProcessConnection();

    await this.prepareHandover(instanceMode, handover);

    const resolvedUnsParameters: IUnsParameters = {
      ...(unsParameters ?? {}),
      clientId: unsParameters?.clientId ?? `${this.processName}-${instanceName}-${this.processId}`,
    };
    if (this.statefulHandover && !resolvedUnsParameters?.handoverStateContract) throw Error("correlated-v2 requires a calculation-state contract for every MQTT proxy");
    if (this.statefulHandover && this.applicationHandoverState) {
      resolvedUnsParameters.handoverStateContract += `|application:${this.applicationHandoverState.contract}`;
    }
    if (this.queuedHandoverFenced) throw Error("Cannot add MQTT channels after the queued handover boundary");
    const unsMqttProxy = new UnsMqttProxy(
      mqttHost, this.processName, instanceName, resolvedUnsParameters, false, false,
      Boolean(this.queuedHandoverTarget || this.queuedHandoverRecovery),
    );

    // Listen for UNS proxy producing topics and publish them via MQTT.
    unsMqttProxy.event.on("unsProxyProducedTopics", (event) => {
      this.processMqttProxy.publish(event.statusTopic, JSON.stringify(event.producedTopics));
    });

    // Listen for UNS proxy status events and publish them via MQTT.
    unsMqttProxy.event.on("mqttProxyStatus", (event) => {
      const time = UnsPacket.formatToISO8601(new Date());
      const unsMessage: IUnsMessage = { data: { time, value: event.value, uom: event.uom } };
      UnsPacket.unsPacketFromUnsMessage(unsMessage).then((packet) => {
        this.processMqttProxy.publish(event.statusTopic, JSON.stringify(packet));
      });
    });

    unsMqttProxy.event.on("mqttSubscriptionStatus", subscriptions => {
      this.reportMqttSubscriptions(instanceName, subscriptions);
    });
    this.unsMqttProxies.push(unsMqttProxy);
    if (unsMqttProxy.hasConfiguredQueuedOutput() && !this.queuedHandover && !this.queuedHandoverTarget && !this.queuedHandoverRecovery) {
      if (readQueuedHandoverState(process.cwd())) await unsMqttProxy.observeQueuedHandoverOutput();
      this.registerQueuedHandover({}, true);
    }
    return unsMqttProxy;
  }

  /** Publish bounded transport evidence for a proxy or a standalone SDK subscriber. */
  public reportMqttSubscriptions(connectionName: string, rows: MqttSubscriptionStatus[]): void {
    if (!connectionName || /[/+#\0]/.test(connectionName)) return;
    const subscriptions = rows.filter(row => Buffer.byteLength(row.filter) <= 1024).slice(0, 256);
    if (rows.length === 0 && !this.mqttSubscriptions.has(connectionName)) return;
    this.mqttSubscriptions.set(connectionName, { subscriptions, omitted: rows.length - subscriptions.length });
    this.publishMqttSubscriptions(connectionName);
    this.mqttSubscriptionTimer ??= setInterval(() => {
      for (const name of this.mqttSubscriptions.keys()) this.publishMqttSubscriptions(name);
    }, 15_000).unref();
  }

  private publishMqttSubscriptions(connectionName: string): void {
    const snapshot = this.mqttSubscriptions.get(connectionName);
    if (!snapshot || !this.processMqttProxy.isConnected) return;
    void this.processMqttProxy.publish(this.processStatusTopic + connectionName + "/mqtt-subscriptions",
      JSON.stringify({ version: 1, observedAt: new Date().toISOString(), ...snapshot }))
      .catch((): void => {});
  }

  public async waitForProcessConnection(): Promise<void> {
    while (!this.processMqttProxy?.isConnected) {
      await new Promise((resolve) => setTimeout(resolve, 100));
    }
  }

  /**
   * Publishes retained product/system service metadata for controller discovery.
   *
   * The payload is intentionally separate from the volatile active/alive status
   * topics. Controllers can combine this retained identity/capability metadata
   * with live process status to decide whether a service is currently healthy.
   */
  public async publishServiceMetadata(metadata: UnsServiceMetadataInput): Promise<UnsServiceMetadata> {
    await this.waitForProcessConnection();
    const resolved = buildUnsServiceMetadata({
      processName: this.processName,
      processId: this.processId,
      metadata,
    });
    await this.processMqttProxy.publish(this.serviceMetadataTopic, JSON.stringify(resolved), { retain: true });
    return resolved;
  }

  /** Register launch-correlated queue status and optional durable ingress participation. */
  public async enableQueuedHandover(adapter: QueuedHandoverAdapter = {}): Promise<void> {
    if (!adapter.queueIdentity && (this.queuedHandoverTarget || this.queuedHandoverRecovery || readQueuedHandoverState(process.cwd())))
      await Promise.all(this.unsMqttProxies.map((proxy) => proxy.observeQueuedHandoverOutput()));
    this.registerQueuedHandover(adapter, false);
  }

  private registerQueuedHandover(adapter: QueuedHandoverAdapter, automatic: boolean): void {
    if (this.queuedHandover && !this.queuedHandoverAutoObserver) throw Error("Queued handover adapter already registered");
    const launchId = process.env["UNS_HANDOVER_LAUNCH_ID"];
    if (!launchId) return;
    const qos0Inputs = this.unsMqttProxies.filter((proxy) => proxy.hasQueuedHandoverQos0Input());
    if (adapter.inputBoundary?.kind === "mqtt-qos0-gap-v1" && !qos0Inputs.length)
      throw Error("Queued QoS 0 handover requires an SDK-managed inlet");
    const managedNamespace = () => {
      const configured = this.unsMqttProxies.filter((proxy) => proxy.hasConfiguredQueuedOutput());
      return configured.length === 1 ? configured[0]!.getQueuedHandoverManagedNamespace() : undefined;
    };
    this.stopQueuedMqttHandover?.();
    this.stopQueuedMqttHandover = undefined;
    this.queuedHandover?.close();
    this.queuedHandover = new QueuedHandoverRuntime({
      directory: process.cwd(),
      launchId,
      target: this.queuedHandoverTarget,
      recovery: this.queuedHandoverRecovery,
      adapter,
      outputs: () => this.unsMqttProxies,
      sourceInputActive: () => this.isActive(),
      qos0InputReady: (subscribed) => qos0Inputs.length > 0 && qos0Inputs.every((proxy) => proxy.queuedHandoverQos0InputReady(subscribed)),
      managedOutput: {
        identity: () => managedNamespace()?.identity,
        targetCapacityAvailable: () => managedNamespace()?.capacityAvailable === true,
        assertTargetEffectsHeld: () => {
          for (const proxy of this.unsMqttProxies) proxy.assertQueuedHandoverOutputHeld();
        },
      },
      fenceLegacyHandover: (role) => {
        if (role === "source" && !this.isActive())
          throw Error("Queued handover source is not the active MQTT owner");
        this.handoverManager?.suspendForQueuedHandover();
        this.queuedHandoverFenced = true;
      },
      targetReleased: () => {
        if (this.shutdownPromise || this.migrationDrainPromise) return;
        this.active = true;
        void this.activateQueuedLifecycleParticipants();
      },
    });
    this.queuedHandoverAutoObserver = automatic;
    const grantFile = process.env["UNS_QUEUED_MQTT_GRANT_FILE"];
    const managedGrantFile = process.env["UNS_QUEUED_MQTT_MANAGED_GRANT_FILE"];
    if (!grantFile) this.queuedHandover.listen();
    const file = grantFile || managedGrantFile;
    if (!file || this.queuedHandoverRecovery || (this.queuedHandoverTarget && !grantFile)) return;
    const runtime = this.queuedHandover;
    const initialTarget = this.queuedHandoverTarget;
    let peer: ReturnType<MqttProxy["startQueuedMqttHandover"]> | undefined;
    let warned = false;
    const poll = setInterval(() => {
      if (!this.processMqttProxy.isConnected || (peer && !peer.completed)) return;
      try {
        const grant = readQueuedMqttHandoverGrant(file);
        if (!grant) return;
        const { binding, inputQos } = grant.approval;
        if (grant.role === "target") {
          if (peer) return; // The previous target grant may still be on disk.
          if (!initialTarget ||
              retainedStoreDigest(binding) !== retainedStoreDigest(initialTarget))
            throw Error("Unexpected queued MQTT target");
        } else {
          // A released target may become a source only for a new operation on
          // this same launch and store. Never replace an unfinished transfer.
          if (initialTarget && (!peer?.completed ||
              binding.operationId === initialTarget.operationId || binding.targetLaunchId === initialTarget.sourceLaunchId ||
              binding.sourceQueueIdentity !== initialTarget.targetQueueIdentity)) return;
        }
        if (!runtime.acceptsMqttGrant(binding, grant.role, inputQos?.[grant.role] ?? 1))
          throw Error("Incompatible queued MQTT input or store");
        const next = this.processMqttProxy.startQueuedMqttHandover({
          grant, runtime, fenceDrainedSource: adapter.fenceDrainedSource,
          onError: () => logger.warn("Queued MQTT handover transport needs reconciliation."),
        });
        runtime.close();
        peer?.close();
        peer = next;
        warned = false;
        if (grant.role === "source") clearInterval(poll);
      } catch {
        if (!warned) logger.error("Queued MQTT handover enrollment declined.");
        warned = true;
      }
    }, 750);
    poll.unref();
    this.stopQueuedMqttHandover = () => {
      clearInterval(poll);
      peer?.close();
    };
  }

  private async activateQueuedLifecycleParticipants(): Promise<void> {
    // The queued adapter has already released application effects and persisted
    // target ownership. Resume the SDK participants, including HTTP admission
    // and route publication, without running the application's legacy hook again.
    const activations = this.lifecycleParticipants.map(async hooks => hooks.onActivate?.());
    const results = await Promise.allSettled(activations);
    for (const result of results) {
      if (result.status === "rejected") {
        logger.error(`${this.processName} - Queued handover lifecycle activation failed.`, result.reason);
      }
    }
  }

  /** Call after application input handlers and shutdown hooks are prepared. */
  public enableMigrationDrain(): void {
    this.handoverReady = true;
    this.markReady?.();
    if (this.pendingHandover && !this.handoverManager)
      this.initHandoverManager(this.pendingHandover.instanceMode, this.pendingHandover.handover, this.handoverId);
    if (this.statefulHandover && !this.handoverManager) throw Error("Initialize handover before advertising runtime readiness");
    const registry = globalThis as unknown as Record<symbol, unknown>;
    if (this.migrationDrainHandler) return;
    if (registry[MQTT_DRAIN_HANDLER]) throw Error("One migration drain owner is allowed per process");
    this.migrationDrainHandler = () => this.drainForMigration();
    registry[MQTT_DRAIN_HANDLER] = this.migrationDrainHandler;
    this.cooperativeStopHandler = message => {
      const envelope = message as { type?: string; data?: unknown } | null;
      const request = mqttCooperativeStopRequestSchema.safeParse(envelope?.type === "process:msg" ? envelope.data : undefined);
      if (!request.success || request.data.launchId !== process.env["UNS_HANDOVER_LAUNCH_ID"]) return;
      void this.drainForMigration().then(() => { process.channel?.unref(); }, error => {
        logger.error(`${this.processName} - Cooperative stop unconfirmed; same owner and pending work retained.`, error);
      });
    };
    process.on("message", this.cooperativeStopHandler);
    (process as unknown as { emit(event: string, value: unknown): boolean }).emit(MQTT_DRAIN_READY_EVENT, { protocol: 1, cooperativeStopProtocol: 1, ...(this.statefulHandover ? { handoverProtocol: 2 } : {}) });
  }

  /** Optional single signal owner for applications without their own cleanup handler. */
  public installSignalHandlers(options: { retainOnFailure?: boolean } = {}): void {
    if (this.signalCleanupInstalled) return;
    this.signalCleanupInstalled = true;
    let stopping = false;
    const stop = () => {
      if (stopping) return;
      stopping = true;
      void this.drainForMigration().then(() => process.exit(0), error => {
        stopping = false;
        if (!options.retainOnFailure) process.exit(1);
        else logger.error(`${this.processName} - Stop unconfirmed; pending work retained. Retry after recovery.`, error);
      });
    };
    this.signalStopHandler = stop;
    process.on("SIGINT", stop);
    process.on("SIGTERM", stop);
  }

  /** Works without a Controller too; success means confirmed empty output and closed owners. */
  public drainForMigration(timeoutMs = this.handoverShutdown?.timeoutMs ?? 30_000): Promise<MqttDrainReceipt> {
    if (this.migrationDrainPromise) return this.migrationDrainPromise;
    this.migrationDrainPromise = (async () => {
      const receipt = await drainMqttForMigration({
        quiesce: async () => {
          this.handoverShutdown?.onRelease?.();
          await Promise.all(this.unsMqttProxies.map(proxy => proxy.drainInputForStop()));
        },
        finishAccepted: async () => { await this.handoverShutdown?.drain(); },
        outputs: this.unsMqttProxies,
        timeoutMs,
      });
      await this.shutdown({ drain: true, timeoutMs });
      return receipt;
    })().catch(error => { this.migrationDrainPromise = null; throw error; });
    return this.migrationDrainPromise;
  }

  /** Stop process timers, status publication and all owned MQTT proxies. */
  public shutdown(options: UnsMqttProxyStopOptions = {}): Promise<void> {
    if (this.shutdownPromise) {
      return this.shutdownPromise;
    }

    this.shutdownPromise = this.performShutdown(options);
    return this.shutdownPromise;
  }

  private async performShutdown(options: UnsMqttProxyStopOptions): Promise<void> {
    logger.info(`${this.processName} - Shutting down UnsProxyProcess...`);
    const shutdownErrors: Error[] = [];

    try {
      this.statusMonitor.stop();
      await this.statusMonitor.publishInactiveStatus();
    } catch (e: any) {
      const reason = e instanceof Error ? e : new Error(String(e));
      logger.error(`${this.processName} - Error stopping StatusMonitor or publishing passive state: ${reason.message}`);
      shutdownErrors.push(reason);
    }

    if (this.mqttInputHandler) {
      try {
        this.processMqttProxy.event.off("input", this.mqttInputHandler);
      } catch (e: any) {
        const reason = e instanceof Error ? e : new Error(String(e));
        logger.error(`${this.processName} - Error removing MQTT input handler: ${reason.message}`);
        shutdownErrors.push(reason);
      }
    }

    for (const hooks of this.lifecycleParticipants) {
      try { hooks.onRelease?.(); await hooks.drain(); } catch (e) { shutdownErrors.push(e instanceof Error ? e : new Error("Lifecycle cleanup failed")); }
    }
    for (const proxy of this.unsApiProxies as { stop(): Promise<void> }[]) {
      try { await proxy.stop(); } catch (e) { shutdownErrors.push(e instanceof Error ? e : new Error("API cleanup failed")); }
    }
    const proxyStopResults = await Promise.allSettled(this.unsMqttProxies.map((proxy) => proxy.stop(options)));
    for (const result of proxyStopResults) {
      if (result.status === "rejected") {
        const reason = result.reason instanceof Error ? result.reason : new Error(String(result.reason));
        logger.error(`${this.processName} - Error stopping UNS MQTT proxy: ${reason.message}`);
        shutdownErrors.push(reason);
      }
    }

    try {
      clearInterval(this.mqttSubscriptionTimer);
      this.mqttSubscriptionTimer = undefined;
      this.mqttSubscriptions.clear();
      if (typeof this.processMqttProxy.stop === "function") {
        await this.processMqttProxy.stop();
      }
    } catch (e: any) {
      const reason = e instanceof Error ? e : new Error(String(e));
      logger.error(`${this.processName} - Error stopping MQTT proxy: ${reason.message}`);
      shutdownErrors.push(reason);
    }

    if (shutdownErrors.length > 0) {
      throw new AggregateError(shutdownErrors, `${this.processName} - Shutdown completed with errors.`);
    }

    if (this.migrationDrainHandler) {
      const registry = globalThis as unknown as Record<symbol, unknown>;
      if (registry[MQTT_DRAIN_HANDLER] === this.migrationDrainHandler) delete registry[MQTT_DRAIN_HANDLER];
      process.channel?.unref();
    }
    if (this.cooperativeStopHandler) process.off("message", this.cooperativeStopHandler);
    this.stopQueuedMqttHandover?.();
    this.stopQueuedMqttHandover = undefined;
    this.queuedHandover?.close();
    if (this.signalStopHandler) {
      process.off("SIGINT", this.signalStopHandler);
      process.off("SIGTERM", this.signalStopHandler);
      this.signalStopHandler = undefined;
      this.signalCleanupInstalled = false;
    }
    logger.info(`${this.processName} - Shutdown complete.`);
  }
}

interface UnsProxyProcess {}

export default UnsProxyProcess;
export type { UnsServiceMetadata, UnsServiceMetadataInput };
export { UnsProxyProcess };
