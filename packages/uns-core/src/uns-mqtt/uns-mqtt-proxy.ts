import { archivePolicySchema } from "../uns/archive-policy.js";
import { MQTT_HANDOVER_STATE_FORMAT, mqttProxyHandoverStateSchema, type MqttProxyHandoverState } from "../runtime/mqtt-handover-state.js";
import { inputPreviewSchema, type InputQueueCursor } from "../runtime/input-queue-boundary.js";
import type { QueueObservation } from "../runtime/queued-handover.js";
import { assertDisabledPublishQueueEmpty } from "./disabled-publish-queue.js";
import { randomUUID, createHash } from "node:crypto";
import { mqttPublishQueueIdentity, mqttPublishQueueSchema, type MqttPublishQueueStatus } from "./publish-queue-contract.js";
import { readFileSync } from "fs";
import { IClientPublishOptions } from "mqtt";
import * as path from "path";
import { Worker } from "worker_threads";
import { fileURLToPath } from "url";
import { basePath } from "../base-path.js";
import logger from "../logger.js";
import { IMqttPublishRequest, IUnsLifecycleMetadata, IUnsMessage, IUnsPacket, IUnsParameters, IUnsRelationshipEvidenceMetadata, IUnsTableColumnMetadata, UnsAttribute, UnsAttributeSystemRole, UnsEvents, ValueType } from "../uns/uns-interfaces.js";
import { getObjectTypeDescription, type UnsObjectId, type UnsObjectType } from "../uns/uns-object.js";
import type { UnsAsset } from "../uns/uns-asset.js";
import { MeasurementUnit } from "../uns/uns-measurements.js";
import { UnsPacket } from "../uns/uns-packet.js";
import { IMqttWorkerData, MqttWorkerParameters } from "./mqtt-interfaces.js";
import { MqttTopicBuilder } from "./mqtt-topic-builder.js";
import UnsProxy from "../uns/uns-proxy.js";
import { UnsAttributeType } from "../graphql/schema.js";
import { getAttributeDescription } from "../uns/uns-attributes.js";
import { UnsTags } from "../uns/uns-tags.js";
import { UnsTopics } from "../uns/uns-topics.js";

const packageJsonPath = path.join(basePath, "package.json");
const packageJson = JSON.parse(readFileSync(packageJsonPath, "utf8"));

const moduleDirectory = path.dirname(fileURLToPath(import.meta.url));
const packageRoot = path.resolve(moduleDirectory, "..", "..");
const workerScriptPath = path.join(packageRoot, "dist/uns-mqtt/mqtt-worker-init.js");

export enum MessageMode {
  Raw = 'raw',     // Send only the original message
  /**
   * @deprecated Producer-side delta calculation loses state across restarts.
   * Publish raw cumulative counter values and request delta/rate from Datahub history APIs.
   */
  Delta = 'delta', // Send only the delta message
  /**
   * @deprecated Producer-side delta calculation loses state across restarts.
   * Publish raw cumulative counter values and request delta/rate from Datahub history APIs.
   */
  Both = 'both'    // Send both the original and delta messages
}

export interface UnsMqttProxyStopOptions {
  drain?: boolean;
  timeoutMs?: number;
}

type UnsMqttProxyLifecycleState = "running" | "stopping" | "stopped";

type InternalMqttMessage = {
  topic: UnsTopics;
  attribute: UnsAttribute;
  asset: UnsAsset;
  assetDescription?: string;
  assetStableEntityId?: string;
  assetDisplayName?: string;
  assetIdentityProof?: string;
  assetProviderIdentity?: {
    providerId: string;
    externalSystem: string;
    externalType: string;
    externalId: string;
  };
  assetProviderIdentityProof?: string;
  objectType: UnsObjectType;
  objectTypeDescription?: string;
  objectId: UnsObjectId;
  virtualGroup?: string;
  description?: string;
  tags?: UnsTags[];
  attributeNeedsPersistence?: boolean | null;
  valueType?: string;
  presentationKind?: string;
  defaultAggregation?: string;
  counterResetPolicy?: string;
  tableColumns?: IUnsTableColumnMetadata[];
  systemRole?: UnsAttributeSystemRole;
  relationshipEvidence?: IUnsRelationshipEvidenceMetadata;
  lifecycle?: IUnsLifecycleMetadata;
  validityMode?: "interval" | "lifecycle" | "static";
  expectedIntervalMs?: number;
  lifecycleEndValue?: string;
  packet: IUnsPacket;
};

export default class UnsMqttProxy extends UnsProxy {
  public static readonly DEFAULT_DRAIN_TIMEOUT_MS = 30_000;
  private readonly stateCompatibility: string | undefined;
  private lastValues: Map<string, { value: ValueType; valueType?: "string" | "number"; uom: string | undefined; timestamp: Date }> = new Map();
  private worker: Worker;
  private pendingEnqueues: Map<string, { resolve: () => void; reject: (reason?: any) => void }> = new Map();
  private pendingPublishCompletions = new Set<string>();
  private unsParameters: IUnsParameters;
  protected processStatusTopic: string;
  public instanceName: string;
  private currentSequenceId: Map<string, number> = new Map();
  private topicBuilder: MqttTopicBuilder;
  private deltaModeDeprecationWarned = false;
  private drainWaiters: Array<{ resolve: () => void; reject: (reason?: any) => void; timer?: NodeJS.Timeout }> = [];
  private workerFailure: Error | null = null;
  private lifecycleState: UnsMqttProxyLifecycleState = "running";
  private stopPromise: Promise<void> | null = null;
  private subscriptionsReady = false;
  private connectionReady = false;
  /** Current worker transport connection; does not imply an archive/database commit. */
  public getConnectionReadiness(): boolean { return this.lifecycleState === "running" && this.connectionReady; }
  /** Latest broker SUBACK evidence; false before startup, disconnect or worker failure. */
  public getInputReadiness(): boolean { return this.lifecycleState === "running" && this.subscriptionsReady && !this.managedInputFailure; }
  private expectedWorkerExit = false;
  private publishQueueStatus?: MqttPublishQueueStatus;
  private publishesSealed = false;
  private queuedHandoverOutputHeld: boolean;
  private queuedHandoverNamespace?: { identity: string; capacityAvailable: boolean; observedAt: number };
  private admissionBytes = new Map<string, number>();
  private pendingAdmissionBytes = 0;
  private capacityWaiters: Array<{ resolve: () => void; reject: (error: Error) => void }> = [];
  private capacityReservations = 0;
  private inputHandler?: (event: UnsEvents["input"]) => Promise<void>;
  private pendingManagedInput?: { id: string; event: UnsEvents["input"] };
  private managedInputFailure?: Error;
  private queueRequests = new Map<string, { resolve: () => void; reject: (error: Error) => void; timer?: ReturnType<typeof setTimeout>; readResult?: (value: unknown) => void }>();


  constructor(
    mqttHost: string,
    processName: string,
    instanceName: string,
    unsParameters?: IUnsParameters,
    publisherActive: boolean = false,
    subscriberActive: boolean = false,
    queuedHandoverTarget: boolean = false,
  ) {
    super();
    this.instanceName = instanceName;
    this.queuedHandoverOutputHeld = queuedHandoverTarget;
    const contract = unsParameters?.handoverStateContract;
    if (contract !== undefined && (typeof contract !== "string" || !contract.trim() || contract.length > 256)) throw Error("Invalid MQTT state compatibility contract");
    // Bind state to semantic revision and actual endpoints/subscriptions, never credentials or client IDs.
    this.stateCompatibility = contract ? createHash("sha256").update(JSON.stringify({
      stateFormat: MQTT_HANDOVER_STATE_FORMAT, contract, host: mqttHost, ssl: unsParameters?.mqttSSL ?? false,
      ...(unsParameters?.managedInput ? { managedInput: true } : {}),
      ...(unsParameters?.allowNullData ? { explicitNullData: 1 } : {}),
      port: unsParameters?.port ?? null, protocol: unsParameters?.protocol ?? null,
      hosts: unsParameters?.hosts ?? [], servers: unsParameters?.servers ?? [],
      subscriptions: [unsParameters?.mqttSubToTopics ?? []].flat().slice().sort(),
    })).digest("hex") : undefined;
    // Create the topic builder using packageJson values and the processName.
    this.topicBuilder = new MqttTopicBuilder(`uns-infra/${MqttTopicBuilder.sanitizeTopicPart(packageJson.name)}/${MqttTopicBuilder.sanitizeTopicPart(packageJson.version)}/${MqttTopicBuilder.sanitizeTopicPart(processName)}/`);

    // Generate the processStatusTopic using the builder.
    this.processStatusTopic = this.topicBuilder.getProcessStatusTopic();
    // Derive the instanceStatusTopic by appending the instance name.
    this.instanceStatusTopic = this.processStatusTopic + instanceName + "/";

    // Concatenate processName with instanceName for the worker identification.
    this.instanceNameWithSuffix = `${processName}-${instanceName}`;
    
    const mqttParameters: MqttWorkerParameters = {
      mqttSubToTopics: unsParameters?.mqttSubToTopics ?? [],
      username: unsParameters?.username ?? "",
      password: unsParameters?.password ?? "",
      mqttSSL: unsParameters?.mqttSSL ?? false,
      statusTopic: this.instanceStatusTopic,
      rejectUnauthorized: unsParameters?.rejectUnauthorized ?? false,
      clientId: unsParameters?.clientId,
      hosts: unsParameters?.hosts,
      servers: unsParameters?.servers,
      port: unsParameters?.port,
      protocol: unsParameters?.protocol,
      keepalive: unsParameters?.keepalive,
      clean: unsParameters?.clean,
      connectTimeout: unsParameters?.connectTimeout,
      reconnectPeriod: unsParameters?.reconnectPeriod,
      reconnectOnConnackError: unsParameters?.reconnectOnConnackError,
      resubscribe: unsParameters?.resubscribe,
      queueQoSZero: unsParameters?.queueQoSZero,
      properties: unsParameters?.properties,
      ca: unsParameters?.ca,
      cert: unsParameters?.cert,
      key: unsParameters?.key,
      servername: unsParameters?.servername,
    };
    this.unsParameters = { ...(unsParameters ?? {}) };
    if (unsParameters?.archive !== undefined) this.unsParameters.archive = archivePolicySchema.parse(unsParameters.archive);
    if (unsParameters?.queuedHandoverQos0Input) {
      if (!unsParameters.managedInput || unsParameters.clean === false || (unsParameters.properties?.sessionExpiryInterval ?? 0) !== 0)
        throw Error("Queued QoS 0 input requires a managed input handler and a clean session without expiry");
      mqttParameters.queuedHandoverQos0Input = queuedHandoverTarget ? "held" : "open";
      mqttParameters.clean = true;
      mqttParameters.resubscribe = false;
      mqttParameters.properties = { ...mqttParameters.properties, sessionExpiryInterval: 0 };
    }
    if (unsParameters?.publishBackpressure) {
      const max = unsParameters.maxPendingPublishes;
      const waiting = unsParameters.publishBackpressure.maxWaiting ?? 32;
      if (!Number.isInteger(max) || max! < 1 || !Number.isInteger(waiting) || waiting < 1 || waiting > 1024)
        throw Error("Publish backpressure requires a positive bounded publish limit and 1..1024 waiters");
      if (unsParameters.publishQueue?.enabled !== false && unsParameters.publishQueue)
        throw Error("RAM admission backpressure cannot replace persistent outbox capacity policy");
    }
    if (unsParameters?.publishQueue) {
      const queue = mqttPublishQueueSchema.parse(unsParameters.publishQueue);
      if (queue.enabled === false) {
        assertDisabledPublishQueueEmpty(queue, mqttPublishQueueIdentity(packageJson.name, this.instanceNameWithSuffix, { host: mqttHost, ...mqttParameters }));
        delete this.unsParameters.publishQueue;
      } else this.unsParameters.publishQueue = queue;
      if ((unsParameters.publishConcurrency ?? 1) !== 1) throw Error("Persistent MQTT output requires publishConcurrency=1");
    }
    this.startQueueWorker(mqttHost, this.instanceNameWithSuffix, mqttParameters, !queuedHandoverTarget && publisherActive, !queuedHandoverTarget && subscriberActive);
  }

  /**
   * Resolve object identity from explicit fields or the tail of the topic path.
   * Falls back to parsing when not provided for backward compatibility.
   */
  private resolveObjectIdentity(msg: InternalMqttMessage): { objectType?: UnsObjectType; objectId?: UnsObjectId; asset?: UnsAsset } {
    const providedType = msg.objectType;
    const providedId = msg.objectId;
    const providedAsset = msg.asset;

    const topicParts = msg.topic.split("/").filter((part) => part.length > 0);
    const hasObjectTail = topicParts.length >= 2;
    const parsedType = hasObjectTail ? topicParts[topicParts.length - 2] as UnsObjectType : undefined;
    const parsedId = hasObjectTail ? topicParts[topicParts.length - 1] as UnsObjectId : undefined;
    const parsedAsset = hasObjectTail
      ? (topicParts.length >= 3 ? topicParts[topicParts.length - 3] as UnsAsset : undefined)
      : (topicParts.length >= 1 ? topicParts[topicParts.length - 1] as UnsAsset : undefined);

    const objectType = providedType ?? parsedType;
    const objectId = providedId ?? parsedId ?? "main";
    const asset = providedAsset ?? parsedAsset;

    // Empty segments explicitly select the supported base+attribute path.
    // Match the nullish fallback above: only absent values require inference.
    if (providedType == null || providedId == null) {
      if (parsedType && parsedId) {
        logger.warn(`${this.instanceNameWithSuffix} - objectType/objectId missing; derived from topic tail ${parsedType}/${parsedId}`);
      } else {
        logger.warn(`${this.instanceNameWithSuffix} - objectType/objectId missing; defaulting objectId to 'main' for topic '${msg.topic}'. Expected topic to end with '<objectType>/<objectId>/'`);
      }
    }
    // Asset is optional; no warning on mismatch to avoid noisy logs when base topics don't carry it.

    msg.objectType = objectType;
    msg.objectId = objectId;
    msg.asset = asset;

    return { objectType, objectId, asset };
  }

  /**
   * Ensure the topic ends with a trailing slash for attribute concatenation.
   */
  private normalizeTopicWithObject(topic: string): string {
    return topic.endsWith("/") ? topic : `${topic}/`;
  }

  /**
   * Starts a worker thread to process the throttled publish queue.
   */
  private startQueueWorker(
    mqttHost: string,
    instanceNameWithSuffix: string,
    mqttParameters: MqttWorkerParameters,
    publisherActive: boolean,
    subscriberActive: boolean
  ): void {
    const workerData: IMqttWorkerData = {
      publishThrottlingDelay: this.unsParameters.publishThrottlingDelay ?? 1,
      publishConcurrency: this.unsParameters.publishConcurrency ?? 1,
      maxPendingPublishes: this.unsParameters.maxPendingPublishes,
      managedInput: this.unsParameters.managedInput,
      subscribeThrottlingDelay: this.unsParameters.subscribeThrottlingDelay ?? 1,
      persistToDisk: false,
      publishQueue: this.unsParameters.publishQueue,
      publishQueueIdentity: this.unsParameters.publishQueue ? mqttPublishQueueIdentity(packageJson.name, instanceNameWithSuffix, { host: mqttHost, ...mqttParameters }) : undefined,
      mqttHost: mqttHost,
      instanceNameWithSuffix: instanceNameWithSuffix,
      mqttParameters: mqttParameters,
      publisherActive,
      subscriberActive,
      defaultPublishOptions: this.unsParameters.defaultPublishOptions,
    };

    this.worker = new Worker(workerScriptPath, { workerData });

    this.worker.on("message", (msg) => {
      if (msg?.command === "publishQueueStatus") {
        this.publishQueueStatus = msg.status;
      } else if (msg?.command === "publishQueueReply") {
        const pending = this.queueRequests.get(msg.id);
        if (pending) {
          clearTimeout(pending.timer); this.queueRequests.delete(msg.id);
          if (msg.status === "success") {
            try { if (pending.readResult) pending.readResult(msg.result); else pending.resolve(); }
            catch { pending.reject(Error("Invalid MQTT input boundary reply")); }
          } else pending.reject(new Error(msg.error));
        }
      } else if (msg?.command === "publishQueueControlError") {
        this.event.emit("error", { code: 0, message: msg.error });
      } else if (msg && msg.command === "enqueueAccepted" && msg.id) {
        const pending = this.pendingEnqueues.get(msg.id);
        if (pending) {
          this.pendingEnqueues.delete(msg.id);
          this.pendingAdmissionBytes -= this.admissionBytes.get(msg.id) ?? 0;
          this.admissionBytes.delete(msg.id);
          if (msg.status === "accepted") {
            this.pendingPublishCompletions.add(msg.id);
            pending.resolve();
          } else {
            pending.reject(new Error(msg.error));
          }
          this.notifyDrainWaiters();
        }
      } else if (msg && msg.command === "publishResult" && msg.id) {
        this.pendingPublishCompletions.delete(msg.id);
        if (msg.status === "error") {
          const errorMessage = msg.error ?? `Error publishing to topic ${msg.topic ?? "unknown"}`;
          this.event.emit("error", { code: 0, message: errorMessage });
        }
        this.notifyDrainWaiters();
      } else if (msg && msg.command === "input") {
        const event = { topic: msg.topic, message: msg.message.toString(), packet: msg.packet };
        if (this.unsParameters.managedInput) {
          if (!this.inputHandler && typeof msg.id === "string") this.pendingManagedInput = { id: msg.id, event };
          else void this.handleManagedInput(msg.id, event);
        } else this.event.emit("input", event);
      } else if (msg && (msg.command === "handover_subscriber" || msg.command === "handover_publisher")) {
        this.event.emit("mqttWorker", { command: msg.command, batchSize: msg.batchSize, referenceHash: msg.referenceHash, ...(msg.processedTail ? {processedTail: msg.processedTail} : {}), instanceName: this.instanceName });
      } else if (msg?.command === "mqttSubscriptionStatus") {
        this.event.emit("mqttSubscriptionStatus", msg.subscriptions);
      } else if (msg && msg.command === "mqttProxyStatus") {
        if (msg.event === "mqtt-connected") this.connectionReady = msg.value === 1;
        if (msg.event === "mqtt-subscriptions-ready") this.subscriptionsReady = msg.value === 1;
        this.event.emit("mqttProxyStatus", { event: msg.event, value: msg.value, uom: msg.uom, statusTopic: msg.statusTopic });
      }
    });

    this.worker.on("error", (err) => {
      this.subscriptionsReady = false;
      this.connectionReady = false;
      if (this.expectedWorkerExit) {
        return;
      }
      logger.error("Error in worker:", err);
      const reason = err instanceof Error ? err : new Error(String(err));
      this.failPendingPublishes(reason);
    });

    this.worker.on("exit", (code) => {
      this.subscriptionsReady = false;
      this.connectionReady = false;
      if (this.expectedWorkerExit) {
        return;
      }
      logger.error(`Worker exited unexpectedly with code ${code}`);
      const reason = new Error(`MQTT worker exited unexpectedly with code ${code}`);
      this.failPendingPublishes(reason);
    });
  }

  /**
   * Enqueues a message to the worker queue.
   *
   * @param topic - The topic to which the message belongs.
   * @param message - The message to be enqueued.
   * @param options - Optional publish options.
   * @returns A promise that resolves when the message is accepted into the worker queue.
   */
  private async enqueueMessageToWorkerQueue(topic: string, message: string, options?: IClientPublishOptions): Promise<void> {
    if (this.unsParameters.publishBackpressure) {
      this.assertAdmissionOpen();
      const max = this.unsParameters.maxPendingPublishes!;
      if (this.capacityWaiters.length || this.pendingEnqueues.size + this.pendingPublishCompletions.size + this.capacityReservations >= max) {
        if (this.capacityWaiters.length >= (this.unsParameters.publishBackpressure.maxWaiting ?? 32))
          throw Error("MQTT output backpressure waiter limit reached; publication was not admitted");
        await new Promise<void>((resolve, reject) => {
          this.capacityWaiters.push({ resolve, reject });
          this.notifyDrainWaiters();
        });
        this.capacityReservations--;
      }
    }
    return new Promise((resolve, reject) => {
      if (this.publishesSealed) { reject(Error("MQTT output admission is sealed after clean migration drain")); return; }
      if (this.queuedHandoverOutputHeld && this.unsParameters.publishQueue?.mode !== "durable") {
        reject(Error("MQTT output admission requires a durable outbox during queued handover")); return;
      }
      if (this.lifecycleState !== "running") {
        reject(new Error(`${this.instanceNameWithSuffix} - MQTT proxy is ${this.lifecycleState}; publish rejected.`));
        return;
      }
      if (this.workerFailure) {
        reject(this.workerFailure);
        return;
      }
      const maxPendingPublishes = this.unsParameters.maxPendingPublishes ?? this.unsParameters.publishQueue?.maxRecords;
      const pendingCount = this.pendingEnqueues.size + this.pendingPublishCompletions.size;
      if (maxPendingPublishes !== undefined && pendingCount >= maxPendingPublishes) {
        reject(new Error(`${this.instanceNameWithSuffix} - Publisher queue is full (${maxPendingPublishes}).`));
        return;
      }
      const bytes = Buffer.byteLength(topic) + Buffer.byteLength(message) + 256;
      const queue = this.unsParameters.publishQueue;
      if (queue && (bytes > queue.maxMessageBytes! || this.pendingAdmissionBytes + bytes > queue.maxBytes!)) {
        reject(new Error("MQTT output admission byte limit reached")); return;
      }
      const id = randomUUID();
      if (queue) { this.admissionBytes.set(id, bytes); this.pendingAdmissionBytes += bytes; }
      this.pendingEnqueues.set(id, { resolve, reject });
      try {
        this.worker.postMessage({ command: "enqueue", id, topic, message, options });
      } catch (error) {
        this.pendingEnqueues.delete(id);
        this.pendingAdmissionBytes -= this.admissionBytes.get(id) ?? 0; this.admissionBytes.delete(id);
        reject(error);
      }
      this.notifyDrainWaiters();
    });
  }

  private assertAdmissionOpen(): void {
    if (this.publishesSealed || this.lifecycleState !== "running") throw Error("MQTT output admission is closed");
    if (this.workerFailure) throw this.workerFailure;
  }

  /** Register before enableMigrationDrain. Legacy event listeners are unchanged. */
  public setInputHandler(handler: (event: UnsEvents["input"]) => Promise<void>): void {
    if (!this.unsParameters.managedInput || this.inputHandler) throw Error("Managed MQTT input requires one explicitly declared handler");
    this.inputHandler = handler;
    const pending = this.pendingManagedInput;
    this.pendingManagedInput = undefined;
    if (pending) void this.handleManagedInput(pending.id, pending.event);
  }

  public async closeQueuedHandoverQos0Input(): Promise<{ closedAt: number }> {
    if (!this.unsParameters.queuedHandoverQos0Input || !this.inputHandler || this.managedInputFailure)
      throw Error("Queued QoS 0 input requires a healthy registered managed handler");
    const result = await this.subscriberQuery("closeQueuedHandoverQos0Input", undefined, null) as { closedAt?: number };
    if (!Number.isSafeInteger(result?.closedAt) || result.closedAt! <= 0 || this.managedInputFailure)
      throw Error("Queued QoS 0 input closure is unconfirmed");
    return { closedAt: result.closedAt! };
  }

  public async openQueuedHandoverQos0Input(): Promise<{ openedAt: number }> {
    if (!this.unsParameters.queuedHandoverQos0Input || !this.inputHandler || this.managedInputFailure)
      throw Error("Queued QoS 0 input requires a healthy registered managed handler");
    const result = await this.subscriberQuery("openQueuedHandoverQos0Input", undefined, 7000) as { openedAt?: number };
    if (!Number.isSafeInteger(result?.openedAt) || result.openedAt! <= 0 || this.managedInputFailure)
      throw Error("Queued QoS 0 input opening is unconfirmed");
    return { openedAt: result.openedAt! };
  }

  public hasQueuedHandoverQos0Input(): boolean {
    return this.unsParameters.queuedHandoverQos0Input === true;
  }

  public queuedHandoverQos0InputReady(subscribed: boolean): boolean {
    return Boolean(this.inputHandler && !this.managedInputFailure &&
      (subscribed ? this.getInputReadiness() : this.getConnectionReadiness()));
  }

  private async handleManagedInput(id: unknown, event: UnsEvents["input"]): Promise<void> {
    if (typeof id !== "string") return;
    try {
      if (!this.inputHandler || this.managedInputFailure) throw Error("Managed MQTT input handler is unavailable");
      await this.inputHandler(event);
      this.worker.postMessage({ command: "inputComplete", id, status: "success" });
    } catch (error) {
      this.managedInputFailure = error instanceof Error ? error : Error("Managed MQTT input failed");
      this.worker.postMessage({ command: "inputComplete", id, status: "error" });
      this.event.emit("error", { code: 0, message: "Managed MQTT input failed; original input retained, clean migration requires review" });
    }
  }

  /**
   * Sets the publisher active state.
   *
   * @param batchSize - Optional batch size.
   * @param referenceHash - Optional reference hash.
   */
  public setPublisherActive(batchSize?: number, referenceHash?: string): void {
    if (this.queuedHandoverOutputHeld) throw Error("MQTT output is held by a queued handover");
    this.worker.postMessage({ command: "setPublisherActive", batchSize, referenceHash });
  }

  public async observeQueuedHandoverOutput(): Promise<QueueObservation | undefined> {
    if (!this.unsParameters.publishQueue) return;
    const id = `mqtt-outbox:${createHash("sha256").update(this.instanceName).digest("hex")}`;
    const base = { id, purpose: "MQTT publish acknowledgement", unit: "mqtt-records" };
    try {
      const value = await this.subscriberQuery("observeQueuedHandoverOutput") as {
        snapshot: MqttPublishQueueStatus; observedAt: number; managed?: { identity?: string; capacityAvailable: boolean };
      };
      if (value.snapshot.state !== "blocked" && value.snapshot.state !== "closed") {
        const managed = value.managed;
        this.queuedHandoverNamespace = managed?.identity && /^[a-f0-9]{64}$/.test(managed.identity) ?
          { identity: managed.identity, capacityAvailable: managed.capacityAvailable, observedAt: value.observedAt } : undefined;
        if (this.pendingEnqueues.size === 0)
          return { ...base, pending: value.snapshot.pendingRecords, inFlight: Number(value.snapshot.inFlight), quality: "exact", observedAt: value.observedAt };
        return { ...base, pending: null, inFlight: null, quality: "unknown", observedAt: value.observedAt };
      }
    } catch { /* Unknown worker state cannot establish a clean drain. */ }
    this.queuedHandoverNamespace = undefined;
    return { ...base, pending: null, inFlight: null, quality: "unknown", observedAt: Date.now() };
  }

  public getQueuedHandoverManagedNamespace() {
    if (this.workerFailure || this.lifecycleState !== "running" || !this.queuedHandoverNamespace) return;
    const { identity, capacityAvailable, observedAt } = this.queuedHandoverNamespace;
    if (Date.now() - observedAt <= 10_000) return { identity, capacityAvailable };
  }

  public assertQueuedHandoverOutputHeld(): void {
    if (!this.queuedHandoverOutputHeld || this.workerFailure) throw Error("MQTT output hold is unconfirmed");
  }

  public hasConfiguredQueuedOutput(): boolean {
    return Boolean(this.unsParameters.publishQueue);
  }

  public async releaseQueuedHandoverOutput(): Promise<void> {
    if (!this.queuedHandoverOutputHeld) throw Error("MQTT output lacks its queued handover hold");
    await this.subscriberQuery("releaseQueuedHandoverOutput");
    this.queuedHandoverOutputHeld = false;
  }

  /**
   * Sets the publisher to passive mode.
   * @returns A promise that resolves when the publisher is set to passive.
   */
  public setPublisherPassive(): Promise<UnsEvents["mqttWorker"]> {
    this.worker.postMessage({ command: "setPublisherPassive"});
    return new Promise((resolve) => {
      const handler = (msg: UnsEvents["mqttWorker"]) => {
        if (msg.command === "handover_publisher") {
          this.event.off("mqttWorker", handler);
          logger.info(`${this.instanceNameWithSuffix} - Publisher set to passive.`);
          resolve(msg);
        }
      };
      this.event.on("mqttWorker", handler);
    });
  }

  /**
   * Sets the subscriber active state.
   *
   * @param batchSize - Optional batch size.
   * @param referenceHash - Optional reference hash.
   */
  public getHandoverCompatibility(): { instanceName: string; compatibility: string } {
    if (!this.stateCompatibility) throw Error("MQTT semantic handover contract is missing");
    return { instanceName: this.instanceName, compatibility: this.stateCompatibility };
  }

  public exportHandoverState(cursor: InputQueueCursor): MqttProxyHandoverState {
    return mqttProxyHandoverStateSchema.parse({
      instanceName: this.instanceName, compatibility: this.stateCompatibility,
      values: [...this.lastValues].map(([topic, entry]) => ({ topic, ...entry, timestamp: entry.timestamp.toISOString() })),
      sequences: [...this.currentSequenceId], cursor,
    });
  }

  public validateHandoverState(input: MqttProxyHandoverState): void {
    const state = mqttProxyHandoverStateSchema.parse(input);
    if (!this.unsParameters?.allowNullData && state.values.some(entry => entry.value === null))
      throw Error("MQTT successor did not opt into typed null data");
    if (!this.stateCompatibility || state.compatibility !== this.stateCompatibility)
      throw Error("MQTT destination, subscriptions or calculation-state contract changed; review migration compatibility");
    if (state.instanceName !== this.instanceName || this.lastValues.size || this.currentSequenceId.size)
      throw Error("MQTT successor state is not empty or belongs to another proxy");
  }

  public importHandoverState(input: MqttProxyHandoverState): void {
    this.validateHandoverState(input);
    const state = mqttProxyHandoverStateSchema.parse(input);
    if (state.instanceName !== this.instanceName || this.lastValues.size || this.currentSequenceId.size)
      throw Error("MQTT successor state is not empty or belongs to another proxy");
    this.lastValues = new Map(state.values.map(entry => [entry.topic, {
      value: entry.value, uom: entry.uom, timestamp: new Date(entry.timestamp),
      ...(entry.valueType ? { valueType: entry.valueType } : {}),
    }]));
    this.currentSequenceId = new Map(state.sequences.map(([topic, sequence]) => [topic, sequence]));
  }

  public async getHandoverOffer() {
    return { ...this.getHandoverCompatibility(), inputPreview: inputPreviewSchema.parse(await this.subscriberQuery("previewSubscriberInput")) };
  }

  public async canPrepareHandoverInput(preview: unknown): Promise<boolean> {
    if (!inputPreviewSchema.safeParse(preview).success) return false;
    const result = await this.subscriberQuery("reviewSubscriberInput", preview);
    if (typeof result !== "boolean") throw Error("Invalid MQTT input review reply");
    return result;
  }

  private subscriberQuery(command: string, preview?: unknown, timeoutMs: number | null = 5000): Promise<unknown> {
    if (this.workerFailure) return Promise.reject(this.workerFailure);
    if (this.queueRequests.size >= 64) return Promise.reject(Error("Too many pending MQTT controls"));
    const id = randomUUID();
    return new Promise((resolve, reject) => {
      const timer = timeoutMs === null ? undefined : setTimeout(() => {
        this.queueRequests.delete(id); reject(Error("MQTT input boundary review timed out"));
      }, timeoutMs);
      this.queueRequests.set(id, { resolve: () => {}, reject, timer, readResult: resolve });
      try { this.worker.postMessage({ command, id, preview }); }
      catch (error) { clearTimeout(timer); this.queueRequests.delete(id); reject(error); }
    });
  }

  public prepareHandoverResume(cursor: InputQueueCursor): Promise<void> {
    return this.subscriberControl("prepareSubscriberResume", cursor);
  }

  public activateHandoverResume(): Promise<void> { return this.subscriberControl("activatePreparedSubscriber"); }

  private subscriberControl(command: string, cursor?: InputQueueCursor): Promise<void> {
    if (this.workerFailure) return Promise.reject(this.workerFailure);
    if (this.queueRequests.size >= 64) return Promise.reject(Error("Too many pending MQTT controls"));
    const id = randomUUID();
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => { this.queueRequests.delete(id); reject(Error("MQTT subscriber control timed out")); }, 30_000);
      this.queueRequests.set(id, { resolve, reject, timer });
      try { this.worker.postMessage({ command, id, cursor }); }
      catch (error) { clearTimeout(timer); this.queueRequests.delete(id); reject(error); }
    });
  }

  public setSubscriberActive(batchSize?: number, referenceHash?: string): void {
    this.worker.postMessage({ command: "setSubscriberActive", batchSize, referenceHash });
  }

  /**
   * Sets the subscriber to passive mode.
   * @returns A promise that resolves when the subscriber is set to passive.
   */
  public setSubscriberPassive(strict = false): Promise<UnsEvents["mqttWorker"]> {
    this.worker.postMessage({ command: "setSubscriberPassive", strict });
    return new Promise((resolve) => {
      const handler = (msg: UnsEvents["mqttWorker"]) => {
        if (msg.command === "handover_subscriber") {
          this.event.off("mqttWorker", handler);
          logger.info(`${this.instanceNameWithSuffix} - Subscriber set to passive.`);
          resolve(msg);
        }
      };
      this.event.on("mqttWorker", handler);
    });
  }


  /**
   * Sets the subscriber to passive mode and allows the publisher to run
   * until the queue is empty (all messages are processed).
   */
  public async setSubscriberPassiveAndDrainQueue(strict = false): Promise<UnsEvents["mqttWorker"]> {
    const mqttWorkerData = await this.setSubscriberPassive(strict);
    if (this.managedInputFailure) throw this.managedInputFailure;
    await this.flush();
    logger.info(`${this.instanceNameWithSuffix} - Subscriber set to passive and queue drained.`);
    return mqttWorkerData;
  }

  /** Ordinary stop drains received owned input; live handover keeps its cutover cursor. */
  public async drainInputForStop(): Promise<void> {
    if (this.unsParameters.managedInput) {
      await this.subscriberControl("drainSubscriberInput");
      if (this.managedInputFailure) throw this.managedInputFailure;
    } else await this.setSubscriberPassiveAndDrainQueue();
  }

  public async drainPublishes(timeoutMs: number = UnsMqttProxy.DEFAULT_DRAIN_TIMEOUT_MS): Promise<void> {
    if (this.workerFailure) {
      throw this.workerFailure;
    }
    if (this.unsParameters.publishQueue) {
      await this.requestPublishQueue("flushPublishes", timeoutMs);
      return;
    }
    if (this.pendingEnqueues.size === 0 && this.pendingPublishCompletions.size === 0 && !this.capacityWaiters.length && !this.capacityReservations) {
      return;
    }
    await new Promise<void>((resolve, reject) => {
      const waiter = { resolve, reject, timer: undefined as NodeJS.Timeout | undefined };
      if (Number.isFinite(timeoutMs) && timeoutMs > 0) {
        waiter.timer = setTimeout(() => {
          this.removeDrainWaiter(waiter);
          reject(new Error(`Timed out waiting for MQTT publishes to drain after ${timeoutMs}ms.`));
        }, timeoutMs);
      }
      this.drainWaiters.push(waiter);
      this.notifyDrainWaiters();
    });
  }

  public async flush(timeoutMs: number = UnsMqttProxy.DEFAULT_DRAIN_TIMEOUT_MS): Promise<void> {
    await this.drainPublishes(timeoutMs);
  }

  /**
   * Processes and publishes MQTT messages based on the selected message mode.
   *
   * @param mqttMessage - The MQTT message object.
   * @param mode - The message mode. Delta and Both are deprecated because
   * producer-side delta calculation loses state across restarts.
   */
  public async publishMqttMessage(mqttMessage: IMqttPublishRequest | null, mode: MessageMode = MessageMode.Raw) {
    if (this.publishesSealed) throw Error("MQTT output admission is sealed after clean migration drain");
    if (!mqttMessage) {
      logger.error(`${this.instanceNameWithSuffix} - Error publishing mqtt message: mqttMessage must be defined.`);
      return;
    }

    const attrs = Array.isArray(mqttMessage.attributes)
      ? mqttMessage.attributes
      : [mqttMessage.attributes];
    const {
      topic,
      asset,
      assetDescription,
      assetStableEntityId,
      assetDisplayName,
      assetIdentityProof,
      assetProviderIdentity,
      assetProviderIdentityProof,
      objectType,
      objectTypeDescription,
      objectId,
      virtualGroup: requestVirtualGroup,
    } = mqttMessage;
    const hasAssetIdentityMetadata = assetStableEntityId !== undefined
      || assetDisplayName !== undefined
      || assetIdentityProof !== undefined;
    const hasAssetProviderIdentityMetadata = assetProviderIdentity !== undefined
      || assetProviderIdentityProof !== undefined;
    if (hasAssetIdentityMetadata && hasAssetProviderIdentityMetadata) {
      throw new Error("Stable Asset identity metadata and provider candidate metadata are mutually exclusive.");
    }
    if (hasAssetIdentityMetadata) {
      if (
        typeof assetStableEntityId !== "string"
        || !assetStableEntityId.trim()
        || typeof assetIdentityProof !== "string"
        || !assetIdentityProof.trim()
        || (assetDisplayName !== undefined
          && (typeof assetDisplayName !== "string" || !assetDisplayName.trim()))
      ) {
        throw new Error("Asset identity metadata requires assetStableEntityId and assetIdentityProof; assetDisplayName must be non-empty when supplied.");
      }
    }
    if (hasAssetProviderIdentityMetadata) {
      const identity = assetProviderIdentity as Record<string, unknown> | undefined;
      if (
        !identity
        || typeof assetProviderIdentityProof !== "string"
        || !assetProviderIdentityProof.trim()
        || ["providerId", "externalSystem", "externalType", "externalId"].some(
          (key) => typeof identity[key] !== "string" || !(identity[key] as string).trim(),
        )
      ) {
        throw new Error("Provider Asset identity metadata requires providerId, externalSystem, externalType, externalId, and assetProviderIdentityProof.");
      }
    }
    for (const attrEntry of attrs) {
      const attrDescription = attrEntry.description ?? getAttributeDescription(attrEntry.attribute);
      const message: IUnsMessage =
        "message" in attrEntry && attrEntry.message
          ? attrEntry.message
          : "data" in attrEntry && attrEntry.data
            ? { data: attrEntry.data, createdAt: attrEntry.createdAt, expiresAt: attrEntry.expiresAt }
            : "table" in attrEntry && attrEntry.table
              ? { table: attrEntry.table, createdAt: attrEntry.createdAt, expiresAt: attrEntry.expiresAt }
              : (() => { throw new Error("Attribute entry must include exactly one of data/table/message"); })();
      if (message.data?.value === null) {
        if (!this.unsParameters?.allowNullData) throw Error("Publisher must opt into typed null data");
        if (mode !== MessageMode.Raw) throw Error("Null data cannot be differentiated");
      }
      const packet = await UnsPacket.unsPacketFromUnsMessage(message, {
        archive: mode === MessageMode.Raw ? this.unsParameters?.archive : undefined,
      });
      const singleMsg: InternalMqttMessage = {
        topic,
        asset,
        assetDescription,
        ...(hasAssetIdentityMetadata ? {
          assetStableEntityId: assetStableEntityId!.trim().toLowerCase(),
          ...(assetDisplayName ? { assetDisplayName: assetDisplayName.trim() } : {}),
          assetIdentityProof: assetIdentityProof!.trim(),
        } : {}),
        ...(hasAssetProviderIdentityMetadata ? {
          assetProviderIdentity: {
            providerId: assetProviderIdentity!.providerId.trim().toLowerCase(),
            externalSystem: assetProviderIdentity!.externalSystem.trim().toLowerCase(),
            externalType: assetProviderIdentity!.externalType.trim().toLowerCase(),
            externalId: assetProviderIdentity!.externalId.trim(),
          },
          assetProviderIdentityProof: assetProviderIdentityProof!.trim(),
        } : {}),
        objectType,
        objectTypeDescription,
        objectId,
        virtualGroup: attrEntry.virtualGroup ?? requestVirtualGroup,
        attribute: attrEntry.attribute,
        description: attrDescription,
        tags: attrEntry.tags,
        attributeNeedsPersistence: attrEntry.attributeNeedsPersistence,
        valueType: attrEntry.valueType ?? (message.data?.value === null ? packet.message.data?.valueType : undefined),
        presentationKind: attrEntry.presentationKind,
        defaultAggregation: attrEntry.defaultAggregation,
        counterResetPolicy: attrEntry.counterResetPolicy,
        tableColumns: attrEntry.tableColumns,
        systemRole: attrEntry.systemRole,
        relationshipEvidence: attrEntry.relationshipEvidence,
        lifecycle: attrEntry.lifecycle,
        ...(attrEntry.validityMode ? { validityMode: attrEntry.validityMode } : {}),
        ...(attrEntry.expectedIntervalMs ? { expectedIntervalMs: attrEntry.expectedIntervalMs } : {}),
        ...(attrEntry.lifecycleEndValue ? { lifecycleEndValue: attrEntry.lifecycleEndValue } : {}),
        packet,
      };

      // existing single-attribute flow
      const baseDescription =
        singleMsg.description ??
        getAttributeDescription(singleMsg.attribute) ??
        singleMsg.attribute;
      const mqttMessageWithDesc = { ...singleMsg, description: baseDescription };

      const time = UnsPacket.formatToISO8601(new Date());
      if (mode === MessageMode.Delta || mode === MessageMode.Both) {
        this.warnDeprecatedDeltaMode(mode);
      }
      switch (mode) {
        case MessageMode.Raw: {
          await this.processAndEnqueueMessage(mqttMessageWithDesc, time, false);
          break;
        }
        case MessageMode.Delta: {
          const deltaMessage = this.buildGeneratedDeltaMessage(mqttMessageWithDesc);
          await this.processAndEnqueueMessage(deltaMessage, time, true);
          break;
        }
        case MessageMode.Both: {
          await this.processAndEnqueueMessage(mqttMessageWithDesc, time, false);
          const deltaMessageBoth = this.buildGeneratedDeltaMessage(mqttMessageWithDesc);
          await this.processAndEnqueueMessage(deltaMessageBoth, time, true);
          break;
        }
      }
    }
    return;
  }

  private buildGeneratedDeltaMessage(message: InternalMqttMessage): InternalMqttMessage {
    return {
      ...message,
      attribute: `${message.attribute}-delta`,
      description: `${message.description ?? ""} (delta)`,
      // A calculated numeric increment is already a delta. Counter metadata
      // would ask history consumers to difference it a second time.
      ...(typeof message.packet.message.data?.value === "number" ? {
        presentationKind: "delta",
        defaultAggregation: "sum",
        counterResetPolicy: undefined,
      } : {}),
    };
  }

  private warnDeprecatedDeltaMode(mode: MessageMode): void {
    if (this.deltaModeDeprecationWarned) return;
    this.deltaModeDeprecationWarned = true;
    logger.warn(
      `${this.instanceNameWithSuffix} - MessageMode.${mode} is deprecated: producer-side delta calculation loses previous-value state across service restarts. Publish raw cumulative counter values and request delta/rate from Datahub history APIs.`,
    );
  }

  /**
   * Publishes a message to a specified topic.
   *
   * @param topic - The MQTT topic.
   * @param message - The message to publish.
   * @returns A promise that resolves when the message is accepted into the worker queue.
   */
  public publishMessage(topic: string, message: string, options?: IClientPublishOptions): Promise<void> {
    return this.enqueueMessageToWorkerQueue(topic, message, options);
  }

  /**
   * Parses an MQTT packet from a JSON string.
   *
   * @param mqttPacket - The MQTT packet string.
   * @returns A parsed IUnsPacket object or null.
   */
  public parseMqttPacket(mqttPacket: string): IUnsPacket | null {
    return UnsPacket.parseMqttPacket(mqttPacket, this.instanceNameWithSuffix);
  }

  /**
   * Subscribes asynchronously to one or more topics.
   *
   * @param topics - A topic or list of topics.
   */
  public subscribeAsync(topics: string | string[]): void {
    this.worker.postMessage({ command: "subscribeAsync", topics });
  }

  /**
   * Unsubscribes asynchronously from the given topics.
   *
   * @param topics - A list of topics.
   */
  public unsubscribeAsync(topics: string[]): void {
    this.worker.postMessage({ command: "unsubscribeAsync", topics });
  }

  /**
   * Processes and enqueues a message to the worker queue, including handling
   * sequencing, value differences, and tracking of unique topics.
   *
   * @param msg - The MQTT message to process.
   * @param time - The timestamp.
   * @param valueIsCumulative - Whether the value is cumulative.
   */
  private async processAndEnqueueMessage(msg: InternalMqttMessage, time: string, valueIsCumulative: boolean = false): Promise<void> {
    try {
      const attributeType =
        msg.packet.message.data ? UnsAttributeType.Data :
        msg.packet.message.table ? UnsAttributeType.Table : null;
      
      let dataGroup = "";
      if (attributeType == UnsAttributeType.Data)
        dataGroup = msg.packet.message.data.dataGroup ?? "";
      if (attributeType == UnsAttributeType.Table)
        dataGroup = msg.packet.message.table.dataGroup ?? "";

      const { objectType, objectId, asset } = this.resolveObjectIdentity(msg);
      const normalizedTopic = this.normalizeTopicWithObject(msg.topic);
      msg.topic = normalizedTopic;
      const description = msg.description ?? getAttributeDescription(msg.attribute as string) ?? "";
      const objectTypeDescription = msg.objectTypeDescription ?? (objectType ? getObjectTypeDescription(objectType) : undefined);

      // Runtime validation for validity fields
      if (msg.validityMode) {
        const validModes = new Set(["interval", "lifecycle", "static"]);
        if (!validModes.has(msg.validityMode)) {
          logger.warn(`${this.instanceNameWithSuffix} - Invalid validityMode "${msg.validityMode}" for attribute "${msg.attribute}". Expected: interval | lifecycle | static.`);
        }
        if (msg.expectedIntervalMs && msg.validityMode !== "interval") {
          logger.warn(`${this.instanceNameWithSuffix} - expectedIntervalMs is set but validityMode is "${msg.validityMode}" (only used with "interval") for attribute "${msg.attribute}".`);
        }
        if (msg.lifecycleEndValue && msg.validityMode !== "lifecycle") {
          logger.warn(`${this.instanceNameWithSuffix} - lifecycleEndValue is set but validityMode is "${msg.validityMode}" (only used with "lifecycle") for attribute "${msg.attribute}".`);
        }
        if (msg.validityMode === "interval" && !msg.expectedIntervalMs) {
          logger.debug(`${this.instanceNameWithSuffix} - validityMode "interval" without expectedIntervalMs for attribute "${msg.attribute}" — controller will use its default.`);
        }
      }

      this.registerUniqueTopic({
        timestamp: time,
        topic: msg.topic,
        attribute: msg.attribute,
        attributeType: attributeType,
        description,
        tags: msg.tags,
        attributeNeedsPersistence: msg.attributeNeedsPersistence,
        valueType: msg.valueType,
        presentationKind: msg.presentationKind,
        defaultAggregation: msg.defaultAggregation,
        counterResetPolicy: msg.counterResetPolicy,
        tableColumns: msg.tableColumns,
        systemRole: msg.systemRole,
        relationshipEvidence: msg.relationshipEvidence,
        lifecycle: msg.lifecycle,
        dataGroup,
        virtualGroup: msg.virtualGroup,
        asset,
        assetDescription: msg.assetDescription,
        assetStableEntityId: msg.assetStableEntityId,
        assetDisplayName: msg.assetDisplayName,
        assetIdentityProof: msg.assetIdentityProof,
        assetProviderIdentity: msg.assetProviderIdentity,
        assetProviderIdentityProof: msg.assetProviderIdentityProof,
        objectType,
        objectTypeDescription,
        objectId,
        ...(msg.validityMode ? { validityMode: msg.validityMode } : {}),
        ...(msg.expectedIntervalMs ? { expectedIntervalMs: msg.expectedIntervalMs } : {}),
        ...(msg.lifecycleEndValue ? { lifecycleEndValue: msg.lifecycleEndValue } : {}),
      });

      const publishTopic = `${msg.topic}${asset ? `${asset}/` : ""}${objectType ? `${objectType}/` : ""}${objectId ? `${objectId}/` : ""}${msg.attribute}`;
      const sequenceId = this.currentSequenceId.get(msg.topic) ?? 0;
      this.currentSequenceId.set(msg.topic, sequenceId + 1);
      msg.packet.sequenceId = sequenceId;

      if (msg.packet.message.data) {
        const newValue = msg.packet.message.data.value;
        const newUom: MeasurementUnit = msg.packet.message.data.uom;
        const lastValueEntry = this.lastValues.get(publishTopic);
        const currentTime = new Date(msg.packet.message.data.time);

        if (lastValueEntry && lastValueEntry.uom === newUom && typeof lastValueEntry.value === typeof newValue) {
          const intervalBetweenMessages = currentTime.getTime() - lastValueEntry.timestamp.getTime();
          const lastValue = lastValueEntry.value;
          this.lastValues.set(publishTopic, { value: newValue, uom: newUom, timestamp: currentTime, ...(newValue === null ? { valueType: msg.packet.message.data.valueType } : {}) });
          // Compute the delta and manage cumulative resets
          if (valueIsCumulative == true && typeof newValue === "number" && typeof lastValue === "number") {
            // Skip if newValue is 0 (likely a glitch)
            if (newValue === 0) {
              return; // Don't process or enqueue
            }
            const delta = newValue - lastValue;
            msg.packet.message.data.value = delta < 0 ? newValue : delta;
          }
          msg.packet.interval = intervalBetweenMessages;
          await this.enqueueMessageToWorkerQueue(publishTopic, JSON.stringify(msg.packet));
        } else {
          this.lastValues.set(publishTopic, { value: newValue, uom: newUom, timestamp: currentTime, ...(newValue === null ? { valueType: msg.packet.message.data.valueType } : {}) });
          logger.debug(`${this.instanceNameWithSuffix} - Need one more packet to calculate interval on topic ${publishTopic}`);
          if (valueIsCumulative === false) {
            await this.enqueueMessageToWorkerQueue(publishTopic, JSON.stringify(msg.packet));
          } else {
            logger.debug(`${this.instanceNameWithSuffix} - Need one more packet to calculate difference on value in data for topic ${publishTopic}`);
          }
        }
      } else if (msg.packet.message.table) {
        await this.enqueueMessageToWorkerQueue(publishTopic, JSON.stringify(msg.packet));
      } else {
        logger.error(`${this.instanceNameWithSuffix} - Error publishing message to topic ${publishTopic}: packet.message must include data or table`);
      }
    } catch (error: any) {
      logger.error(`${this.instanceNameWithSuffix} - Error publishing message to topic ${msg.topic}${msg.attribute}: ${error.message}`);
      throw error;
    }
  }

  /**
   * Stops the UnsProxy instance and cleans up resources.
   */
  public stop(options: UnsMqttProxyStopOptions = {}): Promise<void> {
    if (this.stopPromise) {
      return this.stopPromise;
    }

    this.lifecycleState = "stopping";
    this.stopPromise = this.performStop(options).catch(error => {
      if (this.unsParameters.publishQueue && this.lifecycleState !== "stopped") this.stopPromise = null;
      throw error;
    });
    return this.stopPromise;
  }

  private async performStop(options: UnsMqttProxyStopOptions): Promise<void> {
    await super.stop();
    const drain = options.drain ?? true;
    const timeoutMs = options.timeoutMs ?? UnsMqttProxy.DEFAULT_DRAIN_TIMEOUT_MS;
    let stopError: Error | null = null;

    if (drain) {
      try {
        await this.flush(timeoutMs);
      } catch (error: any) {
        stopError = error instanceof Error ? error : new Error(String(error));
        logger.error(`${this.instanceNameWithSuffix} - Error draining publishes before stop: ${stopError.message}`);
      }
    }

    if (this.worker && this.unsParameters.publishQueue && !this.workerFailure) {
      // A failed spill must keep the live worker/RAM available for inspection or retry.
      await this.requestPublishQueue("closePublisher", timeoutMs);
    }
    if (this.worker) {
      this.expectedWorkerExit = true;
      try {
        const exitCode = await this.worker.terminate();
        logger.info(`${this.instanceNameWithSuffix} - Worker terminated with exit code ${exitCode}`);
      } catch (error: any) {
        const terminationError = error instanceof Error ? error : new Error(String(error));
        logger.error(`${this.instanceNameWithSuffix} - Error terminating worker: ${terminationError.message}`);
        stopError ??= terminationError;
      }
    }

    this.lifecycleState = "stopped";
    this.rejectOutstandingPublishes(stopError ?? new Error("UnsProxy has been stopped"));

    if (stopError) {
      throw stopError;
    }
  }

  /** A completed migration owns this fence until the original process exits. */
  public sealPublishes(): void { this.publishesSealed = true; }

  public getPublishQueueStatus(): MqttPublishQueueStatus | undefined {
    return this.publishQueueStatus ? { ...this.publishQueueStatus } : undefined;
  }

  private requestPublishQueue(command: "flushPublishes" | "closePublisher", timeoutMs: number): Promise<void> {
    if (!Number.isFinite(timeoutMs) || timeoutMs <= 0) return Promise.reject(new Error("MQTT queue timeout must be positive and finite"));
    if (this.queueRequests.size >= 64) return Promise.reject(new Error("Too many pending MQTT queue control requests"));
    return new Promise((resolve, reject) => {
      const id = randomUUID();
      const timer = setTimeout(() => {
        this.queueRequests.delete(id); reject(new Error("MQTT queue control timed out; outcome unconfirmed"));
      }, timeoutMs);
      this.queueRequests.set(id, { resolve, reject, timer });
      try { this.worker.postMessage({ command, id, timeoutMs }); }
      catch (error) { clearTimeout(timer); this.queueRequests.delete(id); reject(error); }
    });
  }

  private failPendingPublishes(reason: Error): void {
    for (const request of this.queueRequests.values()) { clearTimeout(request.timer); request.reject(reason); }
    this.queueRequests.clear();
    this.workerFailure = reason;
    this.rejectOutstandingPublishes(reason);
  }

  private rejectOutstandingPublishes(reason: Error): void {
    for (const waiter of this.capacityWaiters.splice(0)) waiter.reject(reason);
    for (const pending of this.pendingEnqueues.values()) {
      pending.reject(reason);
    }
    this.pendingEnqueues.clear();
    this.admissionBytes.clear(); this.pendingAdmissionBytes = 0;
    this.pendingPublishCompletions.clear();

    const waiters = this.drainWaiters.splice(0);
    for (const waiter of waiters) {
      if (waiter.timer) {
        clearTimeout(waiter.timer);
      }
      waiter.reject(reason);
    }
  }

  private notifyDrainWaiters(): void {
    if (!this.workerFailure && !this.publishesSealed && this.lifecycleState === "running" && this.capacityWaiters.length
        && this.pendingEnqueues.size + this.pendingPublishCompletions.size + this.capacityReservations < this.unsParameters.maxPendingPublishes!) {
      this.capacityReservations++;
      this.capacityWaiters.shift()!.resolve();
    }
    if (this.workerFailure) {
      const waiters = this.drainWaiters.splice(0);
      for (const waiter of waiters) {
        if (waiter.timer) {
          clearTimeout(waiter.timer);
        }
        waiter.reject(this.workerFailure);
      }
      return;
    }
    if (this.pendingEnqueues.size !== 0 || this.pendingPublishCompletions.size !== 0 || this.capacityWaiters.length || this.capacityReservations) {
      return;
    }
    const waiters = this.drainWaiters.splice(0);
    for (const waiter of waiters) {
      if (waiter.timer) {
        clearTimeout(waiter.timer);
      }
      waiter.resolve();
    }
  }

  private removeDrainWaiter(waiterToRemove: { resolve: () => void; reject: (reason?: any) => void; timer?: NodeJS.Timeout }): void {
    this.drainWaiters = this.drainWaiters.filter((waiter) => waiter !== waiterToRemove);
  }

}
