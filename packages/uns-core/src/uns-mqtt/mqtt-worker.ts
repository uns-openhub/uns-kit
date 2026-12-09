import { MqttPublishQueue } from "./publish-queue.js";
import { IClientPublishOptions } from "mqtt";
import { join } from "path";
import { parentPort } from "worker_threads";
import { randomUUID } from "node:crypto";

import { basePath } from "../base-path.js";
import logger from "../logger.js";
import { IMqttWorkerData } from "./mqtt-interfaces.js";
import MqttProxy from "./mqtt-proxy.js";
import { ThrottledPublisher, ThrottledSubscriber } from "./throttled-queue.js";

export class MqttWorker {
  private mqttProxy: MqttProxy;
  protected publisher: ThrottledPublisher | MqttPublishQueue;
  protected subscriber: ThrottledSubscriber;
  private defaultPublishOptions?: IClientPublishOptions;
  private readonly queuedQos0Input: boolean;
  private pendingInput?: { id: string; resolve: () => void; reject: (error: Error) => void };

  constructor(workerData: IMqttWorkerData) {
    const publishThrottlingDelay = workerData.publishThrottlingDelay ?? 1;
    const publishConcurrency = workerData.publishConcurrency ?? 1;
    const maxPendingPublishes = workerData.maxPendingPublishes;
    const subscribeThrottlingDelay = workerData.subscribeThrottlingDelay ?? 1;
    const persistToDisk = workerData.persistToDisk ?? false;
    const mqttHost = workerData.mqttHost;
    const instanceName = workerData.instanceNameWithSuffix;
    const mqttParameters = workerData.mqttParameters;
    const publisherActive = workerData.publisherActive;
    const subscriberActive = workerData.subscriberActive;
    const defaultPublishOptions = workerData.defaultPublishOptions;
    this.defaultPublishOptions = defaultPublishOptions;
    this.queuedQos0Input = workerData.managedInput === true && Boolean(mqttParameters?.queuedHandoverQos0Input);

    // Initialize and start the MQTT proxy.
    this.mqttProxy = new MqttProxy(mqttHost, instanceName, mqttParameters, this);
    void this.mqttProxy.start()?.catch((): void => {});

    // Set up the event listener for incoming messages from the MQTT proxy.
    this.mqttProxy.event.on("input", (event) => {
      this.subscriber.enqueue(event.topic, event.message.toString());
    });

    // Set up the event listener for status messages from the MQTT proxy.
    this.mqttProxy.event.on("mqttProxyStatus", (event) => {
      parentPort?.postMessage({
        command: "mqttProxyStatus",
        event: event.event,
        value: event.value,
        statusTopic: event.statusTopic,
        uom: event.uom,
      });
    });

    this.mqttProxy.event.on("mqttSubscriptionStatus", (subscriptions) => {
      parentPort?.postMessage({ command: "mqttSubscriptionStatus", subscriptions });
    });

    // Define the publish function to be used by the ThrottledPublisher.
    const publishFunction = async (topic: string, message: string, id: string, options?: IClientPublishOptions): Promise<void> => {
      const publishOptions = options ?? defaultPublishOptions;
      try {
        await this.mqttProxy.publish(topic, message, publishOptions);
      } catch (reason: any) {
        logger.error(`${instanceName} - Error publishing message to topic ${topic}: ${reason?.message ?? String(reason)}`);
        throw reason;
      }
    };

    // Create an instance of ThrottledPublisher.
    if (workerData.publishQueue) {
      if (publishConcurrency !== 1 || persistToDisk) throw Error("MQTT output persistence requires serial publishing and cannot combine with legacy persistToDisk");
      if (!workerData.publishQueueIdentity) throw Error("MQTT outbox requires an explicit stable owner/destination identity");
      this.publisher = new MqttPublishQueue(workerData.publishQueue, workerData.publishQueueIdentity,
        record => this.mqttProxy.publishConfirmed(record.topic, record.message, record.options,
          workerData.publishQueue.publishTimeoutMs ?? 10000), publisherActive,
        status => parentPort?.postMessage({ command: "publishQueueStatus", status }));
    } else {
    this.publisher = new ThrottledPublisher(
      publishThrottlingDelay,
      publishFunction,
      persistToDisk,
      join(basePath, "/workerQueue/", "throttled-publisher-queue.json"),
      instanceName,
      publisherActive,
      publishConcurrency,
      maxPendingPublishes,
    );
    }

    // Define the message handler for incoming messages.
    const messageHandler = async (topic: string, message: string): Promise<void> => {
      if (workerData.managedInput) {
        await new Promise<void>((resolve, reject) => {
          const id = randomUUID();
          this.pendingInput = { id, resolve, reject };
          parentPort?.postMessage({ command: "input", id, topic, message });
        });
        return;
      }
      parentPort?.postMessage({
        command: "input",
        topic: topic,
        message: message,
      });
    };

    // Create an instance of ThrottledSubscriber.
    this.subscriber = new ThrottledSubscriber(
      subscribeThrottlingDelay,
      messageHandler,
      persistToDisk,
      join(basePath, "/workerQueue/", "throttled-subscriber-queue.json"),
      instanceName,
      subscriberActive,
      workerData.managedInput === true,
    );

    // Set up the message listener for commands from the main thread.
    this.initializeMessageListener();
  }

  /**
   * Listen for incoming messages from the main thread and process them.
   */
  private initializeMessageListener(): void {
    parentPort?.on("message", async (msg) => {
      if (msg?.command === "inputComplete" && this.pendingInput?.id === msg.id) {
        const pending = this.pendingInput;
        this.pendingInput = undefined;
        if (msg.status === "success") pending.resolve();
        else pending.reject(Error("Managed MQTT input failed; original input retained for review"));
      } else if (msg && msg.command === "enqueue" && msg.id && msg.topic && msg.message !== undefined) {
        try {
          const publishPromise = this.publisher.enqueueOrThrow(msg.topic, msg.message, msg.id, msg.options ?? this.defaultPublishOptions);
          parentPort?.postMessage({
            command: "enqueueAccepted",
            id: msg.id,
            status: "accepted",
          });
          const { id, topic } = msg;
          void publishPromise
            .then(() => {
              parentPort?.postMessage({
                command: "publishResult",
                id,
                status: "success",
                topic,
              });
            })
            .catch((error: any) => {
              parentPort?.postMessage({
                command: "publishResult",
                id,
                status: "error",
                topic,
                error: error?.message ?? String(error),
              });
            });
        } catch (error: any) {
          parentPort?.postMessage({
            command: "enqueueAccepted",
            id: msg.id,
            status: "error",
            error: error?.message ?? String(error),
          });
        }
      } else if (msg?.command === "observeQueuedHandoverOutput" && this.publisher instanceof MqttPublishQueue) {
        try {
          parentPort?.postMessage({ command: "publishQueueReply", id: msg.id, status: "success",
            result: { snapshot: this.publisher.snapshot(), observedAt: Date.now(),
              managed: this.publisher.handoverNamespace() } });
        } catch {
          parentPort?.postMessage({ command: "publishQueueReply", id: msg.id, status: "error", error: "MQTT output observation unavailable" });
        }
      } else if (msg?.command === "releaseQueuedHandoverOutput") {
        try {
          this.publisher.becomeActive({ batchSize: 0, referenceHash: "" });
          parentPort?.postMessage({ command: "publishQueueReply", id: msg.id, status: "success" });
        } catch {
          parentPort?.postMessage({ command: "publishQueueReply", id: msg.id, status: "error", error: "MQTT output release unconfirmed" });
        }
      } else if (msg?.command === "flushPublishes" && this.publisher instanceof MqttPublishQueue) {
        try {
          await this.publisher.waitForIdle(msg.timeoutMs);
          parentPort?.postMessage({ command: "publishQueueReply", id: msg.id, status: "success" });
        } catch {
          parentPort?.postMessage({ command: "publishQueueReply", id: msg.id, status: "error", error: "MQTT queue drain failed or timed out; pending work retained" });
        }
      } else if (msg?.command === "closePublisher" && this.publisher instanceof MqttPublishQueue) {
        try {
          await this.mqttProxy.stop({ force: true });
          await this.publisher.close();
          parentPort?.postMessage({ command: "publishQueueReply", id: msg.id, status: "success" });
        } catch {
          parentPort?.postMessage({ command: "publishQueueReply", id: msg.id, status: "error", error: "MQTT output could not be safely persisted/closed; worker retained" });
        }
      } else if (msg && msg.command === "subscribeAsync" && msg.topics) {
        void this.mqttProxy.subscribeAsync(msg.topics).catch(() => {
          parentPort?.postMessage({ command: "publishQueueControlError", error: "MQTT subscription was not confirmed" });
        });
      } else if (msg && msg.command === "unsubscribeAsync" && msg.topics) {
        void this.mqttProxy.unsubscribeAsync(msg.topics).catch(() => {
          parentPort?.postMessage({ command: "publishQueueControlError", error: "MQTT unsubscribe was not confirmed" });
        });
      } else if (msg?.command === "closeQueuedHandoverQos0Input" || msg?.command === "openQueuedHandoverQos0Input") {
        try {
          if (!this.queuedQos0Input) throw Error("Queued QoS 0 worker inlet is unavailable");
          let result: { closedAt: number } | { openedAt: number };
          if (msg.command === "closeQueuedHandoverQos0Input") {
            result = await this.mqttProxy.closeQueuedHandoverQos0Input();
            await this.subscriber.drainQueuedHandoverQos0Input();
          } else {
            await this.subscriber.drainQueuedHandoverQos0Input();
            this.subscriber.becomeActive({ batchSize: 0, referenceHash: "" });
            result = await this.mqttProxy.openQueuedHandoverQos0Input();
          }
          parentPort?.postMessage({ command: "publishQueueReply", id: msg.id, status: "success", result });
        } catch {
          parentPort?.postMessage({ command: "publishQueueReply", id: msg.id, status: "error", error: "Queued QoS 0 input boundary is unconfirmed" });
        }
      } else if (msg?.command === "drainSubscriberInput") {
        try {
          await this.mqttProxy.pauseSubscriptions();
          await this.subscriber.drainOwnedInput();
          parentPort?.postMessage({ command: "publishQueueReply", id: msg.id, status: "success" });
        } catch {
          parentPort?.postMessage({ command: "publishQueueReply", id: msg.id, status: "error", error: "MQTT input drain unconfirmed; pending input retained" });
        }
      } else if (msg?.command === "previewSubscriberInput" || msg?.command === "reviewSubscriberInput") {
        try {
          if (!this.mqttProxy.isHandoverInputReady()) throw Error("MQTT input subscriptions are not ready");
          const result = msg.command === "previewSubscriberInput" ? this.subscriber.getInputPreview() : this.subscriber.canResumeInput(msg.preview);
          parentPort?.postMessage({ command: "publishQueueReply", id: msg.id, status: "success", result });
        } catch {
          parentPort?.postMessage({ command: "publishQueueReply", id: msg.id, status: "error", error: "MQTT input boundary review unavailable" });
        }
      } else if (msg?.command === "prepareSubscriberResume" || msg?.command === "activatePreparedSubscriber") {
        try {
          if (!this.mqttProxy.permitsOrdinaryInputActivation()) throw Error("Queued handover fences MQTT input");
          if (msg.command === "prepareSubscriberResume") this.subscriber.prepareResume(msg.cursor);
          else this.subscriber.activatePreparedResume();
          parentPort?.postMessage({ command: "publishQueueReply", id: msg.id, status: "success" });
        } catch {
          parentPort?.postMessage({ command: "publishQueueReply", id: msg.id, status: "error", error: "MQTT subscriber resume not proven" });
        }
      } else if (msg && msg.command === "setPublisherActive") {
        try { this.publisher.becomeActive({batchSize: msg?.batchSize, referenceHash: msg?.referenceHash}); }
        catch { parentPort?.postMessage({ command: "publishQueueControlError", error: "Persistent output cannot resume using a legacy skip hash" }); }
      } else if (msg && msg.command === "setPublisherPassive") {
        const snapshot = await this.publisher.becomePassive(3);
        parentPort?.postMessage({
          command: "handover_publisher",
          ...snapshot
        });          
      } else if (msg && msg.command === "setSubscriberActive") {
        try {
          if (!this.mqttProxy.permitsOrdinaryInputActivation()) throw Error("Queued handover fences MQTT input");
          this.subscriber.becomeActive({batchSize: msg?.batchSize, referenceHash: msg?.referenceHash});
        }
        catch { parentPort?.postMessage({ command: "publishQueueControlError", error: "MQTT input activation blocked; retained input requires review" }); }
      } else if (msg && msg.command === "setSubscriberPassive") {
        const snapshot = await this.subscriber.becomePassive(3, msg.strict === true);
        parentPort?.postMessage({
          command: "handover_subscriber",
          ...snapshot
        });          
      }
    });
  }

  /**
   * Get the state of the publisher.
   */
  public getPublisherState(): boolean {
    return this.publisher.getState();
  }
  /**
   * Get the state of the subscriber.
   */
  public getSubscriberState(): boolean {
    return this.subscriber.getState();
  }

}
