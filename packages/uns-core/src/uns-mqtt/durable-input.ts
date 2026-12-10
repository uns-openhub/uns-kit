import mqtt, { type IClientOptions, type MqttClient } from "mqtt";
import { createHash } from "node:crypto";

import type { ResolvedMqttChannel } from "../uns-config/mqtt-channel.js";
import { SubscriptionReadiness, type MqttSubscriptionStatus } from "./subscription-readiness.js";

export interface DurableInputOptions {
  channel: ResolvedMqttChannel;
  clientId: string;
  sessionExpirySeconds: number;
  topics: string[];
  /** Resolve only after the application has durably accepted the delivery. */
  admit(topic: string, payload: Buffer): Promise<void>;
  onReady(ready: boolean): void;
  onSubscriptions?(subscriptions: MqttSubscriptionStatus[]): void;
  onFailure(error: Error): void;
}

/** Exclusive MQTT 5 subscriber. close() leaves its subscriptions and outstanding deliveries at the broker. */
export class DurableMqttInput {
  readonly checkpoint: string;
  private client?: MqttClient;
  private pending?: Promise<void>;
  private cancelOpening?: () => void;
  private confirmed = false;
  private failed = false;

  get ready() {
    return this.confirmed;
  }

  constructor(private readonly options: DurableInputOptions) {
    const { channel, topics, clientId, sessionExpirySeconds } = options;
    if (
      !clientId.trim() ||
      !topics.length ||
      !Number.isSafeInteger(sessionExpirySeconds) ||
      sessionExpirySeconds < 1 ||
      sessionExpirySeconds > 0xffffffff
    ) {
      throw Error("Invalid persistent MQTT input configuration");
    }
    this.checkpoint = createHash("sha256")
      .update(
        JSON.stringify([
          "mqtt-qos1-v1",
          channel.protocol ?? "mqtt",
          channel.host,
          channel.port,
          channel.hosts,
          channel.servers,
          clientId,
          sessionExpirySeconds,
          [...new Set(topics)].sort(),
        ]),
      )
      .digest("hex");
  }

  private readiness(value: boolean) {
    if (this.confirmed === value) return;
    this.confirmed = value;
    this.options.onReady(value);
  }

  async open(mode: boolean | "fresh" = false): Promise<void> {
    if (this.client || this.failed) throw Error("Persistent MQTT input is already open or requires recovery");
    const { channel, clientId, sessionExpirySeconds, topics } = this.options;
    const protocol = channel.protocol ?? "mqtt";
    const port = channel.port ?? { mqtt: 1883, tcp: 1883, mqtts: 8883, ssl: 8883, ws: 80, wss: 443 }[protocol];
    const servers = channel.servers?.map((server) => ({ ...server, port: server.port ?? port })) ?? channel.hosts?.map((host) => ({ host, port }));
    const settings: IClientOptions = {
      host: channel.host,
      protocol,
      port,
      servers,
      username: channel.username,
      password: channel.password,
      ca: channel.ca,
      cert: channel.cert,
      key: channel.key,
      servername: channel.servername,
      rejectUnauthorized: channel.rejectUnauthorized,
      keepalive: channel.keepalive,
      connectTimeout: channel.connectTimeout ?? 10000,
      reconnectPeriod: channel.reconnectPeriod ?? 1000,
      protocolVersion: 5,
      clientId,
      clean: false,
      manualConnect: true,
      resubscribe: false,
      properties: { ...channel.properties, sessionExpiryInterval: sessionExpirySeconds, receiveMaximum: 1, topicAliasMaximum: 0 },
    };
    const client = mqtt.connect(settings);
    this.client = client;
    if (this.options.onSubscriptions) {
      const subscriptions = new SubscriptionReadiness();
      client.on("packetsend", packet => subscriptions.sent(packet));
      client.on("packetreceive", packet => {
        if (packet.cmd !== "suback" && packet.cmd !== "unsuback") return;
        subscriptions.received(packet);
        this.options.onSubscriptions?.(subscriptions.snapshot());
      });
      client.on("close", () => {
        subscriptions.connection(false);
        this.options.onSubscriptions?.([]);
      });
    }
    let requireSession = mode === true;
    let accepted = false;
    let generation = 0;
    await new Promise<void>((resolve, reject) => {
      const fail = (reason: Error) => {
        if (this.client !== client || this.failed) return;
        this.failed = true;
        accepted = false;
        this.readiness(false);
        client.end(true);
        reject(reason);
        this.options.onFailure(reason);
      };
      this.cancelOpening = () => reject(Error("Persistent MQTT input closed while opening"));
      const deadline = setTimeout(() => fail(Error("Timed out confirming persistent MQTT subscription")), settings.connectTimeout! * 2);
      const complete = () => {
        clearTimeout(deadline);
        resolve();
      };
      client.on("end", () => clearTimeout(deadline));
      client.on("disconnect", (packet) => {
        if (packet.reasonCode === 0x8e) fail(Error("Another MQTT client took over this archive session"));
      });
      client.on("error", (err) => {
        // MQTT.js retries transient network errors with the same client ID.
        if (settings.reconnectPeriod === 0 || typeof (err as { code?: unknown }).code === "number") fail(err);
      });
      client.on("close", () => {
        generation++;
        accepted = false;
        if (this.client === client) this.readiness(false);
      });
      client.on("connect", (packet) => {
        if (this.client !== client || this.failed) return;
        if (mode === "fresh" && !requireSession && packet.sessionPresent) {
          fail(Error("A fresh persistent MQTT session was expected"));
          return;
        }
        if (requireSession && !packet.sessionPresent) {
          // A failed resume otherwise leaves a new empty session that can look valid to the next attempt.
          const missing = () => fail(Error("Persistent MQTT session missing"));
          void client.endAsync(false, { properties: { sessionExpiryInterval: 0 } }).then(missing, missing);
          return;
        }
        if ((packet.properties?.sessionExpiryInterval ?? sessionExpirySeconds) < sessionExpirySeconds) {
          fail(Error("Broker shortened the requested persistent session lifetime"));
          return;
        }
        accepted = true;
        const connection = ++generation;
        void client
          .subscribeAsync(topics, { qos: 1, rh: 1 })
          .then((grants) => {
            if (connection !== generation || this.client !== client) return;
            if (grants.length !== topics.length || grants.some((grant) => grant.qos !== 1)) {
              fail(Error("Broker did not grant QoS 1"));
              return;
            }
            requireSession = true;
            this.readiness(true);
            complete();
          })
          .catch((error) => {
            if (connection === generation && this.client === client && client.connected) fail(error);
          });
      });
      // MQTT.js sends PUBACK only after handleMessage succeeds.
      client.handleMessage = (packet, done) => {
        if (!accepted || this.client !== client) {
          client.stream.destroy();
          done(Error("MQTT intake closed"));
          return;
        }
        const work = Promise.resolve().then(() => this.options.admit(packet.topic.toString(), Buffer.from(packet.payload)));
        this.pending = work;
        void work
          .then(
            () => done(),
            (error) => {
              fail(error instanceof Error ? error : Error("Durable MQTT admission failed"));
              done(Error("MQTT delivery was not committed"));
            },
          )
          .finally(() => {
            if (this.pending === work) this.pending = undefined;
          });
      };
      client.connect();
    }).finally(() => {
      this.cancelOpening = undefined;
    });
  }

  async close(): Promise<void> {
    const client = this.client;
    if (!client) return;
    this.client = undefined;
    this.cancelOpening?.();
    this.readiness(false);
    const pending = this.pending;
    try {
      await pending;
    } finally {
      if (!client.disconnected) await client.endAsync(false);
    }
  }
}
