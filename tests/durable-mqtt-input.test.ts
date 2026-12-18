import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, open, rm } from "node:fs/promises";
import { createRequire } from "node:module";
import { connect, createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, it, vi } from "vitest";

import { DurableMqttInput } from "../packages/uns-core/src/uns-mqtt/durable-input.js";

const endpoint = process.env.UNS_KIT_TEST_MQTT;
const requireCore = createRequire(new URL("../packages/uns-core/package.json", import.meta.url));
const mqtt = requireCore("mqtt");
const { parser } = createRequire(requireCore.resolve("mqtt"))("mqtt-packet");

it.skipIf(!endpoint)(
  "sends no PUBACK on failed admission and resumes the delivery before acknowledging it",
  async () => {
    const broker = new URL(endpoint!);
    expect(broker.hostname).toBe("127.0.0.1");
    const acks: number[] = [];
    const proxy = createServer((downstream) => {
      const upstream = connect(Number(broker.port), broker.hostname);
      const packets = parser({ protocolVersion: 5 });
      downstream.on("data", (bytes) => packets.parse(bytes));
      packets.on("packet", (packet: { cmd: string; messageId: number }) => {
        if (packet.cmd === "puback") acks.push(packet.messageId);
      });
      downstream.on("error", () => upstream.destroy());
      upstream.on("error", () => downstream.destroy());
      downstream.on("close", () => upstream.destroy());
      upstream.on("close", () => downstream.destroy());
      downstream.pipe(upstream).pipe(downstream);
    });
    proxy.listen(0, "127.0.0.1");
    await once(proxy, "listening");
    const root = await mkdtemp(join(tmpdir(), "durable-input-"));
    const channel = { host: "127.0.0.1", port: (proxy.address() as { port: number }).port };
    const topic = "test/input/" + randomUUID();
    const publisher = await mqtt.connectAsync(endpoint!);
    const onFailure = vi.fn();
    const options = { channel, topics: [topic], clientId: randomUUID(), sessionExpirySeconds: 240, onReady() {}, onFailure };
    let rejectAdmission: (error: Error) => void = () => {};
    let started = false;
    const initial = new DurableMqttInput({
      ...options,
      async admit() {
        started = true;
        await new Promise<void>((_, reject) => {
          rejectAdmission = reject;
        });
      },
    });
    let first = false;
    let durable = false;
    let finish: () => void = () => {};
    const successor = new DurableMqttInput({
      ...options,
      async admit(_, payload) {
        expect(payload.toString()).toBe("measurement");
        first = true;
        await new Promise<void>((resolve) => {
          finish = resolve;
        });
        const file = await open(join(root, "journal"), "a", 0o600);
        try {
          await file.write(payload);
          await file.sync();
        } finally {
          await file.close();
        }
        durable = true;
      },
    });
    try {
      await initial.open();
      await publisher.publishAsync(topic, "measurement", { qos: 1 });
      await vi.waitFor(() => expect(started).toBe(true));
      expect(acks).toEqual([]);
      rejectAdmission(Error("disk unavailable"));
      await vi.waitFor(() => expect(onFailure).toHaveBeenCalledOnce());
      await initial.close();
      expect(acks).toEqual([]);
      // Reusing this session for a 0 -> 1 transition would replay the old owner's backlog.
      const staleAdmission = vi.fn(async () => {});
      const wrongSession = new DurableMqttInput({ ...options, admit: staleAdmission, onFailure: vi.fn() });
      await expect(wrongSession.open("fresh")).rejects.toThrow("fresh persistent MQTT session");
      await wrongSession.close();
      expect(staleAdmission).not.toHaveBeenCalled();
      const resumed = successor.open(true);
      await vi.waitFor(() => expect(first).toBe(true));
      expect(acks).toEqual([]);
      finish();
      await resumed;
      await vi.waitFor(() => expect(acks).toHaveLength(1));
      expect(durable).toBe(true);
      await successor.close();
      for (let attempt = 0; attempt < 2; attempt++) {
        const missing = new DurableMqttInput({ ...options, clientId: "absent-" + options.clientId, async admit() {} });
        await expect(missing.open(true)).rejects.toThrow("session missing");
        await missing.close();
      }
    } finally {
      finish();
      await initial.close();
      await successor.close();
      await publisher.endAsync(true);
      await new Promise<void>((resolve) => proxy.close(() => resolve()));
      await rm(root, { recursive: true, force: true });
    }
  },
  15000,
);
