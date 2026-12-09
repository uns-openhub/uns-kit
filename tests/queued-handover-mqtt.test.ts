import { EventEmitter } from "node:events";
import { createPrivateKey, randomUUID, sign } from "node:crypto";
import type { MqttClient } from "mqtt";
import { expect, it, vi } from "vitest";
import {
  createQueuedMqttHandoverApproval, observeQueuedMqttHandover, startQueuedMqttHandover,
} from "../packages/uns-core/src/runtime/queued-handover-mqtt.js";
import { queuedHandoverEvidenceDigest, type QueuedHandoverBinding, type QueuedHandoverStatus } from "../packages/uns-core/src/runtime/queued-handover.js";
import { retainedStoreDigest } from "../packages/uns-core/src/runtime/retained-store-files.js";

function binding(): QueuedHandoverBinding {
  return {
    protocol: 1, operationId: randomUUID(), reviewedChecksum: "a".repeat(64),
    sourceLaunchId: randomUUID(), targetLaunchId: randomUUID(),
    sourceQueueIdentity: "b".repeat(64), targetQueueIdentity: "c".repeat(64),
    expiresAt: Date.now() + 30_000,
  };
}

class ConnectedBrokerClient extends EventEmitter {
  connected = true;
  subscribeAsync = vi.fn(async () => [{ qos: 1 }]);
  publishAsync = vi.fn(async (_topic: string, _message: string) => {});
}

it("authenticates the operation, topic, launch and payload without disclosing grant keys", async () => {
  const operation = binding();
  const grants = createQueuedMqttHandoverApproval(operation);
  const observer = observeQueuedMqttHandover(grants.approval);
  const client = new ConnectedBrokerClient();
  const status: QueuedHandoverStatus = {
    protocol: 1, phase: "ready", observedAt: Date.now(), inputBoundary: "durable-replay-v1",
    launchId: operation.sourceLaunchId, queueIdentity: operation.sourceQueueIdentity, queues: [],
  };
  const peer = startQueuedMqttHandover({
    client: client as unknown as MqttClient, grant: grants.source,
    runtime: { status: async () => status, respond: vi.fn() },
    fenceDrainedSource: vi.fn(async () => {}),
  });
  try {
    await vi.waitFor(() => expect(client.publishAsync).toHaveBeenCalledTimes(1));
    const [topic, wire] = client.publishAsync.mock.calls[0]!;
    const payload = JSON.parse(wire);
    expect(observer.read(topic, Buffer.from(wire))).toEqual({ role: "source", status });
    expect(wire).not.toContain(grants.source.privateKey);
    expect(observer.read(observer.topics[1]!, Buffer.from(wire))).toBeUndefined();
    expect(observer.read(topic, Buffer.from(JSON.stringify({
      ...payload, status: { ...status, launchId: operation.targetLaunchId },
    })))).toBeUndefined();
    expect(observer.read(topic, Buffer.from(JSON.stringify({
      ...payload, status: { ...status, observedAt: status.observedAt + 1 },
    })))).toBeUndefined();
    expect(observeQueuedMqttHandover(createQueuedMqttHandoverApproval(operation).approval)
      .read(topic, Buffer.from(wire))).toBeUndefined();
  } finally { peer.close(); }
});

it("rejects QoS 0 loss approval and a source without an application write fence", () => {
  const operation = binding();
  expect(() => createQueuedMqttHandoverApproval({ ...operation, acceptedInputLoss: true })).toThrow();
  const grants = createQueuedMqttHandoverApproval(operation);
  expect(() => startQueuedMqttHandover({
    client: new ConnectedBrokerClient() as unknown as MqttClient, grant: grants.source,
    runtime: { status: vi.fn(), respond: vi.fn() },
  })).toThrow(/source fence/);
});

it("accepts completion only for signed, linked terminal receipts and a confirmed empty source", () => {
  const operation = binding();
  const grants = createQueuedMqttHandoverApproval(operation);
  const observer = observeQueuedMqttHandover(grants.approval);
  const observedAt = Date.now();
  const queue = { id: "journal", purpose: "Journal", unit: "parts", owner: "application",
    pending: 0, inFlight: 0, quality: "exact", observedAt } as const;
  const drained = { ...operation, phase: "source-drained", observedAt,
    inputBoundaryDigest: "d".repeat(64), previousDigest: "e".repeat(64) } as const;
  const source: QueuedHandoverStatus = {
    protocol: 1, phase: "source-drained", binding: operation, role: "source", observedAt,
    inputBoundary: "durable-replay-v1", launchId: operation.sourceLaunchId, queueIdentity: operation.sourceQueueIdentity,
    queues: [queue], evidence: drained,
  };
  const released = { ...drained, phase: "target-released", previousDigest: queuedHandoverEvidenceDigest(drained) } as const;
  const target: QueuedHandoverStatus = {
    ...source, phase: "target-released", role: "target", launchId: operation.targetLaunchId,
    queueIdentity: operation.targetQueueIdentity, evidence: released,
  };
  const signed = (role: "source" | "target", status: QueuedHandoverStatus) => {
    const unsigned = { protocol: 1, approvalDigest: retainedStoreDigest(grants.approval), role, status };
    const key = createPrivateKey({ key: Buffer.from(grants[role].privateKey, "base64url"), format: "der", type: "pkcs8" });
    return Buffer.from(JSON.stringify({ ...unsigned, signature: sign(null, Buffer.from(retainedStoreDigest(unsigned)), key).toString("base64url") }));
  };
  const sourceReceipt = signed("source", source);
  const targetReceipt = signed("target", target);
  expect(observer.complete(sourceReceipt, targetReceipt)).toEqual({ source, target });
  expect(observer.complete(sourceReceipt, Buffer.from("{}"))).toBeUndefined();
  expect(observer.complete(signed("source", { ...source, queues: [{ ...queue, pending: 1 }] }), targetReceipt)).toBeUndefined();
  expect(observer.complete(sourceReceipt, signed("target", { ...target,
    evidence: { ...released, previousDigest: "f".repeat(64) } }))).toBeUndefined();
});
