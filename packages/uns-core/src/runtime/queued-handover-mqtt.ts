import { createPrivateKey, createPublicKey, generateKeyPairSync, randomUUID, sign, verify } from "node:crypto";
import type { MqttClient } from "mqtt";
import { readRetainedStoreJson, retainedStoreEntry } from "./retained-store-files.js";
import { z } from "zod";

import {
  QUEUED_HANDOVER_TOPIC, matchesQueuedHandoverEvidence, queuedHandoverBindingSchema, queuedHandoverEvidenceDigest, queuedHandoverStatusSchema,
  type QueuedHandoverBinding, type QueuedHandoverRequest, type QueuedHandoverRuntime, type QueuedHandoverStatus,
} from "./queued-handover.js";
import { retainedStoreDigest } from "./retained-store-files.js";

const roleSchema = z.enum(["source", "target"]);
type Role = z.infer<typeof roleSchema>;
const maxMessageBytes = 64 * 1024;
const freshnessMs = 10_000;
const encoding = z.string().regex(/^[A-Za-z0-9_-]+$/).max(128);
const qos = z.union([z.literal(0), z.literal(1)]);
const inputQosSchema = z.strictObject({ source: qos, target: qos });
export type QueuedMqttInputQos = z.infer<typeof inputQosSchema>;
const approvalSchema = z.strictObject({
  protocol: z.literal(1),
  binding: queuedHandoverBindingSchema,
  keys: z.strictObject({ source: encoding, target: encoding }),
  // Original protocol-1 grants have no inputQos field and are durable on both ends.
  inputQos: inputQosSchema.optional(),
}).refine(value => value.keys.source !== value.keys.target &&
  Boolean(value.binding.acceptedInputLoss) === (value.inputQos?.source === 0 || value.inputQos?.target === 0));
const grantSchema = z.strictObject({
  approval: approvalSchema,
  role: roleSchema,
  privateKey: encoding,
});
const messageSchema = z.strictObject({
  protocol: z.literal(1),
  approvalDigest: z.string().regex(/^[0-9a-f]{64}$/),
  role: roleSchema,
  status: queuedHandoverStatusSchema,
  signature: encoding,
});

export type QueuedMqttHandoverApproval = z.infer<typeof approvalSchema>;
export type QueuedMqttHandoverGrant = z.infer<typeof grantSchema>;

export function readQueuedMqttHandoverGrant(file: string): QueuedMqttHandoverGrant | undefined {
  const stat = retainedStoreEntry(file);
  if (!stat) return;
  if (!stat.isFile() || stat.nlink !== 1 || (stat.mode & 0o077) !== 0 || stat.size > 8192 ||
      (process.getuid && stat.uid !== process.getuid())) throw Error("Insecure queued MQTT handover grant file");
  return grantSchema.parse(readRetainedStoreJson(file));
}

export function createQueuedMqttHandoverKeyPair() {
  const { privateKey, publicKey } = generateKeyPairSync("ed25519");
  return {
    privateKey: privateKey.export({ type: "pkcs8", format: "der" }).toString("base64url"),
    publicKey: publicKey.export({ type: "spki", format: "der" }).toString("base64url"),
  };
}

function publicKey(encoded: string) {
  const key = createPublicKey({ key: Buffer.from(encoded, "base64url"), format: "der", type: "spki" });
  if (key.asymmetricKeyType !== "ed25519") throw Error("Invalid queued MQTT handover public key");
  return key;
}

function launchId(binding: QueuedHandoverBinding, role: Role) {
  return role === "source" ? binding.sourceLaunchId : binding.targetLaunchId;
}

function queueId(binding: QueuedHandoverBinding, role: Role) {
  return role === "source" ? binding.sourceQueueIdentity : binding.targetQueueIdentity;
}

function topic(approval: QueuedMqttHandoverApproval, role: Role) {
  return `uns-infra/queued-handover-v1/${approval.binding.operationId}/${role}`;
}

function matchesApproval(approval: QueuedMqttHandoverApproval, role: Role, status: QueuedHandoverStatus) {
  return status.launchId === launchId(approval.binding, role) &&
    status.queueIdentity === queueId(approval.binding, role) &&
    status.inputBoundary === (approval.inputQos?.[role] === 0 ? "mqtt-qos0-gap-v1" : "durable-replay-v1") &&
    (!status.role || status.role === role || (role === "source" && status.phase === "target-released" &&
      status.binding?.operationId !== approval.binding.operationId)) &&
    (!status.binding || retainedStoreDigest(status.binding) === retainedStoreDigest(approval.binding) ||
      (role === "source" && status.phase === "target-released" && status.binding.operationId !== approval.binding.operationId));
}

function witness(status: QueuedHandoverStatus, phase: QueuedHandoverStatus["phase"], binding: QueuedHandoverBinding) {
  const proof = status.evidence;
  return status.phase === phase && proof?.phase === phase && matchesQueuedHandoverEvidence(binding, proof) ? proof : undefined;
}

function empty(status: QueuedHandoverStatus) {
  return status.queues.length > 0 && status.queues.every(queue => queue.quality === "exact" && queue.pending === 0 && queue.inFlight === 0);
}

function completion(binding: QueuedHandoverBinding, source?: QueuedHandoverStatus, target?: QueuedHandoverStatus) {
  if (!source || !target || source.reason || target.reason || !empty(source)) return;
  const drained = witness(source, "source-drained", binding);
  const released = witness(target, "target-released", binding);
  if (drained && released?.previousDigest === queuedHandoverEvidenceDigest(drained) &&
      released.inputBoundaryDigest === drained.inputBoundaryDigest &&
      released.closedAt === drained.closedAt && released.openedAt === drained.openedAt) return { source, target };
}

/** Call only after a Controller approves the exact launches and queue identities.
 *  Deliver the two grants individually over an authenticated management channel.
 *  Publish only the public approval and signed observations to the broker.
 */
export function createQueuedMqttHandoverApproval(binding: QueuedHandoverBinding, inputQos?: QueuedMqttInputQos) {
  const source = createQueuedMqttHandoverKeyPair();
  const target = createQueuedMqttHandoverKeyPair();
  const approval = queuedMqttPublicApproval(binding, { source: source.publicKey, target: target.publicKey }, inputQos);
  return {
    approval,
    source: queuedMqttLocalGrant(approval, "source", source.privateKey),
    target: queuedMqttLocalGrant(approval, "target", target.privateKey),
  };
}

/** The management relay carries only public keys generated by the owning nodes. */
export function queuedMqttPublicApproval(binding: QueuedHandoverBinding, keys: Record<Role, string>, inputQos?: QueuedMqttInputQos) {
  const approval = approvalSchema.parse({ protocol: 1, binding, keys, ...(inputQos === undefined ? {} : { inputQos }) });
  publicKey(approval.keys.source);
  publicKey(approval.keys.target);
  return approval;
}

/** Assemble a local grant without moving the private key between Controllers. */
export function queuedMqttLocalGrant(approval: QueuedMqttHandoverApproval, role: Role, privateKey: string) {
  const grant = grantSchema.parse({ approval, role, privateKey });
  const key = createPrivateKey({ key: Buffer.from(privateKey, "base64url"), format: "der", type: "pkcs8" });
  if (key.asymmetricKeyType !== "ed25519" ||
      createPublicKey(key).export({ type: "spki", format: "der" }).toString("base64url") !== approval.keys[role])
    throw Error("The queued MQTT handover key is not assigned to this owner");
  return grant;
}

/** A restarted observer needs only the public approval and the retained signed snapshots. */
export function observeQueuedMqttHandover(rawApproval: QueuedMqttHandoverApproval) {
  const approval = approvalSchema.parse(rawApproval);
  const keys = { source: publicKey(approval.keys.source), target: publicKey(approval.keys.target) };
  const approvalDigest = retainedStoreDigest(approval);
  return {
    topics: [topic(approval, "source"), topic(approval, "target")],
    read(messageTopic: string, payload: Buffer) {
      if (payload.length > maxMessageBytes) return;
      try {
        const { signature, ...unsigned } = messageSchema.parse(JSON.parse(payload.toString()));
        const { role, status } = unsigned;
        if (unsigned.approvalDigest !== approvalDigest || messageTopic !== topic(approval, role) ||
            !matchesApproval(approval, role, status) ||
            !verify(null, Buffer.from(retainedStoreDigest(unsigned)), keys[role], Buffer.from(signature, "base64url"))) return;
        return { role, status };
      } catch {
        return;
      }
    },
    complete(source: Buffer, target: Buffer) {
      return completion(approval.binding, this.read(this.topics[0]!, source)?.status, this.read(this.topics[1]!, target)?.status);
    },
  };
}

export type QueuedMqttHandoverPeerOptions = {
  /** An independent MQTT control connection. The application still owns its data session. */
  client: MqttClient;
  grant: QueuedMqttHandoverGrant;
  runtime: Pick<QueuedHandoverRuntime, "status" | "respond">;
  /** Permanently fence new source writes once all durable work is confirmed drained. */
  fenceDrainedSource?: () => Promise<void>;
  onError?: (error: unknown) => void;
};

/** Advance only on a fresh, authenticated observation from the approved peer.
 *  The existing runtime persists effects and makes duplicate requests idempotent.
 */
export function startQueuedMqttHandover({ client, grant: rawGrant, runtime, fenceDrainedSource, onError }: QueuedMqttHandoverPeerOptions) {
  const { approval, role, privateKey } = grantSchema.parse(rawGrant);
  const { binding } = approval;
  const peerRole = role === "source" ? "target" : "source";
  const peerTopic = topic(approval, peerRole);
  const localTopic = topic(approval, role);
  const observer = observeQueuedMqttHandover(approval);
  let key: ReturnType<typeof createPrivateKey> | undefined = createPrivateKey({ key: Buffer.from(privateKey, "base64url"), format: "der", type: "pkcs8" });
  if (createPublicKey(key).export({ type: "spki", format: "der" }).toString("base64url") !== approval.keys[role] ||
      (role === "source" && !fenceDrainedSource)) throw Error("Incomplete queued MQTT handover grant or source fence");

  const approvalDigest = retainedStoreDigest(approval);
  let peer: QueuedHandoverStatus | undefined;
  let subscribed = false;
  let closed = false;
  let busy = false;
  let sourceFenced = false;
  let terminalPayload: string | undefined;
  let connection = 0;

  // The host may provision a grant before the source becomes ready. Refuse a
  // grant for another physical launch even before subscribing to the broker.
  if (binding.expiresAt <= Date.now()) throw Error("Queued MQTT handover grant expired before enrollment");

  async function advance(local: QueuedHandoverStatus, remote: QueuedHandoverStatus) {
    if (local.reason && local.reason !== "drain-blocked") return;
    if (remote.observedAt < Date.now() - freshnessMs || remote.observedAt > Date.now() + freshnessMs) return;
    const base = { type: QUEUED_HANDOVER_TOPIC, protocol: 1, requestId: randomUUID(), launchId: local.launchId, binding } as const;
    let request: QueuedHandoverRequest | undefined;
    if (role === "source") {
      if ((local.phase === "ready" || (local.phase === "target-released" && local.binding?.operationId !== binding.operationId)) &&
          remote.phase === "held" && remote.binding?.operationId === binding.operationId && !remote.reason && empty(remote)) {
        request = { ...base, action: "freeze-source" };
      }
      const capturing = witness(remote, "target-capturing", binding);
      if (local.phase === "source-frozen" && capturing) request = { ...base, action: "drain-source", previous: capturing };
    } else {
      const frozen = witness(remote, "source-frozen", binding);
      if (local.phase === "held" && frozen) request = { ...base, action: "activate-target", previous: frozen };
      const drained = witness(remote, "source-drained", binding);
      const captured = witness(local, "target-capturing", binding);
      if (captured && drained && !remote.reason && empty(remote) &&
          drained.previousDigest === queuedHandoverEvidenceDigest(captured)) {
        request = { ...base, action: "release-target", previous: drained };
      }
    }
    if (request) await runtime.respond(request);
  }

  async function tick() {
    if (closed || busy || !subscribed) return;
    busy = true;
    try {
      if (!key) {
        if (terminalPayload) await client.publishAsync(localTopic, terminalPayload, { qos: 1, retain: true });
        return;
      }
      const local = await runtime.status();
      if (!matchesApproval(approval, role, local)) return;
      if (role === "source" && local.phase === "source-drained") {
        if (local.reason || !empty(local) || !witness(local, "source-drained", binding)) return;
        if (!sourceFenced) {
          await fenceDrainedSource!();
          sourceFenced = true;
        }
      }
      const unsigned = { protocol: 1, approvalDigest, role, status: local } as const;
      const signature = sign(null, Buffer.from(retainedStoreDigest(unsigned)), key).toString("base64url");
      if (closed || !subscribed) return;
      const payload = JSON.stringify({ ...unsigned, signature });
      await client.publishAsync(localTopic, payload, { qos: 1, retain: true });
      if (!closed && subscribed && peer) {
        const complete = role === "source" ? completion(binding, local, peer) : completion(binding, peer, local);
        if (complete) {
          terminalPayload = payload;
          key = undefined;
          return;
        }
        await advance(local, peer);
      }
    } catch (error) {
      if (!closed) onError?.(error);
    } finally {
      busy = false;
    }
  }

  const disconnect = () => {
    connection++;
    subscribed = false;
    peer = undefined;
  };
  const connect = () => {
    disconnect();
    const epoch = connection;
    void client.subscribeAsync(peerTopic, { qos: 1 }).then(grants => {
      if (closed || epoch !== connection) return;
      if (grants.length !== 1 || grants[0]?.qos !== 1) throw Error("Broker did not grant handover control QoS 1");
      subscribed = true;
      void tick();
    }).catch(error => {
      if (!closed) onError?.(error);
    });
  };
  const receive = (messageTopic: string, payload: Buffer) => {
    if (closed || terminalPayload || messageTopic !== peerTopic) return;
    const reading = observer.read(messageTopic, payload);
    if (!reading || (peer && reading.status.observedAt < peer.observedAt)) return;
    peer = reading.status;
    void tick();
  };
  client.on("connect", connect);
  client.on("close", disconnect);
  client.on("message", receive);
  if (client.connected) connect();
  const timer = setInterval(() => void tick(), 750);
  timer.unref();
  return {
    // Set only after the terminal publish was acknowledged and both proofs matched.
    get completed() { return terminalPayload !== undefined; },
    close() {
      if (closed) return;
      closed = true;
      if (subscribed && client.connected) void client.unsubscribeAsync(peerTopic).catch(error => onError?.(error));
      key = undefined;
      disconnect();
      clearInterval(timer);
      client.off("connect", connect);
      client.off("close", disconnect);
      client.off("message", receive);
    },
  };
}
