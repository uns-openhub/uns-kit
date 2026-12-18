// One real SDK process per owner. The harness delivers grants through private
// files, never through an IPC channel. All MQTT clients use the loopback broker.
import { appendFileSync, existsSync } from "node:fs";
import { setTimeout as sleep } from "node:timers/promises";

import { DurableMqttInput } from "../../packages/uns-core/dist/uns-mqtt/durable-input.js";
import UnsProxyProcess from "../../packages/uns-core/dist/uns/uns-proxy-process.js";

const [, , label, portText, topic, identity, qos, sessionId] = process.argv;
const port = Number(portText);
const host = "127.0.0.1";
const clientId = topic.replaceAll("/", "-");
const owner = new UnsProxyProcess(host, { port, processName: clientId + "-" + label });
const trace = (event) => appendFileSync("../events", [label, process.pid, event].join(" ") + "\n");
const pending = [];
let held = Boolean(process.env.UNS_QUEUED_HANDOVER_ROLE);
let fenced = false;
let durable, inlet;

function receive(value) {
  if (fenced) throw Error("Input after fence");
  appendFileSync("journal", value + "\n", { flush: true });
  pending.push(value);
  trace("accepted-" + value);
}

if (qos === "0") {
  inlet = await owner.createUnsMqttProxy(host, "input", "force", true, {
    port,
    mqttSubToTopics: [topic],
    managedInput: true,
    queuedHandoverQos0Input: true,
    subscribeThrottlingDelay: 0,
  });
  inlet.setInputHandler(async ({ message }) => receive(message));
} else {
  await owner.prepareHandover("force", true);
  durable = new DurableMqttInput({
    channel: { host, port },
    topics: [topic],
    sessionExpirySeconds: 120,
    clientId: sessionId,
    async admit(_, value) {
      receive(value.toString());
    },
    onReady() {},
    onFailure(error) {
      console.error(error.message);
      process.exitCode = 1;
    },
  });
  if (!held) await durable.open("fresh");
}

function flush() {
  if (held || fenced) throw Error("Not the writer");
  for (const id of pending.splice(0)) trace("write-" + id);
}

await owner.enableQueuedHandover({
  queueIdentity: () => identity,
  observeApplication: () => [
    { id: "journal", purpose: "Journal", unit: "parts", pending: pending.length, inFlight: 0, quality: "exact", observedAt: Date.now() },
  ],
  inputBoundary: {
    ...(inlet ? { kind: "mqtt-qos0-gap-v1" } : { acceptsMqttQosChange: true }),
    async quiesceSource(binding) {
      const result = inlet ? await inlet.closeQueuedHandoverQos0Input() : await durable.close();
      trace("closed");
      if (!binding.acceptedInputLoss) {
        while (!existsSync("resume")) await sleep(20);
      }
      return inlet ? result : binding.acceptedInputLoss ? { closedAt: Date.now() } : durable.checkpoint;
    },
    async openTarget(checkpoint, binding) {
      if (durable && !binding.acceptedInputLoss && checkpoint !== durable.checkpoint) throw Error("Session mismatch");
      const result = inlet ? await inlet.openQueuedHandoverQos0Input() : await durable.open(binding.acceptedInputLoss ? "fresh" : true);
      trace("open");
      return inlet ? result : binding.acceptedInputLoss ? { openedAt: Date.now() } : durable.checkpoint;
    },
  },
  targetCapacityAvailable: () => true,
  assertTargetEffectsHeld() {
    if (!held) throw Error("Target writes not held");
  },
  async drainApplication() {
    trace("draining");
    while (!existsSync("finish")) await sleep(20);
    flush();
    trace("confirmed");
  },
  async fenceDrainedSource() {
    if (pending.length || fenced) throw Error("Invalid source fence");
    fenced = true;
    trace("fenced");
  },
  async releaseTargetEffects() {
    held = false;
    trace("released");
    flush();
  },
});
if (!held) {
  while (!owner.isActive() || (inlet && !inlet.getInputReadiness())) await sleep(50);
  trace("ready");
}
process.once("SIGTERM", async () => {
  await durable?.close();
  await owner.shutdown();
  process.exit(0);
});
