import { createHash } from "node:crypto";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

const { FakeWorker } = vi.hoisted(() => {
  class MiniEmitter {
    private listeners = new Map<string, Array<(...args: any[]) => void>>();

    on(eventName: string, handler: (...args: any[]) => void): this {
      const handlers = this.listeners.get(eventName) ?? [];
      handlers.push(handler);
      this.listeners.set(eventName, handlers);
      return this;
    }

    emit(eventName: string, ...args: any[]): boolean {
      const handlers = this.listeners.get(eventName) ?? [];
      for (const handler of handlers) {
        handler(...args);
      }
      return handlers.length > 0;
    }

    removeAllListeners(): this {
      this.listeners.clear();
      return this;
    }
  }

  class MockWorker extends MiniEmitter {
    static instances: MockWorker[] = [];
    public readonly postedMessages: any[] = [];
    public readonly terminate = vi.fn(async () => 0);

    constructor(_filename: string, _options: unknown) {
      super();
      MockWorker.instances.push(this);
    }

    postMessage(message: any): void {
      this.postedMessages.push(message);
    }
  }

  return { FakeWorker: MockWorker };
});

vi.mock("worker_threads", () => ({
  Worker: FakeWorker,
}));

import UnsMqttProxy, { MessageMode } from "../packages/uns-core/src/uns-mqtt/uns-mqtt-proxy.js";
import logger from "../packages/uns-core/src/logger.js";
import type { IMqttAttributeMessage, IMqttPublishRequest, ITopicObject } from "../packages/uns-core/src/uns/uns-interfaces.js";

const getLastWorker = (): InstanceType<typeof FakeWorker> => {
  const worker = FakeWorker.instances.at(-1);
  if (!worker) {
    throw new Error("Expected fake worker instance to exist.");
  }
  return worker;
};

describe("UnsMqttProxy publish drain contract", () => {
  it("sends every live reading with the configured archive request", async () => {
    const archive = { mode: "onChange", heartbeatSeconds: 300 } as const;
    const proxy = new UnsMqttProxy("localhost", "meter", "output", { archive });
    const worker = getLastWorker();
    try {
      for (let i = 0; i < 2; i++) {
        const time = (["2026-01-01T00:00:00.000Z", "2026-01-01T00:00:00.500Z"] as const)[i]!;
        const publication = proxy.publishMqttMessage({
          topic: "example/site/meter/main/", asset: "", objectType: "", objectId: "",
          attributes: [{ attribute: "current", data: { time, value: 42 } }],
        });
        const sent = () => worker.postedMessages.filter(m => m.command === "enqueue");
        await vi.waitFor(() => expect(sent()).toHaveLength(i+1));
        const { id, message } = sent()[i];
        expect(JSON.parse(message).message.data).toMatchObject({ time, value: 42, archive });
        worker.emit("message", { command: "enqueueAccepted", id, status: "accepted" });
        worker.emit("message", { command: "publishResult", id, status: "success" });
        await publication;
      }
    } finally {
      await proxy.stop({ drain: false });
    }
  });

  it.each(["configured-inspection", "external-temperature"])("preserves explicit empty identity without a false inference warning for %s", async name => {
    const warn = vi.spyOn(logger, "warn").mockImplementation(() => logger);
    const proxy = new UnsMqttProxy("localhost", name, "output");
    const worker = getLastWorker();
    let metadata: ITopicObject[] = [];
    proxy.event.on("unsProxyProducedTopics", event => { metadata = event.producedTopics; });
    const publication = proxy.publishMqttMessage({
      topic: "example/site/inspection/point/", asset: "", objectType: "", objectId: "",
      attributes: [{ attribute: "value", data: { time: "2026-11-19T12:00:00.000Z", value: 42 } }],
    });
    await vi.waitFor(() => expect(worker.postedMessages.filter(message => message.command === "enqueue")).toHaveLength(1));
    const sent = worker.postedMessages.find(message => message.command === "enqueue");
    expect(sent.topic).toBe("example/site/inspection/point/value");
    worker.emit("message", { command: "enqueueAccepted", id: sent.id, status: "accepted" });
    worker.emit("message", { command: "publishResult", id: sent.id, status: "success" });
    await publication;
    expect(metadata).toContainEqual(expect.objectContaining({
      topic: "example/site/inspection/point/", asset: "", objectType: "", objectId: "", attribute: "value",
    }));
    expect(warn).not.toHaveBeenCalled();
    await proxy.stop({ drain: false });
  });

  it.each([
    { objectType: undefined, objectId: undefined },
    { objectType: null, objectId: null },
    { objectType: "explicit", objectId: undefined },
    { objectType: "", objectId: undefined },
  ])("keeps missing-identity inference and its warning for %j", async identity => {
    const warn = vi.spyOn(logger, "warn").mockImplementation(() => logger);
    const proxy = new UnsMqttProxy("localhost", "other-publisher", "output");
    const message = { topic: "example/site/sensor/main/", asset: "", ...identity };
    const resolved = (proxy as any).resolveObjectIdentity(message);
    expect(resolved).toEqual({ asset: "", objectType: identity.objectType ?? "sensor", objectId: "main" });
    expect(warn).toHaveBeenCalledTimes(1);
    expect(warn).toHaveBeenCalledWith(expect.stringContaining("objectType/objectId missing"));
    await proxy.stop({ drain: false });
  });

  it("keeps the short-topic main default visible when identity is absent", async () => {
    const warn = vi.spyOn(logger, "warn").mockImplementation(() => logger);
    const proxy = new UnsMqttProxy("localhost", "short-publisher", "output");
    expect((proxy as any).resolveObjectIdentity({ topic: "example/", asset: "" })).toEqual({
      asset: "", objectType: undefined, objectId: "main",
    });
    expect(warn).toHaveBeenCalledWith(expect.stringContaining("defaulting objectId to 'main'"));
    await proxy.stop({ drain: false });
  });

  it.each(["inspection-stream", "unrelated-sensor"])("roundtrips typed null state only after opt-in for %s", async name => {
    const options = { handoverStateContract: "explicit-clear-v1", allowNullData: true };
    const proxy = new UnsMqttProxy("localhost", name, "out", options);
    let metadata: ITopicObject[] = [];
    proxy.event.on("unsProxyProducedTopics", event => { metadata = event.producedTopics; });
    const worker = getLastWorker();
    const promise = proxy.publishMqttMessage({
      topic: "example/", asset: "", objectType: "", objectId: "",
      attributes: [{ attribute: "status", data: {
        time: "2026-11-02T12:00:00.000Z", value: null, valueType: "string",
      } }],
    });
    await vi.waitFor(() => expect(worker.postedMessages.filter(m => m.command === "enqueue")).toHaveLength(1));
    const sent = worker.postedMessages.find(m => m.command === "enqueue");
    expect(JSON.parse(sent.message).message.data).toMatchObject({ value: null, valueType: "string" });
    worker.emit("message", { command: "enqueueAccepted", id: sent.id, status: "accepted" });
    worker.emit("message", { command: "publishResult", id: sent.id, status: "success" });
    await promise;
    expect(metadata.find(entry => entry.attribute === "status")).toMatchObject({ valueType: "string" });
    const state = proxy.exportHandoverState({ batchSize: 0, referenceHash: createHash("sha256").update("[]").digest("hex") });
    expect(state.values[0]).toMatchObject({ value: null, valueType: "string" });
    const successor = new UnsMqttProxy("localhost", name, "out", options);
    successor.importHandoverState(state);
    expect(successor.exportHandoverState(state.cursor).values).toEqual(state.values);
    const ordinary = new UnsMqttProxy("localhost", name, "out", { handoverStateContract: "explicit-clear-v1" });
    expect(ordinary.getHandoverCompatibility()).not.toEqual(proxy.getHandoverCompatibility());
    expect(() => ordinary.importHandoverState(state)).toThrow("did not opt");
    for (const p of [proxy, successor, ordinary]) await p.stop({ drain: false });
  });

  it("keeps ordinary peer compatibility identical to SDK 3.0.40", async () => {
    const proxy = new UnsMqttProxy("localhost", "other-app", "out", { handoverStateContract: "same" });
    const expected = createHash("sha256").update(JSON.stringify({
      stateFormat: 3, contract: "same", host: "localhost", ssl: false,
      port: null, protocol: null, hosts: [], servers: [], subscriptions: [],
    })).digest("hex");
    expect(proxy.getHandoverCompatibility().compatibility).toBe(expected);
    await proxy.stop({ drain: false });
  });

  it("rejects a non-opted null and null arithmetic before admission", async () => {
    const message = { topic: "example/", asset: "", objectType: "", objectId: "",
      attributes: [{ attribute: "x", data: { time: "2026-11-02T12:00:00.000Z" as const,
        value: null, valueType: "number" as const } }] };
    const ordinary = new UnsMqttProxy("localhost", "generic", "out");
    await expect(ordinary.publishMqttMessage(message)).rejects.toThrow("opt into");
    expect(getLastWorker().postedMessages).toHaveLength(0);
    const opted = new UnsMqttProxy("localhost", "generic", "out", { allowNullData: true });
    await expect(opted.publishMqttMessage(message, MessageMode.Delta)).rejects.toThrow("cannot be differentiated");
    expect(getLastWorker().postedMessages).toHaveLength(0);
    await ordinary.stop({ drain: false }); await opted.stop({ drain: false });
  });
  it.each(["energy-stream", "vision-inspection"])("bounds output and waits in order without replay for %s", async name => {
    const proxy = new UnsMqttProxy("localhost", name, "out", {
      maxPendingPublishes: 1, publishBackpressure: { maxWaiting: 2 },
    });
    const worker = getLastWorker();
    const first = proxy.publishMessage("local/data", "one");
    const second = proxy.publishMessage("local/data", "two");
    const third = proxy.publishMessage("local/data", "three");
    await expect(proxy.publishMessage("local/data", "not-admitted")).rejects.toThrow("waiter limit");
    expect(worker.postedMessages.filter(m => m.command === "enqueue")).toHaveLength(1);
    let drained = false;
    const flush = proxy.flush().then(() => { drained = true; });
    for (const [index, promise, message] of [[0, first, "one"], [1, second, "two"], [2, third, "three"]] as const) {
      await vi.waitFor(() => expect(worker.postedMessages.filter(m => m.command === "enqueue")).toHaveLength(index + 1));
      const enqueue = worker.postedMessages.filter(m => m.command === "enqueue")[index];
      expect(enqueue.message).toBe(message);
      worker.emit("message", { command: "enqueueAccepted", id: enqueue.id, status: "accepted" });
      await promise;
      expect(drained).toBe(false);
      worker.emit("message", { command: "publishResult", id: enqueue.id, status: "success" });
    }
    await flush;
    expect(drained).toBe(true);
    await proxy.stop({ drain: false });
  });

  it("rejects all waiting admission when the worker fails, without certifying an empty output", async () => {
    const proxy = new UnsMqttProxy("localhost", "generic", "out", { maxPendingPublishes: 1, publishBackpressure: {} });
    const worker = getLastWorker();
    const first = proxy.publishMessage("local/data", "one");
    const waiting = proxy.publishMessage("local/data", "two");
    const assertions = [expect(first).rejects.toThrow("worker fault"), expect(waiting).rejects.toThrow("worker fault")];
    worker.emit("error", Error("worker fault"));
    await Promise.all(assertions);
    await expect(proxy.flush()).rejects.toThrow("worker fault");
    await proxy.stop({ drain: false });
  });

  it("acknowledges managed input only after async work and retains an unknown failed result", async () => {
    const proxy = new UnsMqttProxy("localhost", "generic", "in", { managedInput: true });
    const worker = getLastWorker();
    let finish!: () => void;
    proxy.setInputHandler(async event => {
      if (event.message === "fail") throw Error("unknown effect");
      await new Promise<void>(resolve => { finish = resolve; });
    });
    worker.emit("message", { command: "input", id: "a", topic: "local/source", message: "one" });
    expect(worker.postedMessages).toHaveLength(0);
    finish();
    await vi.waitFor(() => expect(worker.postedMessages).toContainEqual({ command: "inputComplete", id: "a", status: "success" }));
    worker.emit("message", { command: "input", id: "b", topic: "local/source", message: "fail" });
    await vi.waitFor(() => expect(worker.postedMessages).toContainEqual({ command: "inputComplete", id: "b", status: "error" }));
    expect(proxy.getInputReadiness()).toBe(false);
    expect(() => proxy.setInputHandler(async () => {})).toThrow("one explicitly");
    await proxy.stop({ drain: false });
  });

  it("retains a first input arriving before registration rather than losing the startup race", async () => {
    const proxy = new UnsMqttProxy("localhost", "other-service", "input", { managedInput: true });
    const worker = getLastWorker();
    worker.emit("message", { command: "input", id: "early", topic: "local/source", message: "original" });
    expect(worker.postedMessages).toHaveLength(0);
    const consume = vi.fn(async () => {});
    proxy.setInputHandler(consume);
    await vi.waitFor(() => expect(worker.postedMessages).toContainEqual({ command: "inputComplete", id: "early", status: "success" }));
    expect(consume).toHaveBeenCalledWith(expect.objectContaining({ message: "original" }));
    await proxy.stop({ drain: false });
  });
  afterEach(async () => {
    vi.restoreAllMocks();
    const workers = [...FakeWorker.instances];
    FakeWorker.instances.length = 0;
    for (const worker of workers) {
      worker.removeAllListeners();
    }
  });

  beforeEach(() => {
    FakeWorker.instances.length = 0;
  });

  it("exposes broker subscription readiness and clears it on disconnect or worker exit",async()=>{
    const proxy=new UnsMqttProxy("localhost","readiness","one"),worker=getLastWorker();
    expect(proxy.getInputReadiness()).toBe(false);expect(proxy.getConnectionReadiness()).toBe(false);
    worker.emit("message",{command:"mqttProxyStatus",event:"mqtt-connected",value:1});expect(proxy.getConnectionReadiness()).toBe(true);
    worker.emit("message",{command:"mqttProxyStatus",event:"mqtt-subscriptions-ready",value:1});expect(proxy.getInputReadiness()).toBe(true);
    worker.emit("message",{command:"mqttProxyStatus",event:"mqtt-subscriptions-ready",value:0});expect(proxy.getInputReadiness()).toBe(false);
    worker.emit("message",{command:"mqttProxyStatus",event:"mqtt-subscriptions-ready",value:1});worker.emit("exit",1);expect(proxy.getInputReadiness()).toBe(false);expect(proxy.getConnectionReadiness()).toBe(false);
    await proxy.stop({drain:false});
  });

  it("rejects late raw and structured publication after the migration admission fence", async () => {
    const proxy = new UnsMqttProxy("localhost", "inspection", "one");
    const worker = getLastWorker();
    proxy.sealPublishes();
    await expect(proxy.publishMessage("synthetic/late", "value")).rejects.toThrow("sealed");
    await expect(proxy.publishMqttMessage(null)).rejects.toThrow("sealed");
    expect(worker.postedMessages.some(message => message.command === "enqueue")).toBe(false);
    await proxy.stop({ drain: false });
  });

  it("rejects publishMessage immediately when the worker reports queue-full at enqueue time", async () => {
    const proxy = new UnsMqttProxy("localhost", "proc", "instance", {
      maxPendingPublishes: 2,
    });
    const worker = getLastWorker();

    const publishPromise = proxy.publishMessage("raw/data", "third");
    const enqueue = worker.postedMessages.at(-1);

    worker.emit("message", {
      command: "enqueueAccepted",
      id: enqueue.id,
      status: "error",
      error: "proc-instance - Publisher queue is full (2).",
    });

    await expect(publishPromise).rejects.toThrow("Publisher queue is full");
    await proxy.stop({ drain: false });
  });

  it("bounds pending publish admission before messages enter the worker channel", async () => {
    const proxy = new UnsMqttProxy("localhost", "proc", "instance", {
      maxPendingPublishes: 2,
    });
    const worker = getLastWorker();

    const first = proxy.publishMessage("raw/data", "first");
    const second = proxy.publishMessage("raw/data", "second");
    const third = proxy.publishMessage("raw/data", "third");

    await expect(third).rejects.toThrow("Publisher queue is full (2)");
    expect(worker.postedMessages.filter((message) => message.command === "enqueue")).toHaveLength(2);

    const firstRejection = expect(first).rejects.toThrow("UnsProxy has been stopped");
    const secondRejection = expect(second).rejects.toThrow("UnsProxy has been stopped");
    await proxy.stop({ drain: false });
    await Promise.all([firstRejection, secondRejection]);
  });

  it("flush waits for delayed async publish completions", async () => {
    const proxy = new UnsMqttProxy("localhost", "proc", "instance");
    const worker = getLastWorker();

    const publishPromise = proxy.publishMessage("raw/data", "payload");
    const enqueue = worker.postedMessages.at(-1);
    worker.emit("message", { command: "enqueueAccepted", id: enqueue.id, status: "accepted" });
    await publishPromise;

    const flushPromise = proxy.flush(1000);
    let settled = false;
    void flushPromise.then(() => {
      settled = true;
    });
    await Promise.resolve();
    expect(settled).toBe(false);

    worker.emit("message", { command: "publishResult", id: enqueue.id, status: "success", topic: "raw/data" });
    await expect(flushPromise).resolves.toBeUndefined();
    await proxy.stop({ drain: false });
  });

  it("stop drains accepted publishes before terminating the worker by default", async () => {
    const proxy = new UnsMqttProxy("localhost", "proc", "instance");
    const worker = getLastWorker();

    const publishPromise = proxy.publishMessage("raw/data", "payload");
    const enqueue = worker.postedMessages.at(-1);
    worker.emit("message", { command: "enqueueAccepted", id: enqueue.id, status: "accepted" });
    await publishPromise;

    const stopPromise = proxy.stop();
    await Promise.resolve();
    expect(worker.terminate).not.toHaveBeenCalled();

    worker.emit("message", { command: "publishResult", id: enqueue.id, status: "success", topic: "raw/data" });
    await expect(stopPromise).resolves.toBeUndefined();
    expect(worker.terminate).toHaveBeenCalledOnce();
  });

  it("is idempotent and terminates the worker only once", async () => {
    const proxy = new UnsMqttProxy("localhost", "proc", "instance");
    const worker = getLastWorker();

    const firstStop = proxy.stop({ drain: false });
    const secondStop = proxy.stop();

    expect(secondStop).toBe(firstStop);
    await expect(firstStop).resolves.toBeUndefined();
    await expect(proxy.stop()).resolves.toBeUndefined();
    expect(worker.terminate).toHaveBeenCalledOnce();
  });

  it("rejects new publishes as soon as stop starts", async () => {
    const proxy = new UnsMqttProxy("localhost", "proc", "instance");
    const worker = getLastWorker();
    let finishTerminate!: (exitCode: number) => void;
    worker.terminate.mockImplementationOnce(() => new Promise<number>((resolve) => {
      finishTerminate = resolve;
    }));

    const stopPromise = proxy.stop({ drain: false });
    await vi.waitFor(() => expect(worker.terminate).toHaveBeenCalledOnce());
    const enqueueCount = worker.postedMessages.length;

    await expect(proxy.publishMessage("raw/data", "too-late")).rejects.toThrow("MQTT proxy is stopping");
    expect(worker.postedMessages).toHaveLength(enqueueCount);

    finishTerminate(1);
    await expect(stopPromise).resolves.toBeUndefined();
  });

  it("does not treat the exit from intentional worker termination as a failure", async () => {
    const proxy = new UnsMqttProxy("localhost", "proc", "instance");
    const worker = getLastWorker();
    worker.terminate.mockImplementationOnce(async () => {
      worker.emit("exit", 1);
      return 1;
    });

    await expect(proxy.stop({ drain: false })).resolves.toBeUndefined();
    await expect(proxy.flush()).resolves.toBeUndefined();
  });

  it("emits async proxy error events for broker publish failure after acceptance and still drains", async () => {
    const proxy = new UnsMqttProxy("localhost", "proc", "instance");
    const worker = getLastWorker();
    const errorHandler = vi.fn();
    proxy.event.on("error", errorHandler);

    const publishPromise = proxy.publishMessage("raw/data", "payload");
    const enqueue = worker.postedMessages.at(-1);
    worker.emit("message", { command: "enqueueAccepted", id: enqueue.id, status: "accepted" });
    await publishPromise;

    const flushPromise = proxy.flush(1000);
    worker.emit("message", {
      command: "publishResult",
      id: enqueue.id,
      status: "error",
      topic: "raw/data",
      error: "broker rejected publish",
    });

    await expect(flushPromise).resolves.toBeUndefined();
    expect(errorHandler).toHaveBeenCalledWith({ code: 0, message: "broker rejected publish" });
    await proxy.stop({ drain: false });
  });

  it("does not hang flush when the worker exits while publishes are still pending", async () => {
    const proxy = new UnsMqttProxy("localhost", "proc", "instance");
    const worker = getLastWorker();

    const publishPromise = proxy.publishMessage("raw/data", "payload");
    const enqueue = worker.postedMessages.at(-1);
    worker.emit("message", { command: "enqueueAccepted", id: enqueue.id, status: "accepted" });
    await publishPromise;

    const flushPromise = proxy.flush(1000);
    worker.emit("exit", 1);

    await expect(flushPromise).rejects.toThrow("MQTT worker exited unexpectedly with code 1");
    await proxy.stop({ drain: false }).catch(() => undefined);
  });

  it("propagates handover drain failures instead of leaving the handover pending", async () => {
    const proxy = new UnsMqttProxy("localhost", "proc", "instance");
    vi.spyOn(proxy, "setSubscriberPassive").mockResolvedValue({
      command: "handover_subscriber",
      batchSize: 0,
      referenceHash: "",
      instanceName: "instance",
    });
    vi.spyOn(proxy, "flush").mockRejectedValue(new Error("handover drain failed"));

    await expect(proxy.setSubscriberPassiveAndDrainQueue()).rejects.toThrow("handover drain failed");
    await proxy.stop({ drain: false });
  });
});

describe("generated numeric delta semantics", () => {
  beforeEach(() => { FakeWorker.instances.length = 0; });

  const setup = (host = "localhost", contract = "counter-v1") => {
    const proxy = new UnsMqttProxy(host, "delta-test", "output", {handoverStateContract: contract});
    const worker = getLastWorker();
    const originalPost = worker.postMessage.bind(worker);
    worker.postMessage = message => {
      originalPost(message);
      if (message.command === "enqueue") queueMicrotask(() => {
        worker.emit("message", { command: "enqueueAccepted", id: message.id, status: "accepted" });
        worker.emit("message", { command: "publishResult", id: message.id, status: "success" });
      });
    };
    let metadata: ITopicObject[] = [];
    proxy.event.on("unsProxyProducedTopics", event => { metadata = event.producedTopics; });
    return {
      proxy,
      metadata: () => metadata,
      packets: () => worker.postedMessages.filter(m => m.command === "enqueue").map(m => ({ topic: m.topic, packet: JSON.parse(m.message) })),
    };
  };

  const reading = (value: number | string, seconds = 0): IMqttPublishRequest & { attributes: IMqttAttributeMessage[] } => ({
    topic: "plant/site/", asset: "meter", objectType: "energy-meter", objectId: "main",
    attributes: [{
      attribute: "energy-total", attributeNeedsPersistence: true,
      valueType: typeof value === "number" ? "number" : "string",
      presentationKind: "counter", defaultAggregation: "last", counterResetPolicy: "new-value",
      validityMode: "interval", expectedIntervalMs: 60000,
      data: { time: new Date(Date.UTC(2026, 9, 13, 0, 0, seconds)).toISOString(), value, uom: "kWh", dataGroup: "meters" },
    }],
  });

  it.each([MessageMode.Both, MessageMode.Delta])("separates delta metadata and preserves calculated values in %s mode", async mode => {
    const test = setup();
    try {
      await test.proxy.publishMqttMessage(reading(100), mode);
      await test.proxy.publishMqttMessage(reading(117, 5), mode);
      const delta = test.metadata().find(m => m.attribute === "energy-total-delta");
      expect(delta).toMatchObject({ presentationKind: "delta", defaultAggregation: "sum", valueType: "number", attributeNeedsPersistence: true, validityMode: "interval", expectedIntervalMs: 60000, dataGroup: "meters" });
      expect(delta).not.toHaveProperty("counterResetPolicy");
      const packets = test.packets();
      const values = packets.filter(p => p.topic.endsWith("-delta")).map(p => p.packet.message.data.value);
      expect(values).toEqual([17]);
      const packet = packets.find(p => p.topic.endsWith("-delta"))!.packet;
      expect(packet.message.data).toMatchObject({ time: "2026-10-13T00:00:05.000Z", value: 17, uom: "kWh", dataGroup: "meters" });
      expect(packet.interval).toBe(5000);
      if (mode === MessageMode.Both) {
        expect(test.metadata().find(m => m.attribute === "energy-total")).toMatchObject({ presentationKind: "counter", defaultAggregation: "last", counterResetPolicy: "new-value" });
        expect(packets.filter(p => !p.topic.endsWith("-delta")).map(p => p.packet.message.data.value)).toEqual([100, 117]);
      } else {
        expect(test.metadata()).toHaveLength(1);
      }
    } finally { await test.proxy.stop({ drain: false }); }
  });

  it("advertises a different state format before an old required-unit reader freezes input", async () => {
    const current = setup();
    try {
      const old = createHash("sha256").update(JSON.stringify({contract:"counter-v1",host:"localhost",ssl:false,port:null,protocol:null,hosts:[],servers:[],subscriptions:[]})).digest("hex");
      expect(current.proxy.getHandoverCompatibility().compatibility).not.toBe(old);
    } finally { await current.proxy.stop({drain:false}); }
  });

  it.each(["source clock", 0, -12.5])("roundtrips data without a unit (%s) without inventing one", async value => {
    const source = setup(), target = setup();
    try {
      const packet = reading(value);
      delete packet.attributes[0]!.data!.uom;
      packet.attributes[0]!.presentationKind = typeof value === "string" ? "text" : "chart";
      await source.proxy.publishMqttMessage(packet, MessageMode.Raw);
      const snapshot = source.proxy.exportHandoverState({batchSize:0,referenceHash:"a".repeat(64)});
      const wire = JSON.parse(JSON.stringify(snapshot));
      expect(wire.values[0]).not.toHaveProperty("uom");
      target.proxy.importHandoverState(wire);
      expect(target.proxy.exportHandoverState(snapshot.cursor).values[0].uom).toBeUndefined();
      const next = reading(value, 5); delete next.attributes[0]!.data!.uom;
      await target.proxy.publishMqttMessage(next, MessageMode.Raw);
      expect(target.packets()[0].packet.message.data).not.toHaveProperty("uom");
      expect(target.packets()[0].packet.interval).toBe(5000);
      expect(target.packets()[0].packet.sequenceId).toBe(source.packets()[0].packet.sequenceId + 1);
    } finally { await source.proxy.stop({drain:false}); await target.proxy.stop({drain:false}); }
  });

  it("imports unchanged paths but starts new paths and changed units with a fresh baseline", async () => {
    const source = setup(), target = setup();
    try {
      await source.proxy.publishMqttMessage(reading(100), MessageMode.Both);
      const snapshot = source.proxy.exportHandoverState({batchSize: 0, referenceHash: "a".repeat(64)});
      target.proxy.importHandoverState(snapshot);
      await target.proxy.publishMqttMessage(reading(117, 5), MessageMode.Both);
      const added = reading(200, 6); added.attributes[0]!.attribute = "added-counter";
      await target.proxy.publishMqttMessage(added, MessageMode.Both);
      const unitChange = reading(118000, 7); unitChange.attributes[0]!.data!.uom = "Wh";
      await target.proxy.publishMqttMessage(unitChange, MessageMode.Both);
      const next = reading(119000, 8); next.attributes[0]!.data!.uom = "Wh";
      await target.proxy.publishMqttMessage(next, MessageMode.Both);
      expect(target.packets().filter(p => p.topic.endsWith("-delta")).map(p => [p.packet.message.data.value, p.packet.message.data.uom])).toEqual([[17, "kWh"], [1000, "Wh"]]);
      expect(target.packets().filter(p => !p.topic.endsWith("-delta"))).toHaveLength(4);
    } finally { await source.proxy.stop({drain:false}); await target.proxy.stop({drain:false}); }
  });

  it.each(["destination", "semantics"])("rejects transferred baselines after changed %s", async kind => {
    const source = setup(), target = setup(kind === "destination" ? "other-broker" : "localhost", kind === "semantics" ? "counter-v2" : "counter-v1");
    try {
      await source.proxy.publishMqttMessage(reading(100), MessageMode.Both);
      expect(() => target.proxy.importHandoverState(source.proxy.exportHandoverState({batchSize:0,referenceHash:"a".repeat(64)}))).toThrow(/compatibility/);
      expect(target.packets()).toHaveLength(0);
    } finally { await source.proxy.stop({drain:false}); await target.proxy.stop({drain:false}); }
  });

  it("preserves zero increments, legacy zero-reading suppression and resets", async () => {
    const test = setup();
    try {
      for (const [i, value] of [100, 100, 0, 7, 3].entries()) {
        await test.proxy.publishMqttMessage(reading(value, i * 5), MessageMode.Both);
      }
      expect(test.packets().filter(p => p.topic.endsWith("-delta")).map(p => p.packet.message.data.value)).toEqual([0, 7, 3]);
      expect(test.packets().filter(p => !p.topic.endsWith("-delta")).map(p => p.packet.message.data.value)).toEqual([100, 100, 0, 7, 3]);
    } finally { await test.proxy.stop({ drain: false }); }
  });

  it("does not change a raw interval publication or invent a delta path", async () => {
    const test = setup();
    try {
      const interval = reading(13);
      interval.attributes[0]!.presentationKind = "chart";
      interval.attributes[0]!.defaultAggregation = "sum";
      await test.proxy.publishMqttMessage(interval, MessageMode.Raw);
      expect(test.metadata()).toHaveLength(1);
      expect(test.metadata()[0]).toMatchObject({ presentationKind: "chart", defaultAggregation: "sum" });
      expect(test.packets()[0]!.packet.message.data.value).toBe(13);
    } finally { await test.proxy.stop({ drain: false }); }
  });

  it("does not impose sum/delta presentation on non-numeric data", async () => {
    const test = setup();
    try {
      await test.proxy.publishMqttMessage(reading("ready"), MessageMode.Both);
      expect(test.metadata().find(m => m.attribute === "energy-total-delta")).toMatchObject({ valueType: "string", presentationKind: "counter", defaultAggregation: "last" });
    } finally { await test.proxy.stop({ drain: false }); }
  });
});


describe("UnsMqttProxy opt-in output queue controls", () => {
  beforeEach(() => { FakeWorker.instances.length = 0; });
  afterEach(() => { for (const w of FakeWorker.instances) w.removeAllListeners(); FakeWorker.instances.length = 0; });
  const proxyWithQueue = () => new UnsMqttProxy("localhost", "camera-service", "output", {
    publishQueue: { mode: "durable", directory: "/private/tmp/queue-controls", maxRecords: 2, maxBytes: 1024 },
  });
  it("flush asks the worker to drain recovered work even with no new local admissions", async () => {
    const proxy = proxyWithQueue(), worker = getLastWorker();
    const flushed = proxy.flush(1000), request = worker.postedMessages.at(-1);
    expect(request.command).toBe("flushPublishes");
    worker.emit("message", { command: "publishQueueReply", id: request.id, status: "success" });
    await flushed;
  });
  it("does not claim recovered records drained when the worker reports a retained backlog", async () => {
    const proxy = proxyWithQueue(), worker = getLastWorker();
    const flushed = proxy.flush(1000), request = worker.postedMessages.at(-1);
    worker.emit("message", { command: "publishQueueReply", id: request.id, status: "error", error: "pending work retained" });
    await expect(flushed).rejects.toThrow("retained");
  });
  it("preserves its worker when a close cannot persist buffered work, and permits retry", async () => {
    const proxy = proxyWithQueue(), worker = getLastWorker();
    const first = proxy.stop({ drain: false, timeoutMs: 1000 });
    await vi.waitFor(() => expect(worker.postedMessages.at(-1)?.command).toBe("closePublisher"));
    worker.emit("message", { command: "publishQueueReply", id: worker.postedMessages.at(-1).id, status: "error", error: "disk full; worker retained" });
    await expect(first).rejects.toThrow("worker retained"); expect(worker.terminate).not.toHaveBeenCalled();
    const second = proxy.stop({ drain: false, timeoutMs: 1000 });
    await vi.waitFor(() => expect(worker.postedMessages.filter(m => m.command === "closePublisher")).toHaveLength(2));
    worker.emit("message", { command: "publishQueueReply", id: worker.postedMessages.at(-1).id, status: "success" });
    await second; expect(worker.terminate).toHaveBeenCalledOnce();
  });
  it("bounds pre-worker admission when no legacy maxPendingPublishes was selected", async () => {
    const proxy = proxyWithQueue(), worker = getLastWorker();
    const one = proxy.publishMessage("a", "1"), two = proxy.publishMessage("a", "2");
    const rejectedOne = expect(one).rejects.toThrow(), rejectedTwo = expect(two).rejects.toThrow();
    await expect(proxy.publishMessage("a", "3")).rejects.toThrow("full");
    worker.emit("error", new Error("test worker exited")); await Promise.all([rejectedOne,rejectedTwo]);
  });
  it("reports only cached operator-safe output queue metadata", () => {
    const proxy = proxyWithQueue(), worker = getLastWorker(); expect(proxy.getPublishQueueStatus()).toBeUndefined();
    const status = { mode: "durable", state: "pending", pendingRecords: 2, pendingBytes: 30, memoryRecords: 0,
      diskRecords: 2, inFlight: false, retries: 0, delivered: 0, lastError: null };
    worker.emit("message", { command: "publishQueueStatus", status }); expect(proxy.getPublishQueueStatus()).toEqual(status);
  });
});
