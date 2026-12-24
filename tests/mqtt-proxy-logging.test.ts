import { EventEmitter } from "node:events";
import { beforeEach, describe, expect, it, vi } from "vitest";

import MqttProxy, { formatMqttError } from "../packages/uns-core/src/uns-mqtt/mqtt-proxy.ts";

// Resolve from the core package: pnpm does not expose its MQTT dependency at
// the repository root, so a root-level mock would miss the runtime import.
const { loggerMock, connectMock, mqttModulePath } = await vi.hoisted(async () => {
  const { createRequire } = await import("node:module");
  const coreRequire = createRequire(new URL("../packages/uns-core/package.json", import.meta.url));
  return {
    loggerMock: {
      debug: vi.fn(),
      info: vi.fn(),
      warn: vi.fn(),
      error: vi.fn(),
    },
    connectMock: vi.fn(),
    mqttModulePath: coreRequire.resolve("mqtt"),
  };
});

vi.mock("../packages/uns-core/src/logger.js", () => ({
  default: loggerMock,
}));

vi.mock(mqttModulePath, () => ({
  default: {
    connect: connectMock,
  },
  connect: connectMock,
}));

class FakeMqttClient extends EventEmitter {
  public connected = false;
  public stream = { setMaxListeners: vi.fn() };
  public subscribe = vi.fn();
  public publish = vi.fn((_topic: string, _message: string | Buffer, _options: unknown, callback?: (error?: Error | null) => void) => callback?.());
  public end = vi.fn((_force?: boolean, callback?: () => void) => callback?.());
}

const getMessages = (mockFn: { mock: { calls: unknown[][] } }): string[] => mockFn.mock.calls.map(([message]) => String(message));

describe("MqttProxy logging", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    connectMock.mockReset();
  });

  it("formats aggregate MQTT startup errors with useful connection details", () => {
    const connectionError = Object.assign(new Error(""), {
      code: "ECONNREFUSED",
      address: "127.0.0.1",
      port: 1883,
    });
    const aggregateError = new AggregateError([connectionError], "");
    const errorInfo = formatMqttError(aggregateError);

    expect(errorInfo.code).toBe("ECONNREFUSED");
    expect(errorInfo.message).toContain("ECONNREFUSED");
    expect(errorInfo.message).toContain("127.0.0.1:1883");
    expect(errorInfo.message).not.toBe("Unknown MQTT error");
  });

  it("does not log disconnect lifecycle messages when stop runs before any connection was established", () => {
    const proxy = new MqttProxy("127.0.0.1", "controller-cluster", { statusTopic: "" });
    const client = new FakeMqttClient();
    (proxy as any).mqttClient = client;

    proxy.stop();

    const debugMessages = getMessages(loggerMock.debug);
    expect(debugMessages.some((message) => message.includes("Disconnecting from MQTT broker"))).toBe(false);
    expect(debugMessages.some((message) => message.includes("Disconnected from MQTT broker"))).toBe(false);
  });

  it("keeps retry cleanup quiet even after a previous successful connection", () => {
    const proxy = new MqttProxy("127.0.0.1", "controller-cluster", { statusTopic: "" });
    const client = new FakeMqttClient();
    (proxy as any).mqttClient = client;
    (proxy as any).hasEstablishedConnection = true;

    proxy.stop({ reason: "retry" });

    const debugMessages = getMessages(loggerMock.debug);
    expect(debugMessages.some((message) => message.includes("Disconnecting from MQTT broker"))).toBe(false);
    expect(debugMessages.some((message) => message.includes("Disconnected from MQTT broker"))).toBe(false);
  });

  it("still exposes disconnect lifecycle logs for real connected-session shutdowns", () => {
    const proxy = new MqttProxy("127.0.0.1", "controller-cluster", { statusTopic: "" });
    const client = new FakeMqttClient();
    (proxy as any).mqttClient = client;
    (proxy as any).hasEstablishedConnection = true;

    proxy.stop({ reason: "shutdown" });

    const debugMessages = getMessages(loggerMock.debug);
    expect(debugMessages).toContain("controller-cluster - Disconnecting from MQTT broker...");
    expect(debugMessages).toContain("controller-cluster - Disconnected from MQTT broker.");
  });

  it("resolves stop only after the MQTT client finishes disconnecting", async () => {
    const proxy = new MqttProxy("127.0.0.1", "controller-cluster", { statusTopic: "" });
    const client = new FakeMqttClient();
    let finishDisconnect!: () => void;
    client.end.mockImplementation((_force?: boolean, callback?: () => void) => {
      finishDisconnect = () => callback?.();
      return client as any;
    });
    (proxy as any).mqttClient = client;

    const stopPromise = proxy.stop({ reason: "shutdown" });
    let stopped = false;
    void stopPromise.then(() => {
      stopped = true;
    });
    await Promise.resolve();
    expect(stopped).toBe(false);

    finishDisconnect();
    await expect(stopPromise).resolves.toBeUndefined();
  });

  it("restores isConnected on reconnect without duplicating subscribe or interval setup", async () => {
    const client = new FakeMqttClient();
    connectMock.mockReturnValue(client);
    let proxy: MqttProxy | undefined;

    try {
      proxy = new MqttProxy("127.0.0.1", "controller-cluster", {
        statusTopic: "uns-infra/test/controller/",
        mqttSubToTopics: ["sensors/#"],
      });

      const startPromise = proxy.start();
      client.emit("connect");
      await startPromise;

      expect(proxy.isConnected).toBe(true);
      const statusInterval = (proxy as any).statusUpdateInterval;
      const statsInterval = (proxy as any).transformationStatsInterval;
      const subscribeLogs = loggerMock.debug.mock.calls
        .map(([message]) => String(message))
        .filter((message) => message.includes("Subscribed to 1 topics."));
      expect(subscribeLogs).toHaveLength(1);

      proxy.isConnected = false;
      expect(proxy.isConnected).toBe(false);

      client.emit("connect");
      expect(proxy.isConnected).toBe(true);
      expect((proxy as any).statusUpdateInterval).toBe(statusInterval);
      expect((proxy as any).transformationStatsInterval).toBe(statsInterval);
      expect(
        loggerMock.debug.mock.calls.map(([message]) => String(message)).filter((message) => message.includes("Subscribed to 1 topics.")),
      ).toHaveLength(1);
    } finally {
      await proxy?.stop({ reason: "shutdown" });
    }
  });
});

describe("formatMqttError", () => {
  it("falls back to a stable message instead of returning a blank string", () => {
    expect(formatMqttError(new Error("")).message).toBe("Error");
    expect(formatMqttError(undefined).message).toBe("Unknown MQTT error");
  });
});

it("forwards broker ACK readiness, heartbeat and disconnect through the existing event", async () => {
  vi.useFakeTimers();
  const client = new FakeMqttClient();connectMock.mockReturnValue(client);
  const proxy = new MqttProxy("127.0.0.1", "input", {statusTopic:"test/",mqttSubToTopics:["a/#"]});
  const statuses:number[]=[];proxy.event.on("mqttProxyStatus",event=>{if(event.event==="mqtt-subscriptions-ready")statuses.push(event.value)});
  const started=proxy.start();client.connected=true;client.emit("connect");await started;
  client.emit("packetsend",{cmd:"subscribe",messageId:1,subscriptions:[{topic:"a/#"}]});
  expect(statuses.at(-1)).toBe(0);
  client.emit("packetreceive",{cmd:"suback",messageId:1,granted:[0]});expect(statuses.at(-1)).toBe(1);
  const count=statuses.length;await vi.advanceTimersByTimeAsync(10000);expect(statuses.length).toBeGreaterThan(count);expect(statuses.at(-1)).toBe(1);
  client.emit("close");expect(statuses.at(-1)).toBe(0);await proxy.stop();vi.useRealTimers();
});

it("ignores late events from a stopped connection after a successful retry", async () => {
  const first = new FakeMqttClient();
  const second = new FakeMqttClient();
  connectMock.mockReset().mockReturnValueOnce(first).mockReturnValueOnce(second);
  const proxy = new MqttProxy("127.0.0.1", "retry", { statusTopic: "test/" });
  const errors = vi.fn();
  const input = vi.fn();
  proxy.event.on("error", errors);
  proxy.event.on("input", input);
  void proxy.start().catch(() => {});
  await proxy.stop({ reason: "retry", force: true });
  const started = proxy.start();
  second.connected = true;
  second.emit("connect");
  await started;
  try {
    first.emit("error", new Error("connack timeout"));
    first.emit("message", "old", Buffer.from("stale"), {});
    for (const event of ["connect", "offline", "disconnect", "close", "end"]) first.emit(event, {});
    expect(proxy.isConnected).toBe(true);
    expect(errors).not.toHaveBeenCalled();
    expect(input).not.toHaveBeenCalled();
    second.emit("close");
    expect(proxy.isConnected).toBe(false);
    second.emit("connect");
    expect(proxy.isConnected).toBe(true);
  } finally {
    await proxy.stop();
  }
});

it("reports TCP and CONNACK times separately when aborting a stalled connection", async () => {
  const client = new FakeMqttClient();
  const stream = Object.assign(new EventEmitter(), client.stream);
  client.stream = stream;
  connectMock.mockReset().mockReturnValueOnce(client);
  const proxy = new MqttProxy("127.0.0.1", "timing", { statusTopic: "test/" });
  void proxy.start().catch(() => {});
  stream.emit("connect");
  await proxy.stop({ reason: "retry", force: true });
  expect(loggerMock.warn).toHaveBeenCalledWith(expect.stringMatching(/before CONNACK elapsedMs=\d+ tcpMs=\d+ connackWaitMs=\d+/));
});
