import { generateKeyPairSync, randomUUID } from "node:crypto";
import { once } from "node:events";
import { createRequire } from "node:module";
import { describe, expect, it, vi } from "vitest";

import { configuredServiceAccessDigest, deriveConfiguredUnsAccess, parseConfiguredServiceAccessDeclaration } from "../packages/uns-core/src/runtime/configured-service-access.js";
import { VirtualProvider } from "../packages/uns-api/src/virtual-provider.js";
import {
  VIRTUAL_JWT_AUDIENCE,
  VIRTUAL_JWT_TYPE,
  VIRTUAL_READ_PATH,
  bindVirtualAttributes,
  parseVirtualAnnouncement,
  virtualDigest,
} from "../packages/uns-core/src/runtime/virtual-attributes.js";
import { executeVirtualRead, validateVirtualQuery, validateVirtualResult, virtualRequest } from "../packages/uns-core/src/runtime/virtual-read.js";
import { UnsEventEmitter } from "../packages/uns-core/src/uns/uns-event-emitter.js";

const deployment = { controllerName: "worker-a", rttNode: "forecast", version: "1.0.0", instanceId: "instance-b", launchId: randomUUID() };
const reads = { latest: true, range: true, aggregates: ["avg", "min", "max", "last", "sum"] };
const limits = { maxRangeMs: 86400000, maxRows: 50, maxBytes: 65536, timeoutMs: 100 };
const fields = { description: "Forecast in quarter hours", reads, limits };
const table = {
  ...fields,
  id: "predict",
  shape: "Table",
  columns: {
    plannedPower: { type: "double", uom: "kW", description: "Power" },
    isStoppage: { type: "boolean", description: "Planned stop" },
  },
};
const data = { ...fields, id: "temperature", shape: "Data", valueType: "number", uom: "°C" };
const manifest = { protocol: 1, operations: [data, table] };
const attributes = [
  { id: "temp", topic: "demo/line/temperature", operationId: data.id },
  { id: "plan", topic: "demo/line/forecast", operationId: table.id },
];
const configuration = { protocol: 1, attributes };
it("preserves optional native intervals for Data and Table without changing legacy definitions", () => {
  const bind = (expectedIntervalMs: number) => bindVirtualAttributes("test", {
    ...manifest, operations: manifest.operations.map(op => ({ ...op, expectedIntervalMs })),
  }, configuration);
  expect(bind(900_000).map(d => d.operation.expectedIntervalMs)).toEqual([900_000, 900_000]);
  for (const op of bindVirtualAttributes("test", manifest, configuration))
    expect(op.operation).not.toHaveProperty("expectedIntervalMs");
  for (const invalid of [-1, 0, 0.5, 2_147_483_648]) expect(() => bind(invalid)).toThrow();
});
it("reviews a virtual-only workload without any background UNS read or Catalog grant", () => {
  const access = { protocol: 2, requirements: [], virtualAttributes: manifest };
  const declared = parseConfiguredServiceAccessDeclaration(access);
  expect(deriveConfiguredUnsAccess(declared, { virtualAttributes: configuration }).policy).toEqual({ scopes: [], accessRules: [] });
  expect(bindVirtualAttributes(deployment.rttNode, declared.virtualAttributes, configuration)).toHaveLength(2);
  expect(configuredServiceAccessDigest(access)).not.toBe(
    configuredServiceAccessDigest({ ...access, virtualAttributes: { protocol: 1, operations: [data] } }),
  );
  expect(() => parseConfiguredServiceAccessDeclaration({ protocol: 2, requirements: [] })).toThrow("service_access_capability_required");
  expect(() => parseConfiguredServiceAccessDeclaration({ ...access, virtualAttributes: { protocol: 1, operations: [] } })).toThrow();
  expect(() => parseConfiguredServiceAccessDeclaration({ ...access, virtualAttributes: { ...manifest, endpoint: "external" } })).toThrow();
});
const [temp, plan] = bindVirtualAttributes(deployment.rttNode, manifest, configuration);
const t = (n: number) => new Date(Date.UTC(2026, 11, 15, 8, n)).toISOString();
const raw = { mode: "range", from: t(0), to: t(60), limit: 8 };
const sample = { mode: "sample", from: t(0), to: t(59), aggregate: "avg", maxPoints: 2, bucketMs: 1800000, envelope: true };
const points = [0, 5, null, 2].map((value, i) => ({ time: t(i * 15), value, uom: "°C", ...(value === null ? { valueType: "number" } : {}) }));
const rows = points.map(({ time, value }, i) => ({
  time,
  columns: { plannedPower: { type: "double", value, uom: "kW" }, isStoppage: { type: "boolean", value: i === 2 } },
}));
const answer = (rows: any[]) => ({ complete: true, rows });

describe("virtual attributes v1", () => {
  it("binds a closed definition with no runtime code, routing or example payload", () => {
    for (const entry of [
      { ...data, url: "https://upstream" },
      { ...data, sql: "select" },
      { ...table, expression: "fn()" },
      { ...table, example: { value: 1 } },
      { ...table, columns: {} },
      { ...data, reads: { ...reads, range: false } },
    ])
      expect(() => bindVirtualAttributes("test", { ...manifest, operations: [entry, table] }, configuration)).toThrow();
    for (const topic of ["uns-infra/status/temp", "a/+/b", "a/b/#", "a//c", "/a/b", "a/b/..", "https://host/name"])
      expect(() => bindVirtualAttributes("test", manifest, { protocol: 1, attributes: [{ ...attributes[0], topic }] })).toThrow();
    expect(() => bindVirtualAttributes("test", manifest, { ...configuration, protocol: 2 })).toThrow();
    expect(() => bindVirtualAttributes("test", manifest, { ...configuration, attributes: [attributes[0], attributes[0]] })).toThrow();
  });
  it("preserves zero, false, typed null and an empty window", () => {
    expect(validateVirtualResult(plan!, raw, answer(rows)).rows).toEqual(rows);
    expect(validateVirtualResult(temp!, raw, answer(points)).rows).toEqual(points);
    expect(validateVirtualResult(temp!, raw, answer([])).rows).toEqual([]);
  });
  it("normalizes offsets, keeps source time and isolates adjacent windows", () => {
    const a = { ...raw, from: "2026-12-15T09:00:00+01:00", to: t(15), toExclusive: true };
    expect(validateVirtualQuery(temp!, a)).toEqual({ ...a, from: t(0) });
    expect(() => validateVirtualResult(temp!, a, answer(points.slice(0, 2)))).toThrow();
    expect(validateVirtualResult(temp!, { ...raw, from: t(15) }, answer(points.slice(1))).rows).toHaveLength(3);
  });
  it("excludes future values from latest but supports plotting future rows", () => {
    const latest = { mode: "latest", at: t(10) };
    expect(() => validateVirtualResult(plan!, latest, answer([rows[1]]))).toThrow();
    expect(validateVirtualResult(plan!, latest, answer([rows[0]])).rows).toHaveLength(1);
    expect(validateVirtualResult(plan!, { ...raw, from: t(15) }, answer(rows.slice(1))).rows).toHaveLength(3);
  });
  it("bounds and validates the whole response before returning any result", () => {
    for (const r of [
      [points[3], points[0]],
      [points[0], points[0]],
      [{ ...points[0], time: t(-1) }],
      [{ ...points[0], value: NaN }],
      [{ ...points[0], value: null }],
      [{ ...points[0], uom: "kg" }],
      [{ ...points[0], more: "data" }],
    ])
      expect(() => validateVirtualResult(temp!, raw, answer(r))).toThrow();
    for (const columns of [
      {},
      { ...rows[0].columns, extra: {} },
      { ...rows[0].columns, plannedPower: { type: "double", value: "1", uom: "kW" } },
      { ...rows[0].columns, isStoppage: { type: "boolean", value: 0 } },
      { ...rows[0].columns, plannedPower: { type: "int", value: 0, uom: "kW" } },
    ])
      expect(() => validateVirtualResult(plan!, raw, answer([{ time: t(0), columns }]))).toThrow();
    expect(() => validateVirtualResult(temp!, raw, { complete: false, rows: points })).toThrow(/incomplete/);
    expect(() => validateVirtualResult(temp!, { ...raw, limit: 2 }, answer(points))).toThrow(/row_limit/);
    const small = structuredClone(temp!);
    small.operation.limits.maxBytes = 128;
    expect(() => validateVirtualResult(small, raw, answer(points))).toThrow(/byte_limit/);
  });
  it.each([
    ["avg", 2.5],
    ["min", 0],
    ["max", 5],
    ["sum", 5],
    ["last", 5],
  ])("samples Data and a numeric Table field using %s", async (aggregate, value) => {
    for (const d of [temp!, plan!]) {
      const scalar = d.operation.shape === "Data";
      const result = await executeVirtualRead(d, { ...sample, aggregate, ...(scalar ? {} : { column: "plannedPower" }) }, () =>
        answer(scalar ? points : rows),
      );
      const uom = scalar ? "°C" : "kW";
      expect(result.rows).toEqual([
        { time: t(0), uom, value, min: 0, max: 5 },
        { time: t(30), uom, value: 2, min: 2, max: 2 },
      ]);
    }
  });
  it("distinguishes a null bucket from a missing bucket and rejects malformed envelopes", async () => {
    const reply = await executeVirtualRead(temp!, sample, () => answer([points[2]]));
    expect(reply.rows).toEqual([{ time: t(30), uom: "°C", value: null, min: null, max: null }]);
    for (const change of [{ time: t(1) }, { max: 0 }, { value: 1 }, { min: 0, max: -1 }]) {
      expect(() => validateVirtualResult(temp!, sample, answer([{ ...reply.rows[0], ...change }]))).toThrow();
    }
  });
  it("normalizes a point budget into a bounded UTC resolution and checks envelopes", async () => {
    const { bucketMs, ...byCount } = sample;
    const result = await executeVirtualRead(temp!, { ...byCount, to: "2026-12-15T08:59:59.999Z" }, () => answer(points));
    expect(result.rows.map((row) => row.time)).toEqual([t(0), t(30)]);
    expect(() => validateVirtualQuery(temp!, { ...byCount, maxPoints: undefined })).toThrow();
    expect(() => validateVirtualQuery(temp!, { ...byCount, from: "1969-12-31T23:59:59Z", to: "1970-01-01T00:00:00Z", maxPoints: 1 })).toThrow();
    expect(() => validateVirtualResult(temp!, sample, answer([{ ...result.rows[0], value: 2000 }]))).toThrow();
  });
  it("rejects unsupported reads before dispatch", async () => {
    const handler = vi.fn();
    const latest = structuredClone(temp!);
    latest.operation.reads = { latest: true, range: false, aggregates: [] };
    await expect(executeVirtualRead(latest, raw, handler)).rejects.toThrow(/unsupported/);
    for (const q of [
      { ...sample, maxPoints: 1 },
      { ...sample, column: "isStoppage" },
      { ...raw, limit: 51 },
      { ...raw, to: t(2000) },
      { ...sample, aggregate: "count" },
      { ...raw, sql: "select" },
      { ...sample, bucketMs: 0 },
      { ...sample, bucketMs: 1.5 },
    ]) {
      await expect(executeVirtualRead(temp!, q, handler)).rejects.toThrow();
    }
    await expect(executeVirtualRead(plan!, { ...sample, column: "isStoppage" }, handler)).rejects.toThrow();
    expect(handler).not.toHaveBeenCalled();
  });
  it("cancels work on disconnect and on deadline", async () => {
    const c = new AbortController();
    const work = executeVirtualRead(temp!, raw, () => new Promise(() => {}), c.signal);
    c.abort();
    await expect(work).rejects.toMatchObject({ status: 499 });
    await expect(executeVirtualRead(temp!, raw, () => new Promise(() => {}))).rejects.toMatchObject({ status: 504 });
  });
});

it("uses the current attested launch and exact one-shot HTTP grant; MQTT stays metadata-only across reconnect and stop", async () => {
  const require = createRequire(new URL("../packages/uns-api/package.json", import.meta.url));
  const express = require("express"),
    jwt = require("jsonwebtoken");
  const { publicKey, privateKey } = generateKeyPairSync("rsa", { modulusLength: 2048 });
  const events = new UnsEventEmitter<any>();
  const network: { topic: string; body: string }[] = [];
  const mqtt = {
    event: events,
    isConnected: true,
    publish: async (topic: string, body: string, opts: unknown) => {
      expect(opts).toEqual({ qos: 1, retain: false });
      network.push({ topic, body });
    },
  };
  let ready = false;
  const handler = vi.fn(() => answer(rows));
  const provider = new VirtualProvider({
    deployment,
    manifest,
    configuration,
    mqtt,
    handlers: { predict: handler, temperature: vi.fn() },
    jwksUrl: "https://controller.local/keys",
    ready: () => ready,
    fetch: async () => Response.json({ keys: [{ ...publicKey.export({ format: "jwk" }), kid: "local", alg: "PS256" }] }),
  });
  const app = express();
  app.use(express.json());
  app.post(VIRTUAL_READ_PATH, provider.respond.bind(provider));
  const server = app.listen(0, "127.0.0.1");
  try {
    await once(server, "listening");
    provider.start();
    const request = virtualRequest(plan!, raw);
    const issue = (target = deployment, typ = VIRTUAL_JWT_TYPE) =>
      jwt.sign(
        { unsVirtualRead: { protocol: 1, target, jti: randomUUID(), definitionDigest: virtualDigest(plan!), requestDigest: virtualDigest(request) } },
        privateKey,
        { algorithm: "PS256", audience: VIRTUAL_JWT_AUDIENCE, expiresIn: 15, header: { kid: "local", typ } },
      );
    const run = (token: string, input = request) =>
      fetch("http://127.0.0.1:" + server.address().port + VIRTUAL_READ_PATH, {
        method: "POST",
        headers: { authorization: "UNS-Virtual " + token, "content-type": "application/json" },
        body: JSON.stringify(input),
      });
    expect((await run(issue())).status).toBe(503);
    ready = true;
    events.emit("mqttProxyStatus", { event: "mqtt-connected", value: 1 });
    expect((await run(issue({ ...deployment, launchId: randomUUID() }))).status).toBe(403);
    expect((await run(issue(deployment, "JWT"))).status).toBe(403);
    expect((await run(issue(), virtualRequest(plan!, { ...raw, limit: 6 }))).status).toBe(403);
    expect(handler).not.toHaveBeenCalled();
    const token = issue();
    const response = await run(token);
    expect(response.status).toBe(200);
    expect(await response.json()).toEqual(answer(rows));
    expect((await run(token)).status).toBe(403);
    expect(handler).toHaveBeenCalledTimes(1);
    provider.stop();
    const notices = network.map(({ topic, body }) => parseVirtualAnnouncement(topic, JSON.parse(body)));
    expect(notices.map((n) => (n.kind === "availability" ? n.available : n.kind))).toEqual(["definition", false, "definition", true, false]);
    for (const { topic, body } of network) {
      expect(body).not.toContain(t(0));
      expect(() => parseVirtualAnnouncement(topic, { ...JSON.parse(body), value: 42 })).toThrow();
      expect(() => parseVirtualAnnouncement(topic.replace(deployment.launchId, randomUUID()), JSON.parse(body))).toThrow();
    }
    expect(() => parseVirtualAnnouncement(network[3].topic, JSON.parse(network[3].body), Date.now() + 31000)).toThrow();
  } finally {
    provider.stop();
    server.closeAllConnections();
    server.close();
  }
});
