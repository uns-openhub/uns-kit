import { readFileSync } from "node:fs";
import { expect, it } from "vitest";
import { unsCoreSchema } from "../packages/uns-core/src/uns-config/uns-core-schema.js";
import { resolveMqttChannel, mqttChannelParameters } from "../packages/uns-core/src/uns-config/mqtt-channel.js";
import { UnsPacket } from "../packages/uns-core/src/uns/uns-packet.js";

const archive = { mode: "onChange", heartbeatSeconds: 300 } as const;
const data = { value: 0, time: "2026-01-02T03:04:05.000Z" } as const;
const config = {
  uns: { graphql: "http://localhost/graphql", rest: "http://localhost/api", processName: "meter" },
  infra: { host: "localhost" },
};

it("carries a validated output default on the wire, leaving the live reading and other channels alone", async () => {
  const c = unsCoreSchema.parse({ ...config, output: { host: "localhost", archive } });
  const params = mqttChannelParameters(resolveMqttChannel(c.infra, c.output));
  expect(params.archive).toEqual(archive);
  expect(resolveMqttChannel({ ...c.infra, archive }).archive).toBeUndefined();
  const packet = await UnsPacket.unsPacketFromUnsMessage({ data }, params);
  expect(UnsPacket.parseMqttPacket(JSON.stringify(packet))?.message.data).toMatchObject({ ...data, archive });
  expect((await UnsPacket.unsPacketFromUnsMessage({ data })).message.data).not.toHaveProperty("archive");
  const always = await UnsPacket.unsPacketFromUnsMessage({ data: { ...data, archive: { mode: "always" } } }, params);
  expect(always.message.data?.archive).toEqual({ mode: "always" });
});

it("keeps the policy optional, output-only and strict", () => {
  expect(unsCoreSchema.safeParse(config).success).toBe(true);
  expect(unsCoreSchema.safeParse({ ...config, input: { host: "localhost", archive } }).success).toBe(false);
  for (const bad of [0, -1, 0.1, 86401, undefined, "300"]) {
    expect(unsCoreSchema.safeParse({ ...config, output: { host: "localhost", archive: { ...archive, heartbeatSeconds: bad } } }).success).toBe(false);
  }
  expect(unsCoreSchema.safeParse({ ...config, output: { host: "localhost", archive: { ...archive, mode: "always" } } }).success).toBe(false);
});

it("accepts the documented output in a complete configuration", () => {
  const example = new URL("../examples/archive-on-change/config.json.example", import.meta.url);
  expect(unsCoreSchema.parse(JSON.parse(readFileSync(example, "utf8"))).output?.archive).toEqual(archive);
});

it("validates table overrides, inherits the output policy and round-trips the whole row", async () => {
  const table = { time: data.time, columns: { speed: { type: "double", value: 12 } } } as const;
  const packet = await UnsPacket.unsPacketFromUnsMessage({ table }, { archive });
  expect(UnsPacket.parseMqttPacket(JSON.stringify(packet))?.message.table).toEqual({ ...table, archive });
  expect(table).not.toHaveProperty("archive");
  expect((await UnsPacket.unsPacketFromUnsMessage({ table })).message.table).toEqual(table);
  const override = { ...table, archive: { mode: "always" } as const };
  expect((await UnsPacket.unsPacketFromUnsMessage({ table: override }, { archive })).message.table).toEqual(override);
  await expect(UnsPacket.unsPacketFromUnsMessage({ table: {
    ...table, archive: { ...archive, heartbeatSeconds: 0 },
  } })).rejects.toThrow();
});
