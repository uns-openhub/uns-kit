import { expect, it } from "vitest";

import { type BusinessEventInput, prepareBusinessEvent, readBusinessEvent } from "../packages/uns-core/src/uns/business-event.js";
import { UnsPacket } from "../packages/uns-core/src/uns/uns-packet.js";

const input: BusinessEventInput = {
  source: "warehouse",
  kind: "receipt",
  key: ["001", "4"],
  dataGroup: "receipts",
  occurredAt: new Date("2026-03-01T10:00:00Z"),
  columns: { weight: { type: "double", value: 12 }, note: { type: "string", value: null } },
};
const a = prepareBusinessEvent(input);
it("preserves typed nullable fields and both IDs on the wire", async () => {
  const table = a.table(1, new Date(0));
  const packet = await UnsPacket.unsPacketFromUnsMessage({ table });
  expect(UnsPacket.parseMqttPacket(JSON.stringify(packet))?.message.table).toMatchObject(table);
  expect(a.table(1, new Date()).eventId).toBe(table.eventId);
  expect(a.table(2, new Date()).eventId).not.toBe(table.eventId);
});
it("keys by ordered source identity, independently of time and values", () => {
  for (const part of [{ source: "other" }, { kind: "dispatch" }, { key: ["1", "4"] }, { key: ["0014"] }])
    expect(prepareBusinessEvent({ ...input, ...part }).businessId).not.toBe(a.businessId);
  const b = prepareBusinessEvent({ ...input, occurredAt: new Date(0) });
  expect(b.businessId).toBe(a.businessId);
  expect(b.fingerprint).not.toBe(a.fingerprint);
});
it("compares typed content independently of object layout", () => {
  expect(
    prepareBusinessEvent({ ...input, columns: { note: { value: null, type: "string" }, weight: { value: 12, type: "double" } } }).fingerprint,
  ).toBe(a.fingerprint);
  expect(prepareBusinessEvent({ ...input, columns: { ...input.columns, weight: { type: "long", value: 12 } } }).fingerprint).not.toBe(a.fingerprint);
});
it("rejects unsafe values and reserved names", () => {
  for (const name of ["event_revision", "timestamp", "time", "fulltopic", "lastseen", "eventId", "constructor", "a".repeat(64)])
    expect(() => prepareBusinessEvent({ ...input, columns: { [name]: { type: "long", value: 1 } } })).toThrow();
  for (const value of [NaN, Infinity, Number.MAX_SAFE_INTEGER + 1])
    expect(() => prepareBusinessEvent({ ...input, columns: { count: { type: "long", value } } })).toThrow();
  expect(() => prepareBusinessEvent({ ...input, key: [] })).toThrow();
  expect(() => a.table(0, new Date())).toThrow();
});

it("validates the consumer envelope and separates business fields", () => {
  const table = a.table(2, new Date(0));
  expect(readBusinessEvent(table)).toEqual({
    source: input.source,
    kind: input.kind,
    businessId: a.businessId,
    revision: 2,
    occurredAt: input.occurredAt,
    observedAt: new Date(0),
    columns: input.columns,
  });
  expect(() => readBusinessEvent({ ...table, eventId: "wrong" })).toThrow();
  expect(() => readBusinessEvent({ ...table, columns: { ...table.columns, event_schema: { type: "long", value: 2 } } })).toThrow();
  expect(() => prepareBusinessEvent({ ...input, occurredAt: new Date(NaN) })).toThrow();
});

it("distinguishes a retry from a correction and a second pass", async () => {
  const corrected = prepareBusinessEvent({ ...input, columns: { ...input.columns, weight: { type: "double", value: 13 } } });
  const next = prepareBusinessEvent({ ...input, key: ["001", "5"] });
  expect(corrected.businessId).toBe(a.businessId);
  expect(corrected.fingerprint).not.toBe(a.fingerprint);
  expect(next.businessId).not.toBe(a.businessId);
  const observed = new Date("2026-03-03T10:00:00Z");
  const table = corrected.table(2, observed);
  const packet = await UnsPacket.unsPacketFromUnsMessage({ table });
  const decoded = readBusinessEvent(UnsPacket.parseMqttPacket(JSON.stringify(packet))!.message.table!);
  expect(decoded).toMatchObject({ businessId: a.businessId, revision: 2, occurredAt: input.occurredAt, observedAt: observed });
  expect(table.eventId).toBe(corrected.table(2, observed).eventId);
  expect(table.eventId).not.toBe(a.table(1, observed).eventId);
});
