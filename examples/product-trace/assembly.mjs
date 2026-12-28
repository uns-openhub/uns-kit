// Offline fixture. Publish each Table to the same registered trace-step attribute.
import { prepareTraceEvent, readBusinessEvent } from "@uns-kit/core";
import assert from "node:assert/strict";

import schema from "./service-schema.json" with { type: "json" };

const operation = {
  source: "demo-factory",
  assetRef: "Bench 2",
  operationId: "mount-81",
  occurredAt: new Date("2026-10-30T09:00:00Z"),
};
const actual = { ...operation, sequence: 1, expectedInputs: 2, expectedOutputs: 1 };
const entries = [
  { ...actual, slot: "left", role: "input", productType: "motor", productId: "001" },
  { ...actual, slot: "right", role: "input", productType: "housing", productId: "001" },
  { ...actual, slot: "unit", role: "output", productType: "pump", productId: "008" },
  { ...operation, sequence: 1, slot: "reserve", role: "planned", productType: "pump", productId: "009" },
];
const prepared = entries.map(prepareTraceEvent);
export const tables = prepared.map((e) => e.table(1, operation.occurredAt));
assert.equal(new Set(tables.map((t) => readBusinessEvent(t).businessId)).size, 4);
const corrected = prepareTraceEvent({ ...entries[0], productId: "002" });
assert.equal(corrected.businessId, prepared[0].businessId);
assert.notEqual(corrected.fingerprint, prepared[0].fingerprint);
export const correction = corrected.table(2, new Date("2026-10-30T09:05:00Z"));
const declared = schema.definitions[0].content.tableColumns;
for (const { columns } of tables) {
  assert.deepEqual(
    Object.fromEntries(declared.map((c) => [c.name, c.valueType])),
    Object.fromEntries(Object.entries(columns).map(([field, cell]) => [field, cell.type])),
  );
}
console.log("Assembly, planned output, correction and schema verified");
