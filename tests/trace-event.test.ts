import { expect, it } from "vitest";

import { readBusinessEvent } from "../packages/uns-core/src/uns/business-event.js";
import { prepareTraceEvent } from "../packages/uns-core/src/uns/trace-event.js";

const row = {
  source: "factory",
  operationId: "mount",
  assetRef: "Station A",
  slot: "A",
  productId: "001",
  productType: "wheel",
  occurredAt: new Date("2026-08-01T10:00Z"),
  sequence: 2,
  role: "input" as const,
};
it("identifies a participation by source, operation and slot even for a corrected product", () => {
  const a = { ...row, expectedInputs: 2, expectedOutputs: 1 };
  const event = prepareTraceEvent(a),
    fix = prepareTraceEvent({ ...a, productId: "002" });
  expect(event.businessId).toBe(fix.businessId);
  expect(event.fingerprint).not.toBe(fix.fingerprint);
  for (const patch of [{ source: "b" }, { operationId: "other" }, { slot: "B" }])
    expect(prepareTraceEvent({ ...a, ...patch }).businessId).not.toBe(event.businessId);
  const table = fix.table(2, row.occurredAt);
  expect(readBusinessEvent(table).revision).toBe(2);
  expect(table.columns.product_id?.value).toBe("002");
});
it("requires actual counts on both sides only for production", () => {
  expect(() => prepareTraceEvent(row)).toThrow();
  expect(() => prepareTraceEvent({ ...row, role: "output", expectedInputs: 1, expectedOutputs: 0 })).toThrow();
  expect(() => prepareTraceEvent({ ...row, role: "visit", productType: "+" })).toThrow();
  for (const role of ["visit", "planned"] as const) {
    expect(() => prepareTraceEvent({ ...row, role })).not.toThrow();
    expect(() => prepareTraceEvent({ ...row, role, expectedOutputs: 1 })).toThrow();
  }
});
