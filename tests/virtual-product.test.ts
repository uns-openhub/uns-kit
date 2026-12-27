import { describe, expect, it, vi } from "vitest";

import { bindVirtualAttributes, virtualDigest } from "../packages/uns-core/src/runtime/virtual-attributes.js";
import { executeVirtualRead, validateVirtualResult, virtualProductRequest } from "../packages/uns-core/src/runtime/virtual-read.js";

const scope = { issuer: "demo", productType: "coil" };
const op = {
  id: "details",
  description: "Current product details",
  shape: "Table",
  product: scope,
  reads: { latest: false, range: false, aggregates: [] },
  limits: { maxRows: 1, maxBytes: 4096, timeoutMs: 100, maxRangeMs: 1 },
  columns: { productId: { type: "string", description: "Product" }, order: { type: "string", description: "Order" } },
};
function bind(changes = {}) {
  return bindVirtualAttributes(
    "example",
    { protocol: 1, operations: [JSON.parse(JSON.stringify({ ...op, ...changes }))] },
    { protocol: 1, attributes: [{ operationId: op.id, id: "lookup", topic: "demo/line/details" }] },
  )[0]!;
}
const d = bind();
const query = { mode: "product", ...scope, productId: "001" };
const row = { time: new Date().toISOString(), columns: { productId: { type: "string", value: "001" }, order: { type: "string", value: null } } };
describe("product lookups", () => {
  it("binds the product to the reviewed scope and exact delegated request", () => {
    const first = virtualProductRequest(d, query);
    expect(first.query).toEqual(query);
    expect(virtualDigest(first)).not.toBe(virtualDigest(virtualProductRequest(d, { ...query, productId: "1" })));
    const other = { issuer: "foundry", productType: "casting" };
    expect(virtualProductRequest(bind({ product: other }), { ...other, productId: "001" }).query).toEqual({ ...query, ...other });
  });
  it("rejects unscoped, malformed and cross-issuer reads before dispatch", async () => {
    const handler = vi.fn();
    for (const q of [
      { ...query, issuer: "other" },
      { ...query, productType: "sheet" },
      { ...query, sql: "x" },
      ...[null, 1, "", " 001", "a\nb", "x".repeat(257)].map((productId) => ({ ...query, productId })),
      { mode: "latest", at: row.time },
      { mode: "range", from: row.time, to: row.time, limit: 1 },
    ])
      await expect(executeVirtualRead(d, q, handler)).rejects.toThrow();
    await expect(executeVirtualRead(bind({ product: undefined, reads: { ...op.reads, latest: true } }), query, handler)).rejects.toThrow();
    expect(handler).not.toHaveBeenCalled();
  });
  it("requires a single-row Table with a string identity", () => {
    for (const change of [
      { columns: {} },
      { columns: { productId: { type: "int", description: "id" } } },
      { limits: { ...op.limits, maxRows: 2 } },
      { reads: { ...op.reads, range: true } },
      { expectedIntervalMs: 10 },
    ])
      expect(() => bind(change)).toThrow();
  });
  it("distinguishes no match, null fields, ambiguous rows and wrong identity", () => {
    const check = (rows: unknown[]) => validateVirtualResult(d, query, { complete: true, rows }).rows;
    expect(check([])).toEqual([]);
    expect(check([row])).toEqual([row]);
    expect(() => check([row, row])).toThrow(/row_limit/);
    for (const value of ["1", null, "parent"])
      expect(() => check([{ ...row, columns: { ...row.columns, productId: { type: "string", value } } }])).toThrow(/response_invalid/);
  });
});
