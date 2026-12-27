// Offline fixture. Replace the Map with a parameterized lookup in your service.
import assert from "node:assert/strict";
import { bindVirtualAttributes } from "@uns-kit/core/runtime/virtual-attributes.js";
import { executeVirtualRead, validateVirtualResult, virtualProductRequest } from "@uns-kit/core/runtime/virtual-read.js";

const scope = { issuer: "demo-mill", productType: "coil" };
const text = (description) => ({ type: "string", description });
export const manifest = {
  protocol: 1,
  operations: [{
    id: "order", description: "Current order for one coil", shape: "Table", product: scope,
    reads: { latest: false, range: false, aggregates: [] },
    limits: { maxRows: 1, maxBytes: 4096, timeoutMs: 2000, maxRangeMs: 1 },
    columns: { productId: text("Coil ID"), orderNumber: text("Sales order"), line: text("Order line") },
  }],
};
export const configuration = {
  protocol: 1,
  attributes: [{ id: "order", operationId: "order", topic: "demo/mill/product/order" }],
};
const [definition] = bindVirtualAttributes("demo-products", manifest, configuration);
const children = Array.from({ length: 16 }, (_, i) => String(i + 1).padStart(4, "0"));
const orders = new Map([["parent", "original"], ...children.map((id, i) => [id, ["A", "B", "C"][i % 3]])]);
const cell = (value) => ({ type: "string", value });
export const handlers = {
  order({ query }) {
    if (query.mode !== "product") throw new Error("Product identity required");
    const id = query.productId;
    if (!orders.has(id)) return { complete: true, rows: [] };
    const columns = { productId: cell(id), orderNumber: cell(orders.get(id)), line: cell("001") };
    return { complete: true, rows: [{ time: new Date().toISOString(), columns }] };
  },
};
// Standalone test only. In a managed service use api.registerVirtualAttributes.
async function lookup(productId) {
  const { query } = virtualProductRequest(definition, { ...scope, productId });
  const reply = await executeVirtualRead(definition, query, handlers.order);
  return validateVirtualResult(definition, query, reply).rows[0]?.columns;
}
const results = await Promise.all(children.map(lookup));
assert.deepEqual(results.map(r => r.productId.value), children);
assert.deepEqual(new Set(results.map(r => r.orderNumber.value)), new Set(["A", "B", "C"]));
assert.equal((await lookup("parent")).orderNumber.value, "original");
assert.equal(await lookup("missing"), undefined);
console.log("16 products, three orders, no parent fallback");
