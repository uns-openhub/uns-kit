// Run offline with Node.js 24 and @uns-kit/core installed.
import assert from "node:assert/strict";
import { buildProductTrace } from "@uns-kit/core";
import { serviceSchemaOffer } from "@uns-kit/core/runtime/service-schema.js";
import schema from "./service-schema.json" with { type: "json" };

const offer = serviceSchemaOffer(schema, "uns-infra/demo/1-0-0/trace/", "line1");
assert.equal(JSON.parse(offer.payload).schemaId, "demo.trace");

const products = ["A", "B01", "B02", "B03"].map(productId => ({
  productId, productType: "coil", issuer: "demo", externalId: productId,
}));
function step(productId, sequence, operationId, assetRef, role, minute) {
  return {
    productId, sequence, operationId, assetRef, role,
    event: {
      source: "demo", businessId: operationId + "/" + productId,
      revision: 1, occurredAt: new Date(Date.UTC(2026, 0, 1, 8, minute)),
    },
  };
}

const steps = [
  step("A", 1, "pass-1", "mill", "visit", 0),
  step("A", 2, "pass-2", "mill", "visit", 15),
  step("A", 3, "cut", "slitter", "input", 20),
  step("B01", 1, "cut", "slitter", "output", 22),
  step("B02", 1, "cut", "slitter", "output", 23),
];
const operations = [{
  operationId: "cut", status: "confirmed", evidenceRef: "batch/1",
  expectedInputs: ["A"], expectedOutputs: ["B01", "B02"],
}];
const plans = [{ operationId: "cut", evidenceRef: "plan/1", productIds: ["B01", "B02", "B03"] }];

// Wait for the complete confirmed set before exposing either direction.
const partial = buildProductTrace(products, steps.slice(0, -1), operations, plans);
assert.deepEqual(partial.pending, ["cut"]);
assert.deepEqual(partial.outgoing("A"), []);

const trace = buildProductTrace(products, [...steps, steps[0]], operations, plans);
assert.deepEqual(trace.timeline("A").map(s => s.operationId), ["pass-1", "pass-2", "cut"]);
assert.deepEqual(trace.outgoing("A")[0].expectedOutputs, ["B01", "B02"]);
assert.deepEqual(trace.incoming("B02")[0].expectedInputs, ["A"]);
assert.deepEqual(trace.incoming("B03"), []);
assert.deepEqual(trace.outputs("cut").map(o => o.state), ["produced", "produced", "planned"]);
console.log(offer.topic, trace.outputs("cut"));
