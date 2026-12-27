import { expect, it } from "vitest";

import { type TraceStep, type TraceTransformation, buildProductTrace } from "../packages/uns-core/src/uns/product-trace.js";

const outputs = Array.from({ length: 16 }, (_, i) => String(i + 1).padStart(3, "0"));
const products = ["A", "B", ...outputs].map((productId) => ({ productId, issuer: "demo", externalId: productId, productType: "coil" }));
function step(
  productId: string,
  sequence: number,
  assetRef: string,
  role: TraceStep["role"] = "visit",
  operationId = productId + "-" + sequence,
): TraceStep {
  return {
    productId,
    sequence,
    assetRef,
    role,
    operationId,
    event: { source: "demo", businessId: productId + "-" + sequence, revision: 1, occurredAt: new Date(0) },
  };
}
const split: TraceTransformation = {
  operationId: "cut",
  expectedInputs: ["B"],
  expectedOutputs: outputs,
  status: "confirmed",
  evidenceRef: "fixture",
};
const rows = [
  step("B", 1, "store"),
  step("B", 2, "cutting", "input", "cut"),
  ...outputs.flatMap((p) => [step(p, 1, "cutting", "output", "cut"), step(p, 2, "warehouse")]),
];
it("keeps both visits in either direction despite replay, ties and corrections", () => {
  const route = ["storage", "line", "mill", "rinse", "clean", "mill", "rinse", "finish", "warehouse"];
  const events = route.map((a, i) => step("A", i + 1, a));
  const newer = { ...events[1]!, assetRef: "corrected", event: { ...events[1]!.event, revision: 2 } };
  const t = buildProductTrace(products, [newer, ...events, ...events].reverse(), []);
  const expected = route.map((a, i) => (i === 1 ? "corrected" : a));
  expect(t.timeline("A").map((s) => s.assetRef)).toEqual(expected);
  expect(
    t
      .timeline("A")
      .reverse()
      .map((s) => s.assetRef),
  ).toEqual(expected.reverse());
  expect(
    t
      .timeline("A")
      .filter((s) => s.assetRef === "mill")
      .map((s) => s.sequence),
  ).toEqual([3, 6]);
});
it("resolves one cut in both directions for every output", () => {
  const t = buildProductTrace(products, [...rows, ...rows].reverse(), [split]);
  expect(t.outgoing("B")).toEqual([split]);
  for (const p of outputs) {
    expect(t.incoming(p)).toEqual([split]);
    expect(t.timeline(p).map((s) => s.assetRef)).toEqual(["cutting", "warehouse"]);
  }
});
it("retains visits but withholds incomplete and unreviewed ancestry", () => {
  for (const t of [buildProductTrace(products, rows.slice(0, -2), [split]), buildProductTrace(products, rows, [{ ...split, status: "review" }])]) {
    expect(t.pending).toEqual(["cut"]);
    expect(t.incoming("001")).toEqual([]);
    expect(t.timeline("001")).toHaveLength(2);
  }
});
it("requires distinct inputs and rejects conflicting revisions and cycles", () => {
  const merge: TraceTransformation = {
    operationId: "join",
    expectedInputs: ["001", "002"],
    expectedOutputs: ["A"],
    status: "confirmed",
    evidenceRef: "join",
  };
  const joined = [step("001", 3, "weld", "input", "join"), step("002", 3, "weld", "input", "join"), step("A", 1, "weld", "output", "join")];
  expect(buildProductTrace(products, joined, [merge]).incoming("A")).toEqual([merge]);
  expect(buildProductTrace(products, [joined[0]!, step("001", 4, "weld", "input", "join"), joined[2]!], [merge]).pending).toEqual(["join"]);
  expect(() => buildProductTrace(products, [...rows, step("B", 1, "other")], [split])).toThrow();
  expect(() =>
    buildProductTrace(
      products,
      [...rows, ...joined.slice(0, 2), step("B", 3, "weld", "output", "join")],
      [split, { ...merge, expectedOutputs: ["B"] }],
    ),
  ).toThrow();
});

it("separates planned, actual, and reused input labels without creating visits", () => {
  const plan = { operationId: "cut", productIds: ["A", "B", "001"], evidenceRef: "plan" };
  const mapped = { ...split, inputMapping: { productIds: ["B"], evidenceRef: "source-map" } };
  const events = rows.filter((s) => s.role !== "input");
  const t = buildProductTrace(products, events, [mapped], [plan]);
  expect(t.timeline("B")).toHaveLength(1);
  expect(t.incoming("A")).toEqual([]);
  expect(t.outgoing("B")).toEqual([mapped]);
  expect(t.outputs("cut")).toContainEqual({ productId: "A", state: "planned", planEvidenceRef: "plan" });
  expect(t.outputs("cut")).toContainEqual({ productId: "B", state: "input-reference", planEvidenceRef: "plan" });
  expect(t.outputs("cut")).toContainEqual({ productId: "001", state: "produced", planEvidenceRef: "plan" });
  expect(t.outputs("cut")).toContainEqual({ productId: "002", state: "produced" });
  expect(
    buildProductTrace(products, [], [], [plan])
      .outputs("cut")
      .every((x) => x.state === "planned"),
  ).toBe(true);
  expect(
    buildProductTrace(products, events.slice(0, -2), [mapped], [plan])
      .outputs("cut")
      .filter((x) => x.state === "review"),
  ).toHaveLength(16);
  expect(() => buildProductTrace(products, events, [{ ...mapped, inputMapping: { productIds: ["A"], evidenceRef: "wrong" } }])).toThrow();
});
it("keeps plan and production status local to an operation", () => {
  const t = buildProductTrace(products, rows, [split], [{ operationId: "next", productIds: ["001"], evidenceRef: "plan" }]);
  expect(t.outputs("next")[0]?.state).toBe("planned");
  expect(t.outputs("cut")[0]?.state).toBe("produced");
});
