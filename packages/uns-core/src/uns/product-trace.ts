import type { readBusinessEvent } from "./business-event.js";

/** One authorized tenant per projection. Preserve external IDs as strings. */
export interface TraceProduct {
  productId: string;
  productType: string;
  issuer: string;
  externalId: string;
}
export interface TraceStep {
  event: Pick<ReturnType<typeof readBusinessEvent>, "source" | "businessId" | "revision" | "occurredAt">;
  productId: string;
  sequence: number;
  operationId: string;
  assetRef: string;
  role: "visit" | "input" | "output";
}
/** Current plan snapshot. A plan alone never establishes ancestry or a physical visit. */
export interface TraceOutputPlan {
  operationId: string;
  evidenceRef: string;
  productIds: readonly string[];
}
export interface TraceOutput {
  productId: string;
  state: "planned" | "produced" | "review" | "input-reference";
  planEvidenceRef?: string;
}
export interface TraceTransformation {
  /** Reviewed source mapping for the complete input set when no input visits exist. */
  inputMapping?: { evidenceRef: string; productIds: readonly string[] };
  operationId: string;
  evidenceRef: string;
  status: "confirmed" | "review" | "rejected";
  expectedInputs: readonly string[];
  /** Actual output membership from the source, independent of planned quantities. */
  expectedOutputs: readonly string[];
}

function check(ok: unknown): asserts ok {
  if (!ok) throw new Error("Invalid or conflicting product trace");
}
function id(value: string) {
  check(typeof value === "string" && value.length && value.trim() === value);
  return value;
}

/** Rebuild from source revisions and the current reviewed membership manifests.
 * An adapter must supply a stable operation ID and explicit participation evidence.
 * Visit order is local to each product. Never infer lineage from timestamps.
 */
export function buildProductTrace(
  products: readonly TraceProduct[],
  steps: readonly TraceStep[],
  manifests: readonly TraceTransformation[],
  plans: readonly TraceOutputPlan[] = [],
) {
  const known = new Set<string>();
  for (const p of products) {
    check(!known.has(id(p.productId)));
    known.add(p.productId);
    id(p.productType);
    id(p.issuer);
    id(p.externalId);
  }
  const planned = new Map<string, TraceOutputPlan>();
  for (const plan of plans) {
    id(plan.evidenceRef);
    check(!planned.has(id(plan.operationId)));
    check(new Set(plan.productIds).size === plan.productIds.length);
    plan.productIds.forEach((p) => check(known.has(id(p))));
    planned.set(plan.operationId, plan);
  }
  const latest = new Map<string, TraceStep>();
  const seen = new Map<string, string>();
  for (const s of steps) {
    const e = s.event;
    const k = JSON.stringify([id(e.source), id(e.businessId)]);
    check(Number.isSafeInteger(e.revision) && e.revision > 0 && Number.isFinite(e.occurredAt.getTime()));
    check(Number.isSafeInteger(s.sequence) && s.sequence >= 0 && known.has(s.productId));
    check(["visit", "input", "output"].includes(s.role));
    const signature = JSON.stringify([id(s.operationId), id(s.assetRef), s.productId, s.sequence, s.role, e.occurredAt]);
    const key = k + ":" + e.revision;
    check(!seen.has(key) || seen.get(key) === signature);
    seen.set(key, signature);
    if ((latest.get(k)?.event.revision ?? 0) < e.revision) latest.set(k, s);
  }
  const operations = new Map<string, TraceStep[]>(),
    visits = new Map<string, TraceStep[]>();
  for (const s of latest.values()) {
    const group = operations.get(s.operationId) ?? [];
    check(!group.length || group[0]!.assetRef === s.assetRef);
    group.push(s);
    operations.set(s.operationId, group);
    const list = visits.get(s.productId) ?? [];
    list.push(s);
    visits.set(s.productId, list);
  }
  for (const list of visits.values()) {
    list.sort((a, b) => a.sequence - b.sequence);
    check(new Set(list.map((s) => s.sequence)).size === list.length);
  }
  const byId = new Map<string, TraceTransformation>();
  for (const m of manifests) {
    check(!byId.has(id(m.operationId)) && ["confirmed", "review", "rejected"].includes(m.status));
    id(m.evidenceRef);
    const all = [...m.expectedInputs, ...m.expectedOutputs];
    check(m.expectedInputs.length && m.expectedOutputs.length && new Set(all).size === all.length);
    all.forEach(id);
    if (m.inputMapping) {
      id(m.inputMapping.evidenceRef);
      const inputs = new Set(m.inputMapping.productIds);
      check(inputs.size === m.inputMapping.productIds.length && inputs.size === m.expectedInputs.length);
      m.expectedInputs.forEach((p) => check(known.has(p) && inputs.has(p)));
    }
    byId.set(m.operationId, m);
  }
  const pending = new Set<string>(),
    forward = new Map<string, string[]>(),
    backward = new Map<string, string[]>();
  for (const op of new Set([...byId.keys(), ...operations.keys()])) {
    const group = operations.get(op) ?? [],
      m = byId.get(op);
    if (group.some((s) => s.role === "visit")) {
      check(group.length === 1 && !m);
      continue;
    }
    if (m?.status === "rejected") continue;
    const matches = (role: TraceStep["role"], expected: readonly string[]) => {
      const actual = group.filter((s) => s.role === role).map((s) => s.productId);
      if (role === "input" && m?.inputMapping && actual.length === 0) return true;
      const unique = new Set(actual);
      return actual.length === expected.length && expected.every((p) => unique.has(p));
    };
    if (!m || m.status !== "confirmed" || !matches("input", m.expectedInputs) || !matches("output", m.expectedOutputs)) {
      pending.add(op);
      continue;
    }
    for (const p of m.expectedInputs) forward.set(p, [...(forward.get(p) ?? []), op]);
    for (const p of m.expectedOutputs) backward.set(p, [...(backward.get(p) ?? []), op]);
  }
  const active = new Set<string>(),
    done = new Set<string>();
  function visit(p: string) {
    if (done.has(p)) return;
    check(!active.has(p));
    active.add(p);
    for (const op of forward.get(p) ?? []) for (const out of byId.get(op)!.expectedOutputs) visit(out);
    active.delete(p);
    done.add(p);
  }
  known.forEach(visit);
  return {
    /** Compare one operation, never infer production from a plan or another operation. */
    outputs(op: string): TraceOutput[] {
      const plan = planned.get(op),
        m = byId.get(op);
      const result = new Map<string, TraceOutput>();
      for (const productId of plan?.productIds ?? []) result.set(productId, { productId, state: "planned", planEvidenceRef: plan!.evidenceRef });
      for (const productId of m?.expectedInputs ?? []) {
        const entry = result.get(productId);
        if (entry) entry.state = "input-reference";
      }
      const observed = (operations.get(op) ?? []).filter((s) => s.role === "output").map((s) => s.productId);
      for (const productId of [...(m?.expectedOutputs ?? []), ...observed]) {
        result.set(productId, { ...result.get(productId), productId, state: backward.get(productId)?.includes(op) ? "produced" : "review" });
      }
      return [...result.values()].sort((a, b) => (a.productId < b.productId ? -1 : a.productId > b.productId ? 1 : 0));
    },
    timeline: (p: string) => [...(visits.get(p) ?? [])],
    // Return operations, not a Cartesian product of inferred material links.
    outgoing: (p: string) => (forward.get(p) ?? []).map((op) => byId.get(op)!),
    incoming: (p: string) => (backward.get(p) ?? []).map((op) => byId.get(op)!),
    pending: [...pending].sort(),
  };
}
