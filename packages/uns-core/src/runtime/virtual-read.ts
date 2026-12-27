import { z } from "zod";

import type { TraceProduct } from "../uns/product-trace.js";
import type { ISO8601, IUnsData, IUnsTable } from "../uns/uns-interfaces.js";
import {
  VIRTUAL_PROTOCOL,
  type VirtualAggregate,
  type VirtualDefinition,
  VirtualReadError,
  virtualDigest,
  virtualTopicSchema,
} from "./virtual-attributes.js";

const instant = z.iso
  .datetime({ offset: true })
  .refine((value) => Number.isFinite(Date.parse(value)) && !/\.\d{4,}/.test(value))
  .transform((value) => new Date(value).toISOString() as ISO8601);
const positive = z.number().int().positive();
const windowFields = { from: instant, to: instant, toExclusive: z.boolean().optional() };
const maxBucket = 366 * 86400000;
/** UTC buckets can straddle the ends of a window. Avoid an unbounded
 * millisecond search for a point cap that cannot be met (e.g. across epoch). */
function resolveWidth(first: number, last: number, points: number) {
  const span = last - first + 1;
  const width = Math.max(1, Math.ceil(span / points));
  if (Math.floor(last / width) - Math.floor(first / width) + 1 <= points) return width;
  if (points > 1) return Math.ceil(span / (points - 1));
  for (let candidate = width * 2; candidate <= maxBucket; candidate *= 2) {
    if (Math.floor(last / candidate) === Math.floor(first / candidate)) return candidate;
  }
  return maxBucket;
}
export const virtualQuerySchema = z
  .discriminatedUnion("mode", [
    z
      .object({
        mode: z.literal("product"),
        issuer: z.string().min(1).max(120),
        productType: z.string().min(1).max(120),
        productId: z
          .string()
          .min(1)
          .max(256)
          .regex(/^[^\x00-\x1f\x7f]+$/)
          .refine((v) => v.trim() === v),
      })
      .strict(),
    z.object({ mode: z.literal("latest"), at: instant }).strict(),
    z.object({ mode: z.literal("range"), ...windowFields, limit: positive }).strict(),
    z
      .object({
        mode: z.literal("sample"),
        ...windowFields,
        column: z.string().min(1).max(100).optional(),
        aggregate: z.enum(["avg", "min", "max", "last", "sum"]),
        bucketMs: positive.max(maxBucket).optional(),
        maxPoints: positive.optional(),
        envelope: z.boolean().optional(),
      })
      .strict(),
  ])
  .transform((q, ctx) => {
    if (q.mode !== "sample") return q;
    const width = q.bucketMs ?? (q.maxPoints ? resolveWidth(Date.parse(q.from), Date.parse(q.to) - (q.toExclusive ? 1 : 0), q.maxPoints) : 0);
    if (!width || width > maxBucket) {
      ctx.addIssue({ code: "custom", message: "A supported maxPoints or bucketMs is required" });
      return z.NEVER;
    }
    return { ...q, bucketMs: width };
  });
export type VirtualQuery = z.infer<typeof virtualQuerySchema>;
export const virtualRequestSchema = z
  .object({
    protocol: z.literal(VIRTUAL_PROTOCOL),
    topic: virtualTopicSchema,
    definitionDigest: z.string().regex(/^[0-9a-f]{64}$/),
    query: virtualQuerySchema,
  })
  .strict();
export type VirtualRequest = z.infer<typeof virtualRequestSchema>;
export function virtualRequest(definition: VirtualDefinition, input: unknown): VirtualRequest {
  return { protocol: 1, topic: definition.topic, definitionDigest: virtualDigest(definition), query: validateVirtualQuery(definition, input) };
}
/** Build a single authorized product lookup without forwarding external aliases or extra trace fields. */
export function virtualProductRequest(
  definition: VirtualDefinition,
  product: Pick<TraceProduct, "issuer" | "productType" | "productId">,
): VirtualRequest {
  const { issuer, productType, productId } = product;
  return virtualRequest(definition, { mode: "product", issuer, productType, productId });
}
export type VirtualRow = IUnsData | IUnsTable;
export type VirtualSample = { time: ISO8601; value: number | null; uom?: string; min?: number | null; max?: number | null };
export type VirtualResult = { complete: true; rows: VirtualRow[] | VirtualSample[] };
export type VirtualHandler = (context: {
  definition: VirtualDefinition;
  query: VirtualQuery;
  signal: AbortSignal;
}) => { complete: boolean; rows: VirtualRow[] } | Promise<{ complete: boolean; rows: VirtualRow[] }>;

function fail(code: string, status = 400): never {
  throw new VirtualReadError("virtual_" + code, status);
}
function invalid(): never {
  return fail("response_invalid", 502);
}
function field(definition: VirtualDefinition, q: Extract<VirtualQuery, { mode: "sample" }>) {
  const op = definition.operation;
  if (op.shape === "Data") {
    if (op.valueType !== "number" || q.column !== undefined) fail("column_unsupported");
    return op;
  }
  if (!q.column || !Object.hasOwn(op.columns, q.column)) fail("column_required");
  const column = op.columns[q.column]!;
  if (["boolean", "string"].includes(column.type)) fail("column_unsupported");
  return column;
}

const floor = (ms: number, width: number) => Math.floor(ms / width) * width;
function end(q: Exclude<VirtualQuery, { mode: "latest" | "product" }>) {
  return Date.parse(q.to) - (q.toExclusive ? 1 : 0);
}
export function validateVirtualQuery(d: VirtualDefinition, input: unknown): VirtualQuery {
  const result = virtualQuerySchema.safeParse(input);
  if (!result.success) fail("request_invalid");
  const q = result.data;
  const { reads, limits } = d.operation;
  const product = d.operation.shape === "Table" ? d.operation.product : undefined;
  if (q.mode === "product") {
    if (!product || product.issuer !== q.issuer || product.productType !== q.productType) fail("product_unsupported");
    return q;
  }
  if (product) fail("product_required");
  if (q.mode === "latest") {
    if (!reads.latest) fail("latest_unsupported");
    return q;
  }
  if (!reads.range) fail("range_unsupported");
  const first = Date.parse(q.from),
    last = end(q);
  if (last < first || last - first > limits.maxRangeMs) fail("window_invalid");
  if (q.mode === "range") {
    if (q.limit > limits.maxRows) fail("row_limit", 413);
  } else {
    field(d, q);
    if (!reads.aggregates.includes(q.aggregate) || (q.envelope && (!reads.aggregates.includes("min") || !reads.aggregates.includes("max"))))
      fail("aggregate_unsupported");
    const count = Math.floor(last / q.bucketMs) - Math.floor(first / q.bucketMs) + 1;
    if (count > Math.min(limits.maxRows, q.maxPoints ?? limits.maxRows)) fail("resolution_unsupported", 413);
  }
  return q;
}

function readObject(value: unknown, keys?: string[]): Record<string, unknown> {
  if (!value || typeof value !== "object" || Array.isArray(value) || ![Object.prototype, null].includes(Object.getPrototypeOf(value))) invalid();
  if (keys && Object.keys(value).some((k) => !keys.includes(k))) invalid();
  return value as Record<string, unknown>;
}
function checkValue(value: unknown, type: string) {
  if (value === null) return;
  if (
    type === "string"
      ? typeof value !== "string" || value.length > 16384
      : type === "boolean"
        ? typeof value !== "boolean"
        : typeof value !== "number" ||
          !Number.isFinite(value) ||
          (type === "long" && !Number.isSafeInteger(value)) ||
          (type === "int" && (!Number.isInteger(value) || value < -2147483648 || value > 2147483647))
  )
    invalid();
}
function checkRow(d: VirtualDefinition, row: Record<string, unknown>) {
  const op = d.operation;
  if (op.shape === "Data") {
    readObject(row, ["time", "value", "valueType", "uom"]);
    if (row.uom !== op.uom || ((row.value === null || row.valueType !== undefined) && row.valueType !== op.valueType)) invalid();
    checkValue(row.value, op.valueType);
    return;
  }
  readObject(row, ["time", "columns"]);
  const cells = readObject(row.columns, Object.keys(op.columns));
  for (const [name, column] of Object.entries(op.columns)) {
    const cell = readObject(cells[name], ["type", "value", "uom"]);
    if (cell.type !== column.type || cell.uom !== column.uom) invalid();
    checkValue(cell.value, column.type);
  }
}
function checkSample(q: Extract<VirtualQuery, { mode: "sample" }>, row: Record<string, unknown>, ms: number, uom?: string) {
  readObject(row, q.envelope ? ["time", "uom", "value", "min", "max"] : ["time", "uom", "value"]);
  if (ms !== floor(ms, q.bucketMs) || row.uom !== uom) invalid();
  checkValue(row.value, "number");
  if (q.envelope) {
    checkValue(row.min, "number");
    checkValue(row.max, "number");
    if ((row.min === null) !== (row.max === null) || (row.min === null && row.value !== null)) invalid();
    if (typeof row.min === "number" && typeof row.max === "number") {
      const tolerance = 1e-10 * Math.max(1, Math.abs(row.min), Math.abs(row.max));
      if (
        row.min > row.max ||
        (q.aggregate !== "sum" && typeof row.value === "number" && (row.value < row.min - tolerance || row.value > row.max + tolerance)) ||
        (q.aggregate === "min" && row.value !== row.min) ||
        (q.aggregate === "max" && row.value !== row.max) ||
        (row.value === null && q.aggregate !== "last")
      )
        invalid();
    }
  }
}

/** Validate the caller's entire result, never truncate a partial reply. */
function checked(d: VirtualDefinition, q: VirtualQuery, input: unknown, sampled: boolean): VirtualResult {
  const result = readObject(input, ["complete", "rows"]);
  if (result.complete === false) fail("incomplete", 422);
  if (result.complete !== true || !Array.isArray(result.rows)) invalid();
  const single = q.mode === "product" || q.mode === "latest";
  const limit = single ? 1 : q.mode === "range" ? q.limit : d.operation.limits.maxRows;
  if (result.rows.length > limit) fail("row_limit", 413);
  const max = q.mode === "product" ? Infinity : q.mode === "latest" ? Date.parse(q.at) : end(q);
  const min = single ? -Infinity : sampled && q.mode === "sample" ? floor(Date.parse(q.from), q.bucketMs) : Date.parse(q.from);
  const selected = sampled && q.mode === "sample" ? field(d, q) : undefined;
  let previous = -Infinity;
  let bytes = Buffer.byteLength('{"complete":true,"rows":[]}');
  for (const entry of result.rows) {
    const row = readObject(entry);
    if (typeof row.time !== "string") invalid();
    const ms = Date.parse(row.time);
    if (!Number.isFinite(ms) || new Date(ms).toISOString() !== row.time || ms < min || ms > max || ms <= previous) invalid();
    if (sampled && q.mode === "sample") checkSample(q, row, ms, selected?.uom);
    else {
      checkRow(d, row);
      if (q.mode === "product" && (entry as IUnsTable).columns.productId?.value !== q.productId) invalid();
    }
    bytes += Buffer.byteLength(JSON.stringify(row)) + (previous === -Infinity ? 0 : 1);
    if (bytes > d.operation.limits.maxBytes) fail("byte_limit", 413);
    previous = ms;
  }
  return { complete: true, rows: result.rows };
}
export function validateVirtualResult(d: VirtualDefinition, query: unknown, input: unknown): VirtualResult {
  return checked(d, validateVirtualQuery(d, query), input, true);
}

/** Sample only inside the requested window. Nulls do not count towards Avg.
 * An empty bucket has no row. A bucket of explicit nulls has a null value. */
function sampleRows(d: VirtualDefinition, q: Extract<VirtualQuery, { mode: "sample" }>, rows: VirtualRow[]): VirtualSample[] {
  const { uom } = field(d, q);
  const samples: VirtualSample[] = [];
  let bucket = -Infinity,
    count = 0,
    sum = 0,
    min: number | null = null,
    max: number | null = null,
    last: number | null = null;
  function flush() {
    if (bucket === -Infinity) return;
    const values: Record<VirtualAggregate, number | null> = { last, avg: count ? sum / count : null, min, max, sum: count ? sum : null };
    samples.push({
      time: new Date(bucket).toISOString() as ISO8601,
      value: values[q.aggregate],
      ...(uom ? { uom } : {}),
      ...(q.envelope ? { min, max } : {}),
    });
  }
  for (const row of rows) {
    const current = floor(Date.parse(row.time), q.bucketMs);
    if (current !== bucket) {
      flush();
      bucket = current;
      count = 0;
      sum = 0;
      min = max = null;
    }
    last = (q.column ? (row as IUnsTable).columns[q.column]!.value : (row as IUnsData).value) as number | null;
    if (last !== null) {
      count++;
      sum += last;
      min = min === null ? last : Math.min(min, last);
      max = max === null ? last : Math.max(max, last);
    }
  }
  flush();
  return samples;
}

/** Provider half. Only call after authorization of this exact request. */
export async function executeVirtualRead(
  d: VirtualDefinition,
  query: unknown,
  handler: VirtualHandler,
  signal?: AbortSignal,
): Promise<VirtualResult> {
  const q = validateVirtualQuery(d, query);
  const deadline = AbortSignal.timeout(d.operation.limits.timeoutMs);
  const abort = signal ? AbortSignal.any([signal, deadline]) : deadline;
  const error = () => new VirtualReadError(deadline.aborted ? "virtual_timeout" : "virtual_cancelled", deadline.aborted ? 504 : 499);
  if (abort.aborted) throw error();
  let cancel: () => void;
  const interrupted = new Promise<never>((_, reject) => {
    cancel = () => reject(error());
    abort.addEventListener("abort", cancel, { once: true });
  });
  try {
    const source = await Promise.race([handler({ definition: structuredClone(d), query: structuredClone(q), signal: abort }), interrupted]);
    if (abort.aborted) throw error();
    const raw = checked(d, q, source, false);
    return q.mode === "sample" ? checked(d, q, { complete: true, rows: sampleRows(d, q, raw.rows as VirtualRow[]) }, true) : raw;
  } finally {
    abort.removeEventListener("abort", cancel!);
  }
}
