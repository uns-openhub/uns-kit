import { z } from "zod";

import { operatorDigest, operatorJson } from "./operator-api.js";
import { type RuntimeRouteDeployment, runtimeRouteDeploymentSchema } from "./route-registration.js";

export const VIRTUAL_PROTOCOL = 1;
export const VIRTUAL_READ_PATH = "/api/uns-virtual/read";
export const VIRTUAL_JWT_TYPE = "uns-virtual-read+jwt";
export const VIRTUAL_JWT_AUDIENCE = "uns-virtual-provider";
export const VIRTUAL_LEASE_MS = 30_000;
export const VIRTUAL_MAX_BYTES = 4 * 1024 * 1024;
export const virtualDigest = operatorDigest;

export class VirtualReadError extends Error {
  constructor(
    public readonly code: string,
    public readonly status = 400,
  ) {
    super(code);
  }
}

const id = z
  .string()
  .max(120)
  .regex(/^[A-Za-z0-9][A-Za-z0-9._-]*$/);
const description = z.string().trim().min(1).max(512);
const unit = z
  .string()
  .min(1)
  .max(64)
  .regex(/^[^\x00-\x1f\x7f]+$/);
const columnKey = z
  .string()
  .max(100)
  .regex(/^[a-zA-Z][a-zA-Z0-9_]*$/)
  .refine((key) => !["prototype", "constructor", "time", "timestamp", "bucketTimestamp", "uom", "dataGroup"].includes(key));
const column = z
  .object({
    type: z.enum(["double", "int", "long", "float", "boolean", "string"]),
    description,
    uom: unit.optional(),
  })
  .strict();
const positive = z.number().int().positive();
const aggregate = z.enum(["last", "avg", "min", "max", "sum"]);
export type VirtualAggregate = z.infer<typeof aggregate>;
const base = {
  id,
  // Native cadence for chart gap detection. GraphQL Int is signed 32-bit.
  expectedIntervalMs: positive.max(2_147_483_647).optional(),
  description,
  reads: z.object({ latest: z.boolean(), range: z.boolean(), aggregates: z.array(aggregate).max(5) }).strict(),
  limits: z
    .object({
      maxRangeMs: positive.max(366 * 86400000),
      maxRows: positive.max(50_000),
      maxBytes: positive.min(128).max(VIRTUAL_MAX_BYTES),
      timeoutMs: positive.max(15_000),
    })
    .strict(),
};
const operation = z
  .discriminatedUnion("shape", [
    z.object({ ...base, shape: z.literal("Data"), valueType: z.enum(["number", "string"]), uom: unit.optional() }).strict(),
    z
      .object({
        ...base,
        shape: z.literal("Table"),
        product: z.object({ issuer: id, productType: id }).strict().optional(),
        columns: z.record(columnKey, column),
      })
      .strict(),
  ])
  .superRefine((item, ctx) => {
    const { latest, range, aggregates } = item.reads;
    if (item.shape === "Table" && item.product) {
      // One current snapshot. Never permit unkeyed reads or a time series fallback.
      if (
        latest ||
        range ||
        aggregates.length ||
        item.expectedIntervalMs !== undefined ||
        item.limits.maxRows !== 1 ||
        item.columns.productId?.type !== "string" ||
        item.columns.productId.uom !== undefined ||
        Object.keys(item.columns).length > 64
      )
        ctx.addIssue({ code: "custom", message: "Invalid virtual product lookup" });
      return;
    }
    const fields = item.shape === "Table" ? Object.values(item.columns) : [];
    const numeric = item.shape === "Data" ? item.valueType === "number" : fields.some((c) => c.type !== "boolean" && c.type !== "string");
    if (
      (item.shape === "Table" && (!fields.length || fields.length > 64)) ||
      (!latest && !range) ||
      (aggregates.length && (!range || !numeric)) ||
      new Set(aggregates).size !== aggregates.length
    )
      ctx.addIssue({ code: "custom", message: "Invalid virtual read capabilities" });
  });
export type VirtualOperation = z.infer<typeof operation>;
export const virtualTopicSchema = z
  .string()
  .max(512)
  .regex(/^[A-Za-z0-9-]+(?:\/[A-Za-z0-9-]+){2,31}$/)
  .refine((topic) => !topic.startsWith("uns-infra/"));
const binding = z.object({ id, topic: virtualTopicSchema, operationId: id }).strict();
const protocol = z.literal(VIRTUAL_PROTOCOL);
export const virtualManifestSchema = z
  .object({ protocol, operations: z.array(operation).min(1).max(32) })
  .strict()
  .refine((m) => new Set(m.operations.map((op) => op.id)).size === m.operations.length);
export const virtualConfigurationSchema = z.object({ protocol, attributes: z.array(binding).min(1).max(32) }).strict();
export const virtualDefinitionSchema = z.object({ protocol, provider: id, id, topic: virtualTopicSchema, operation }).strict();
export type VirtualDefinition = z.infer<typeof virtualDefinitionSchema>;
export const virtualDefinitionsSchema = z
  .array(virtualDefinitionSchema)
  .min(1)
  .max(32)
  .refine(
    (ds) =>
      new Set(ds.map((d) => d.id)).size === ds.length &&
      new Set(ds.map((d) => d.topic)).size === ds.length &&
      ds.every((a) => ds.every((b) => !a.topic.startsWith(b.topic + "/"))),
  );
/** Bind only reviewed operation IDs. A manifest is a capability, never a grant. */
export function bindVirtualAttributes(provider: string, manifest: unknown, config: unknown): VirtualDefinition[] {
  operatorJson(manifest);
  operatorJson(config);
  const { operations } = virtualManifestSchema.parse(manifest);
  const { attributes } = virtualConfigurationSchema.parse(config);
  const definitions = virtualDefinitionsSchema.parse(
    attributes.map(({ id, topic, operationId }) => ({
      protocol: VIRTUAL_PROTOCOL,
      provider,
      id,
      topic,
      operation: operations.find((op) => op.id === operationId),
    })),
  );
  operatorJson(definitions);
  return definitions;
}

const digest = z.string().regex(/^[a-f0-9]{64}$/);
const instant = z.number().int().nonnegative().max(8640000000000000);
const address = { protocol, deployment: runtimeRouteDeploymentSchema, definitionDigest: digest };
export const virtualAnnouncementSchema = z.discriminatedUnion("kind", [
  z.object({ ...address, kind: z.literal("definition"), definitions: virtualDefinitionsSchema }).strict(),
  z.object({ ...address, kind: z.literal("availability"), available: z.boolean(), issuedAt: instant, expiresAt: instant }).strict(),
]);
export type VirtualAnnouncement = z.infer<typeof virtualAnnouncementSchema>;
export const VIRTUAL_DISCOVERY_FILTER = "uns-infra/+/+/+/virtual-attributes/+/+";
export function virtualDiscoveryTopic(d: RuntimeRouteDeployment, kind: VirtualAnnouncement["kind"]): string {
  const part = (s: string) => id.parse(s);
  return [
    "uns-infra",
    part(d.rttNode),
    part(d.version),
    part(d.instanceId),
    "virtual-attributes",
    runtimeRouteDeploymentSchema.parse(d).launchId,
    kind,
  ].join("/");
}
/** MQTT is only a discovery hint. Receivers must also check current authenticated route ownership and reviewed bindings. */
export function parseVirtualAnnouncement(topic: string, raw: unknown, now = Date.now()): VirtualAnnouncement {
  operatorJson(raw);
  const a = virtualAnnouncementSchema.parse(raw);
  if (
    topic !== virtualDiscoveryTopic(a.deployment, a.kind) ||
    (a.kind === "definition"
      ? a.definitionDigest !== virtualDigest(a.definitions) || a.definitions.some((d) => d.provider !== a.deployment.rttNode)
      : a.issuedAt > now + 2000 || a.expiresAt <= now || a.expiresAt <= a.issuedAt || a.expiresAt - a.issuedAt > VIRTUAL_LEASE_MS)
  )
    throw new VirtualReadError("virtual_announcement_invalid");
  return a;
}

/** Non-retained, launch-specific metadata. Persist approved definitions at the owner.
 * Reannounce even on a quiet broker so a restarted Controller recovers without a read. */
export class VirtualDiscovery {
  private timer?: ReturnType<typeof setInterval>;
  private closed = false;
  private lastTick = -1;
  private readonly deployment: RuntimeRouteDeployment;
  private readonly definitions: VirtualDefinition[];
  constructor(
    deployment: RuntimeRouteDeployment,
    definitions: VirtualDefinition[],
    private readonly publish: (topic: string, payload: string, options: { qos: 1; retain: false }) => void,
    private readonly ready: () => boolean,
  ) {
    this.deployment = runtimeRouteDeploymentSchema.parse(deployment);
    this.definitions = virtualDefinitionsSchema.parse(definitions);
    this.message("definition");
  }
  private message(kind: VirtualAnnouncement["kind"], available = false) {
    const deployment = this.deployment;
    const topic = virtualDiscoveryTopic(deployment, kind);
    const common = { protocol: VIRTUAL_PROTOCOL, deployment, definitionDigest: virtualDigest(this.definitions) };
    const issuedAt = Math.max(Date.now(), this.lastTick + 1);
    const payload = parseVirtualAnnouncement(
      topic,
      kind === "definition"
        ? { ...common, kind, definitions: this.definitions }
        : { ...common, kind, issuedAt, expiresAt: issuedAt + VIRTUAL_LEASE_MS, available },
      issuedAt,
    );
    if (kind === "availability") this.lastTick = issuedAt;
    return { topic, json: operatorJson(payload) };
  }
  private send(kind: VirtualAnnouncement["kind"], available = false) {
    const { topic, json } = this.message(kind, available);
    this.publish(topic, json, { qos: 1, retain: false });
  }
  reconnect = () => {
    if (this.closed) return;
    this.send("definition");
    this.send("availability", this.ready());
  };
  start() {
    if (this.closed || this.timer) return;
    this.reconnect();
    this.timer = setInterval(() => {
      try {
        this.reconnect();
      } catch {
        /* Expire on a failed publication. */
      }
    }, VIRTUAL_LEASE_MS / 3);
    this.timer.unref();
  }
  stop() {
    if (this.closed) return;
    this.closed = true;
    clearInterval(this.timer);
    this.send("availability", false);
  }
}

export const virtualDelegationSchema = z
  .object({
    protocol,
    target: runtimeRouteDeploymentSchema,
    definitionDigest: digest,
    requestDigest: digest,
    jti: z.uuid(),
  })
  .strict();
export type VirtualDelegation = z.infer<typeof virtualDelegationSchema>;
