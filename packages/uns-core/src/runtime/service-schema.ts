import { createHash } from "node:crypto";
import { z } from "zod";

export const SERVICE_SCHEMA_FILE = "src/service-schema.json";
export const SERVICE_SCHEMA_CONTRACT_VERSION = "service-schema-contract/v1";
export const SERVICE_SCHEMA_MAX_BYTES = 256 * 1024;

const key = /^[a-z0-9]+(?:-[a-z0-9]+)*(?:\.[a-z0-9]+(?:-[a-z0-9]+)*)*$/;
const unit = /^[a-z0-9]+(?:-[a-z0-9]+)*\/[a-z0-9]+(?:-[a-z0-9]+)*$/;
const text = (max: number) => z.string().trim().min(1).max(max);
const declaration = z.strictObject({
  contractVersion: z.literal(SERVICE_SCHEMA_CONTRACT_VERSION),
  schemaId: text(160).regex(key),
  schemaVersion: text(80),
  namespaceTemplates: z.array(text(240)).max(32).optional(),
  definitions: z.array(z.strictObject({
    definitionKind: z.enum(["attribute", "object_type", "relationship", "measurement_unit",
      "state", "event_type", "action", "view", "navigation", "policy"]),
    definitionKey: text(200),
    content: z.custom<Record<string, unknown>>(value =>
      !!value && typeof value === "object" && !Array.isArray(value)),
  })).min(1).max(100),
});
const identity = z.strictObject({
  processName: text(160), processVersion: text(80),
  instanceName: text(160).optional(), controllerName: text(160).optional(),
});
export type ServiceSchemaDeclaration = z.infer<typeof declaration>;
export type ServiceSchemaIdentity = z.infer<typeof identity>;
export type ServiceSchemaContract = ServiceSchemaDeclaration & { service: ServiceSchemaIdentity; digest: string };

const forbidden = new Set(["sql", "script", "scripts", "migration", "migrations", "remoteui",
  "executable", "command", "commands", "password", "token", "secret", "privatekey", "credential",
  "credentials", "proto", "constructor", "prototype"]);

function checkJson(value: unknown, depth: number): void {
  if (depth > 20) throw Error("Service schema nesting exceeds 20.");
  if (value === null || typeof value === "boolean" || typeof value === "string" || Number.isFinite(value)) return;
  if (Array.isArray(value)) {
    for (const item of value) checkJson(item, depth + 1);
    return;
  }
  if (typeof value !== "object" || ![Object.prototype, null].includes(Object.getPrototypeOf(value))) {
    throw Error("Service schema requires plain JSON.");
  }
  for (const [name, child] of Object.entries(value)) {
    if (forbidden.has(name.toLowerCase().replace(/[-_]/g, ""))) throw Error("Forbidden service schema field.");
    checkJson(child, depth + 1);
  }
}

function bounded(value: unknown) {
  if (Buffer.byteLength(JSON.stringify(value)) > SERVICE_SCHEMA_MAX_BYTES) throw Error("Service schema exceeds 256 KiB.");
}

export function parseServiceSchema(input: unknown): ServiceSchemaDeclaration {
  const result = declaration.safeParse(input);
  if (!result.success) throw Error("Invalid service schema at /" + result.error.issues[0]?.path.join("/"));
  const { definitions, namespaceTemplates, ...header } = result.data;
  const seen = new Set<string>();
  for (const [i, def] of definitions.entries()) {
    const pattern = def.definitionKind === "measurement_unit" ? unit : key;
    if (!pattern.test(def.definitionKey)) throw Error("Invalid definition key at index " + i);
    const id = def.definitionKind + ":" + def.definitionKey;
    if (seen.has(id)) throw Error("Duplicate service definition at index " + i);
    seen.add(id);
    checkJson(def.content, 0);
  }
  definitions.sort((a, b) => a.definitionKind.localeCompare(b.definitionKind) || a.definitionKey.localeCompare(b.definitionKey));
  const parsed = { ...header, definitions, ...(namespaceTemplates?.length
    ? { namespaceTemplates: [...new Set(namespaceTemplates)].sort() } : {}) };
  bounded(parsed);
  return structuredClone(parsed);
}

// v1 matches the Controller's semantic definition serialization, including array order.
function canonical(value: unknown): string {
  if (Array.isArray(value)) return "[" + value.map(canonical).join(",") + "]";
  if (value && typeof value === "object") {
    return "{" + Object.entries(value).sort(([a],[b]) => a.localeCompare(b))
      .map(([k,v]) => JSON.stringify(k) + ":" + canonical(v)).join(",") + "}";
  }
  return JSON.stringify(value);
}

export function buildServiceSchemaContract(input: unknown, service: ServiceSchemaIdentity): ServiceSchemaContract {
  const parsed = identity.safeParse(service);
  if (!parsed.success) throw Error("Invalid service schema identity.");
  const { processName, processVersion, instanceName, controllerName } = parsed.data;
  const unsigned = { ...parseServiceSchema(input), service: {
    processName, processVersion, ...(instanceName ? { instanceName } : {}), ...(controllerName ? { controllerName } : {}),
  } };
  const digest = "sha256:" + createHash("sha256").update(canonical(unsigned)).digest("hex");
  const contract = { ...unsigned, digest };
  bounded(contract);
  return contract;
}

// Use the running process's already normalized prefix, including its trailing slash.
export function serviceSchemaOffer(input: unknown, processStatusTopic: string, instanceName: string) {
  const match = /^uns-infra\/[a-zA-Z0-9_-]+\/([a-zA-Z0-9_.-]+)\/([a-zA-Z0-9_.-]+)\/$/.exec(processStatusTopic);
  if (!match || !/^[a-zA-Z0-9_.-]+$/.test(instanceName)) throw Error("Invalid schema topic identity.");
  const contract = buildServiceSchemaContract(input, { processVersion: match[1]!, processName: match[2]!, instanceName });
  return { topic: processStatusTopic + instanceName + "/schema-contract", payload: JSON.stringify(contract) };
}
