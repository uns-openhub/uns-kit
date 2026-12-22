import { createHash } from "node:crypto";

import { type IUnsTable, type IUnsTableColumns, isIOS8601Type } from "./uns-interfaces.js";

/** A source snapshot, before assigning the next durable revision. */
export interface BusinessEventInput {
  source: string;
  kind: string;
  /** Ordered source identifiers, always strings to preserve leading zeroes. */
  key: readonly string[];
  occurredAt: Date;
  dataGroup: string;
  columns: IUnsTableColumns;
}

const reserved = new Set([
  "event_schema",
  "business_event_id",
  "event_revision",
  "event_source",
  "event_kind",
  "observed_at",
  "event_id",
  "eventid",
  "time",
  "timestamp",
  "fulltopic",
  "lastseen",
  "deletedat",
  "stableentityid",
  "entitytypekey",
  "identityresolution",
  "identitytimebasis",
  "identitybindingrevision",
  "identitybindingdigest",
  "topic",
  "asset",
  "objecttype",
  "objectid",
  "attribute",
  "deleted",
  "constructor",
  "prototype",
]);
const digest = (value: unknown) => createHash("sha256").update(JSON.stringify(value)).digest("hex");
const present = (value: unknown) => typeof value === "string" && value.trim().length > 0 && value === value.trim();

function instant(date: Date) {
  const utc = date.toISOString();
  if (!isIOS8601Type(utc)) throw new Error("Invalid business event time");
  return utc;
}

function businessColumns(fields: IUnsTableColumns) {
  const columns: IUnsTableColumns = {};
  for (const name of Object.keys(fields).sort()) {
    if (!/^[a-z][a-z0-9_]{0,62}$/.test(name) || reserved.has(name)) throw new Error("Invalid business column: " + name);
    const { type, value, uom } = fields[name]!;
    if (
      !["string", "boolean", "long", "double"].includes(type) ||
      (value !== null && !(type === "long" ? Number.isSafeInteger(value) : type === "double" ? Number.isFinite(value) : typeof value === type)) ||
      (uom !== undefined && typeof uom !== "string")
    ) {
      throw new Error("Invalid business value: " + name);
    }
    columns[name] = Object.freeze({ type, value, ...(uom !== undefined ? { uom } : {}) });
  }
  return columns;
}

/**
 * UNS business event v1. Compare fingerprint with the last accepted snapshot
 * for this businessId. Persist the assigned revision and outbox atomically.
 */
export function prepareBusinessEvent(input: BusinessEventInput) {
  const { source, kind, key, dataGroup } = input;
  if (![source, kind, dataGroup].every(present) || !Array.isArray(key) || !key.length || !Array.from(key).every(present)) {
    throw new Error("Missing or noncanonical business event identity");
  }
  const time = instant(input.occurredAt);
  const businessId = digest(["business-event-v1", source, kind, key]);
  const columns = businessColumns(input.columns);
  const fingerprint = digest([businessId, time, columns]);
  return {
    businessId,
    fingerprint,
    table(revision: number, observedAt: Date): IUnsTable {
      if (!Number.isSafeInteger(revision) || revision < 1) throw new Error("Invalid business event revision");
      return {
        time,
        dataGroup,
        eventId: businessId + ":" + revision,
        columns: {
          event_schema: { type: "long", value: 1 },
          event_source: { type: "string", value: source },
          event_kind: { type: "string", value: kind },
          business_event_id: { type: "string", value: businessId },
          event_revision: { type: "long", value: revision },
          observed_at: { type: "string", value: instant(observedAt) },
          ...columns,
        },
      };
    },
  };
}

/** Validate the v1 envelope. Adapters still validate kind-specific columns and source authorization. */
export function readBusinessEvent(table: IUnsTable) {
  const { event_schema, event_source, event_kind, business_event_id, event_revision, observed_at, ...fields } = table.columns;
  const source = event_source?.value;
  const kind = event_kind?.value;
  const businessId = business_event_id?.value;
  const revision = event_revision?.value;
  const observed = observed_at?.value;
  if (
    event_schema?.type !== "long" ||
    event_schema.value !== 1 ||
    event_source?.type !== "string" ||
    typeof source !== "string" ||
    !present(source) ||
    event_kind?.type !== "string" ||
    typeof kind !== "string" ||
    !present(kind) ||
    business_event_id?.type !== "string" ||
    typeof businessId !== "string" ||
    !/^[0-9a-f]{64}$/.test(businessId) ||
    event_revision?.type !== "long" ||
    typeof revision !== "number" ||
    !Number.isSafeInteger(revision) ||
    revision < 1 ||
    table.eventId !== businessId + ":" + revision ||
    table.deleted ||
    !present(table.dataGroup) ||
    observed_at?.type !== "string" ||
    typeof observed !== "string" ||
    instant(new Date(observed)) !== observed ||
    instant(new Date(table.time)) !== table.time
  )
    throw new Error("Invalid business event v1 envelope");
  return { source, kind, businessId, revision, occurredAt: new Date(table.time), observedAt: new Date(observed), columns: businessColumns(fields) };
}
