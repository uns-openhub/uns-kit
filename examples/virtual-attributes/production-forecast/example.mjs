import { deriveConfiguredUnsAccess, parseConfiguredServiceAccessDeclaration } from "@uns-kit/core/runtime/configured-service-access.js";
import { bindVirtualAttributes } from "@uns-kit/core/runtime/virtual-attributes.js";
import { executeVirtualRead } from "@uns-kit/core/runtime/virtual-read.js";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { DatabaseSync } from "node:sqlite";
import { pathToFileURL } from "node:url";

// Only the provider knows the business schema. No connection to QuestDB.
const db = new DatabaseSync(":memory:");
db.exec("CREATE TABLE plan (at TEXT PRIMARY KEY, kw REAL, stopped INTEGER NOT NULL)");
const insert = db.prepare("INSERT INTO plan VALUES (?, ?, ?)");
for (const [time, kw, stopped] of [
  ["08:00", 40, 0],
  ["08:15", 42.5, 0],
  ["08:30", 0, 1],
  ["08:45", null, 0],
])
  insert.run("2026-12-15T" + time + ":00.000Z", kw, stopped);
export function forecast({ query, signal }) {
  signal.throwIfAborted();
  const records =
    query.mode === "latest"
      ? db.prepare("SELECT * FROM plan WHERE at <= ? ORDER BY at DESC LIMIT 1").all(query.at)
      : db
          .prepare("SELECT * FROM plan WHERE at >= ? AND at <= ? ORDER BY at")
          .all(query.from, new Date(Date.parse(query.to) - (query.toExclusive ? 1 : 0)).toISOString());
  return {
    complete: true,
    rows: records.map((row) => ({
      time: row.at,
      columns: {
        plannedPower: { type: "double", value: row.kw, uom: "kW" },
        isStoppage: { type: "boolean", value: Boolean(row.stopped) },
      },
    })),
  };
}
const pkg = JSON.parse(readFileSync(new URL("./package.json", import.meta.url)));
const declaration = parseConfiguredServiceAccessDeclaration(pkg.unsDatahub.serviceAccess);
const manifest = declaration.virtualAttributes;

export function register(api, config) {
  return api.registerVirtualAttributes({ manifest, configuration: config.virtualAttributes, handlers: { forecast } });
}

if (process.argv[1] && pathToFileURL(process.argv[1]).href === import.meta.url) {
  // Exercise the data function locally. Controller validates rights before managed dispatch.
  const config = JSON.parse(readFileSync(new URL("./config-example.json", import.meta.url)));
  assert.deepEqual(deriveConfiguredUnsAccess(declaration, config).policy, { scopes: [], accessRules: [] });
  const [definition] = bindVirtualAttributes(pkg.name, manifest, config.virtualAttributes);
  const read = (query) => executeVirtualRead(definition, query, forecast);

  const from = "2026-12-15T08:00:00.000Z",
    to = "2026-12-15T08:59:59.999Z";
  const current = await read({ mode: "latest", at: "2026-12-15T08:10:00.000Z" });
  assert.equal(current.rows[0].columns.plannedPower.value, 40);
  const raw = await read({ mode: "range", from, to, limit: 4 });
  assert.deepEqual(
    raw.rows.map((r) => r.columns.isStoppage.value),
    [false, false, true, false],
  );
  assert.deepEqual(
    raw.rows.map((r) => r.columns.plannedPower.value),
    [40, 42.5, 0, null],
  );
  const request = { mode: "sample", column: "plannedPower", from, to, aggregate: "avg", bucketMs: 1800000, envelope: true };
  const result = await read(request);
  assert.deepEqual(
    result.rows.map((r) => r.value),
    [41.25, 0],
  );
  await assert.rejects(read({ ...request, column: "isStoppage" }), /column_unsupported/);
  console.log(JSON.stringify({ request, result }, null, 2));
  db.close();
}
