import { deriveConfiguredUnsAccess, parseConfiguredServiceAccessDeclaration } from "@uns-kit/core/runtime/configured-service-access.js";
import { bindVirtualAttributes } from "@uns-kit/core/runtime/virtual-attributes.js";
import { executeVirtualRead } from "@uns-kit/core/runtime/virtual-read.js";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { pathToFileURL } from "node:url";

// A deterministic temperature for each quarter-hour instant. No publisher loop.
const interval = 900000;
export function calculate({ query, signal }) {
  signal.throwIfAborted();
  const latest = query.mode === "latest";
  const until = latest ? Date.parse(query.at) : Date.parse(query.to) - (query.toExclusive ? 1 : 0);
  const first = latest ? Math.floor(until / interval) : Math.ceil(Date.parse(query.from) / interval);
  const rows = [];
  for (let n = first; n * interval <= until; n++) {
    rows.push({ time: new Date(n * interval).toISOString(), value: 20 + (n % 4), uom: "°C" });
  }
  return { complete: true, rows };
}
const pkg = JSON.parse(readFileSync(new URL("./package.json", import.meta.url)));
const declaration = parseConfiguredServiceAccessDeclaration(pkg.unsDatahub.serviceAccess);
const manifest = declaration.virtualAttributes;

export function register(api, config) {
  return api.registerVirtualAttributes({ manifest, configuration: config.virtualAttributes, handlers: { calculate } });
}

if (process.argv[1] && pathToFileURL(process.argv[1]).href === import.meta.url) {
  // Exercise the data function locally. Controller validates rights before managed dispatch.
  const config = JSON.parse(readFileSync(new URL("./config-example.json", import.meta.url)));
  assert.deepEqual(deriveConfiguredUnsAccess(declaration, config).policy, { scopes: [], accessRules: [] });
  const [definition] = bindVirtualAttributes(pkg.name, manifest, config.virtualAttributes);
  const read = (query) => executeVirtualRead(definition, query, calculate);

  const from = "2026-12-15T08:00:00.000Z";
  const to = "2026-12-15T08:29:59.999Z";
  const request = { mode: "sample", from, to, aggregate: "avg", bucketMs: 1800000, envelope: true };
  const result = await read(request);
  assert.deepEqual(result.rows, [{ time: from, value: 20.5, uom: "°C", min: 20, max: 21 }]);
  assert.equal((await read({ mode: "latest", at: to })).rows[0].value, 21);
  await assert.rejects(read({ ...request, to: "2027-01-01T00:00:00Z" }), /window_invalid/);
  await assert.rejects(read({ ...request, aggregate: "sum" }), /aggregate_unsupported/);
  console.log(JSON.stringify({ request, result }, null, 2));
}
