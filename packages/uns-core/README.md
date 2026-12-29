# @uns-kit/core

Core utilities and runtime building blocks for Unified Namespace (UNS) applications. The package bundles the process lifecycle manager, MQTT integrations, gRPC gateway helpers, configuration tooling, and shared type definitions that power the UNS ecosystem.

Note: Apps built with uns-kit are intended to be managed by the **UNS OpenHub controller**.

## Archive changes to a gauge or telemetry row

For raw Data and Table telemetry on the MQTT output, set `output.archive` to `{ "mode": "onChange", "heartbeatSeconds": 300 }`. For Data, set the trusted Archiver route to `publisher`. For Table, explicitly set `archive.mode` to `publisher` on a named `append` group in a compatible Archiver. Find a complete example and per-signal overrides in `dist/runtime/api-examples/archive-on-change/`. The default keeps every reading.

## Choose an API

| Consumer | Use | Installed example |
| --- | --- | --- |
| A caller submitting a forecast or managing a service | Service route with its own grants | `service-api/receive-forecast` |
| A partner finding and exporting a documented dataset | Data Catalog offer with an approved publication | `data-catalog/production-plan` |
| A user reading or plotting a computed UNS attribute | On-demand Data or Table provider | `virtual-attributes/calculated-temperature` and `virtual-attributes/production-forecast` |

Find all four projects in `node_modules/@uns-kit/core/dist/runtime/api-examples/`.
Run `node example.mjs` in a copied example with the SDK installed.
A service route, a Catalog offer and a virtual attribute each need a separate declaration and authorization.

## uns-kit in context

| Package | Description |
| --- | --- |
| [`@uns-kit/core`](https://github.com/uns-openhub/uns-kit/tree/master/packages/uns-core) | Base runtime (UnsProxyProcess, MQTT helpers, config tooling, gRPC gateway). |
| [`@uns-kit/api`](https://github.com/uns-openhub/uns-kit/tree/master/packages/uns-api) | Express plugin — HTTP endpoints, JWT/JWKS auth, Swagger, UNS metadata. |
| [`@uns-kit/cron`](https://github.com/uns-openhub/uns-kit/tree/master/packages/uns-cron) | Cron-driven scheduler that emits UNS events on a fixed cadence. |
| [`@uns-kit/cli`](https://github.com/uns-openhub/uns-kit/tree/master/packages/uns-cli) | CLI for scaffolding new UNS applications. |

## Installation

```bash
pnpm add @uns-kit/core
# or
npm install @uns-kit/core
```

## Key concepts

- **UnsProxyProcess** — the central runtime class. It manages the MQTT connection, plugin lifecycle, and the instance status topic. Plugins (`@uns-kit/api`, `@uns-kit/cron`) augment it with domain-specific proxy factories.
- **UnsProxy** — base class extended by all plugin proxies. Tracks produced topics, API endpoints, and catch-all mappings; re-publishes them to the controller on a 60-second cadence.
- **ConfigFile** — loads and validates `config.json` at startup. On a real server this file is provided by the UNS OpenHub controller; in development you maintain it yourself.
- **MQTT helpers** — resilient publishers, topic builders, throttled queues, and handover support.
- **gRPC gateway** — infrastructure to bridge Python workers into the UNS message fabric.

## Optional retained stores (3.0.45)

Applications can explicitly declare stable opaque resources for reviewed
same-host adoption, offline backup and recovery. Import the shared contract from
`@uns-kit/core/runtime/retained-store.js`; hold its store lease before opening
payload writers. Ordinary applications retain their existing behavior.

Read the [bundled guide](dist/runtime/retained-store-guide.md) and manifests in
`dist/runtime/retained-store-examples/`, or the
[source guide](https://github.com/uns-openhub/uns-kit/blob/master/docs/retained-store-adoption.md).
Runtime mounts, Controller orchestration and helper releases must also support
the declared capability. The SDK version alone grants no permissions and does
not move data, enable queues or change the handover protocol.

## Basic usage

```ts
import UnsProxyProcess from "@uns-kit/core/uns/uns-proxy-process";
import { ConfigFile } from "@uns-kit/core";

const config = await ConfigFile.loadConfig();

// Connect to MQTT broker; processName identifies this service in the controller.
const proc = new UnsProxyProcess(config.infra.host!, { processName: config.uns.processName });
```

Publish retained service metadata when a runtime should be discoverable by the
controller as a core service, addon, or built-in capability:

```ts
await proc.publishServiceMetadata({
  serviceId: "uns-bridge-mqtt",
  kind: "addon",
  addonId: "uns-bridge-mqtt",
  capabilities: ["mqtt-source-browser", "runtime-mappings"],
  apiRoutes: [
    {
      path: "/api/system/bridge/mqtt/runtime/service/bridge/health",
      kind: "health",
    },
  ],
});
```

The metadata is retained on
`uns-infra/<package>/<version>/<processName>/service-metadata`. Controllers
combine this identity/capability payload with live process telemetry and route
health before marking a service healthy.

Extend it with plugins:

```ts
import "@uns-kit/api";
import "@uns-kit/cron";
import { type UnsProxyProcessWithApi } from "@uns-kit/api";
import { type UnsProxyProcessWithCron } from "@uns-kit/cron";

const proc = new UnsProxyProcess(config.infra.host!, { processName: config.uns.processName })
  as UnsProxyProcessWithApi & UnsProxyProcessWithCron;

const api  = await proc.createApiProxy("my-service", { jwtSecret: "CHANGEME" });
const cron = await proc.createCrontabProxy("*/5 * * * *", { event: "tick" });
```

## Datahub client (last value + history)

`UnsClient` provides a minimal REST client for the UNS OpenHub API, including batch last-value, single-topic catch-all history, and batch range endpoints. Use `ServiceTokenProvider` for Controller-managed services so credential rotation is picked up on every request. Declare requirements in `package.json.unsDatahub.serviceAccess` (SDK 3.0.49+ and an inline-capable Controller), or retain the compatible JSON file reference. Review the service's declared scopes and resource paths before Start; never cache a managed token at application startup.

Read the [source Service access walkthrough](https://github.com/uns-openhub/uns-kit/blob/master/docs/catalog-publication-access.md)
or bundled `@uns-kit/core/runtime/service-access-guide.md`. Complete background-reader
and catalog projects ship in `dist/runtime/service-access-examples/`. A background
reader uses its service identity only; a catalog operation also carries its caller's
identity. These API permissions do not create MQTT ACLs or SQL grants.

```ts
import { ServiceTokenProvider, UnsClient } from "@uns-kit/core";

const baseUrl = process.env.UNS_CONTROLLER_PUBLIC_BASE;
if (!baseUrl) throw new Error("Set the trusted Controller base URL.");
const client = new UnsClient(baseUrl, { tokenProvider: new ServiceTokenProvider() });

const values = await client.lastValue([
  "example/plant/line-1/motor/main/temperature",
  "example/plant/line-1/motor/main/status",
]);
// Process the values without logging private records.

const data = await client.getAttributeData("example/plant/line-1/motor/main/temperature", {
  from: "2026-05-07T11:17:01.157Z",
  to: "2026-05-07T11:22:01.157Z",
  aggregate: "last",
  dedupe: false,
});
const records = data?.toRecords();

const customData = await client.getData("/projects/project-name/path-to-data/data", {
  fromDate: "20260325",
});
const customResult = await customData.json();

const batchHistory = await client.history([
  "example/plant/line-1/motor/main/temperature",
  "example/plant/line-1/motor/main/status",
], {
  from: "2026-04-09T06:00:00Z",
  to: "2026-04-09T07:00:00Z",
  limit: 500,
});
// Process the bounded batch result.
```

## Sub-Asset Publishing

Sub-assets use the same publish fields as normal assets. Set `topic` to the full
parent asset path and set `asset` to the leaf sub-asset:

```ts
await proxy.publishMqttMessage({
  topic: "sij/acroni/jek/pp/",
  asset: "furnace-1",
  objectType: "material",
  objectId: "main",
  attributes: {
    attribute: "daily-production",
    data: {
      time: new Date().toISOString(),
      value: 42,
      uom: "t",
    },
  },
});
await proxy.flush();
```

This publishes
`sij/acroni/jek/pp/furnace-1/material/main/daily-production`. Consumers that
persist the existing QuestDB identity columns should store
`topic = "sij/acroni/jek/pp"` and `asset = "furnace-1"`. Do not use `dataGroup`
for sub-asset hierarchy; it is storage/routing metadata.

## Validity / Liveliness

UNS attributes can declare how the controller decides whether they are live or stale; in most apps this is primarily used to drive UI liveliness/activity indicators. In app-level modeling we use two modes only:

- `interval`: continuously refreshed values (stale after ~2× `expectedIntervalMs`)
- `lifecycle`: event-driven activity that stays active until a defined end value (`lifecycleEndValue`)

```ts
await proxy.publishMqttMessage({
  topic: "raw/data/",
  asset: "line-1",
  objectType: "motor",
  objectId: "main",
  attributes: {
    attribute: "status",
    data: { time: new Date().toISOString(), value: "RUNNING" },
    validityMode: "lifecycle",
    lifecycleEndValue: "STOPPED",
  },
});
await proxy.flush();
```

## Counter Attributes

Publish cumulative counters as raw counter state. Do not use producer-side
delta modes for new code; `MessageMode.Delta`, `MessageMode.Both`, and gRPC
`value_is_cumulative` are deprecated because producer memory is lost across
service restarts. Datahub history APIs should calculate delta/rate from
persisted rows.

For a `Data` attribute, mark the series directly:

```ts
await proxy.publishMqttMessage({
  topic: "raw/data/",
  asset: "line-1",
  objectType: "energy-resource",
  objectId: "main",
  attributes: {
    attribute: "active-energy-total",
    description: "Cumulative active energy counter",
    valueType: "number",
    presentationKind: "counter",
    defaultAggregation: "last",
    counterResetPolicy: "new-value",
    data: {
      time: new Date().toISOString(),
      value: 12345.6,
      uom: "kWh",
      dataGroup: "metering",
    },
  },
});
await proxy.flush();
```

For a `Table` attribute, keep the table as the source row and mark chartable
counter columns with `tableColumns`:

```ts
await proxy.publishMqttMessage({
  topic: "raw/data/",
  asset: "line-1",
  objectType: "energy-resource",
  objectId: "main",
  attributes: {
    attribute: "measurements",
    description: "Metering table",
    tableColumns: [
      {
        name: "active_energy_total",
        valueType: "number",
        presentationKind: "counter",
        defaultAggregation: "last",
        counterResetPolicy: "new-value",
      },
    ],
    table: {
      time: new Date().toISOString(),
      dataGroup: "metering",
      columns: {
        active_energy_total: { type: "double", value: 12345.6, uom: "kWh" },
        power: { type: "double", value: 42.1, uom: "kW" },
      },
    },
  },
});
await proxy.flush();
```

`dataGroup` is a storage/routing hint for consumers such as archivers. It is not
part of the UNS identity path and is not the same as `objectType`. For example,
an archiver may persist a `table` packet with `dataGroup: "metering"` into a
separate physical table family while the UNS path still comes from
`topic/asset/objectType/objectId/attribute`.

## High-throughput publishing

For higher publish rates, configure bounded parallel publishing instead of relying on a single in-flight broker callback:

```ts
const proxy = await proc.createUnsMqttProxy(config.infra.host!, "output", "force", true, {
  publishThrottlingDelay: 0,
  publishConcurrency: 16,
  maxPendingPublishes: 5000,
});
```

`publishMqttMessage()` resolves when a message is accepted into the local bounded publisher queue. Asynchronous broker publish failures are logged and emitted on the proxy `error` event.

If the bounded queue is full, `publishMessage()` / `publishMqttMessage()` reject before another message enters the worker channel. The limit covers requests awaiting worker acceptance plus accepted queued and in-flight publishes, so callers cannot create an unbounded main-thread backlog.

Use `await proxy.flush()` or `await proxy.drainPublishes()` before assuming all accepted messages have reached the broker. `await proxy.stop()` closes publish admission immediately and drains by default with a timeout; repeated `stop()` calls share the same result. Use `await proxy.stop({ drain: false })` only when dropping queued messages is acceptable. When a proxy belongs to `UnsProxyProcess`, call `await process.shutdown()` instead of stopping the proxy separately. Process shutdown attempts every cleanup and rejects with an `AggregateError` if any drain or stop fails.

When upgrading an existing application, read [`MIGRATIONS.md`](./MIGRATIONS.md)
and apply only the migrations whose version boundaries are crossed. The
`3.0.0` migration documents the MQTT table-column object contract, while the
`2.0.71` migration documents MQTT publish and shutdown ownership changes.

## Explicit scalar clears (3.0.41)

An opted-in publisher can send a typed `null` clear with its own timestamp.
Read the [generic contract and examples](https://github.com/uns-openhub/uns-kit/blob/master/docs/mqtt-null-data.md)
and the reader-first upgrade requirements in `MIGRATIONS.md`. Ordinary scalar
publications stay unchanged; no business meaning or universal exactly-once
guarantee is inferred by the SDK.

## State-preserving MQTT handover

Correlated-v2 MQTT handover in3.0.38 verifies a uniquely shared input boundary
before releasing the source, including a late subscriber that missed older
packets. Both peers need format3; mixed old/new formats refuse before freeze.
Retain semantic contracts, accepted-work drain and restart fences. Missing or
ambiguous overlap and unknown activation results stay blocked.
See the [protocol, example and limits](https://github.com/uns-openhub/uns-kit/blob/master/docs/mqtt-stateful-handover.md)
and the version-bounded3.0.38 entry in `MIGRATIONS.md`. This does not transfer
persistent queues or promise replay of broker losses.

## Optional configuration-owned process groups

Version3.0.29 adds optional shared contracts for immutable application-owned JSON
resources, reviewed journal generations and same-generation paired version upgrades.
Existing file groups and ordinary services need no migration. Applications validate
business resources; hosts enforce authenticated durable lifecycle operations.
See the [guide and example](https://github.com/uns-openhub/uns-kit/blob/master/docs/process-group-configuration-runtime.md)
and the3.0.29 entry in `MIGRATIONS.md`. Source preparation is not npm publication or
production activation.

## Sync UNS schema from the controller

`sync-uns-schema` fetches the canonical UNS dictionary and measurements from the controller REST API and refreshes local JSON files and generated TypeScript artifacts.

```bash
# Run inside a generated microservice project:
pnpm run sync-uns-schema

# The controller URL is read from config.json (uns.rest) automatically.
# You will be prompted for the bearer token if not set via env var.
```

Or with explicit options:

```bash
pnpm run sync-uns-schema --controller-url http://localhost:3200 --token <bearer-token>
```

**What it updates (inside a generated project):**
- `uns-dictionary.json`
- `uns-measurements.json`
- `src/uns/uns-dictionary.generated.ts`
- `src/uns/uns-measurements.generated.ts`

**Options:**

| Flag | Default | Description |
|---|---|---|
| `--controller-url` | from `config.json` `uns.rest` or `UNS_CONTROLLER_URL` | Controller base URL |
| `--token` | interactive prompt or `UNS_CONTROLLER_TOKEN` | Admin bearer token |
| `--status` | `active` | Dictionary filter: `active`, `draft`, `deprecated`, `all` |
| `--dry-run` | — | Report changes without writing |
| `--dictionary-only` | — | Skip measurements sync |
| `--measurements-only` | — | Skip dictionary sync |
| `--skip-generate` | — | Skip TS regeneration |
| `--project-root <dir>` | auto-detect | Target project root |

## Config schema generation

Edit `src/config/project.config.extension.ts` inside your project and run:

```bash
pnpm run generate-config-schema
```

This regenerates `config.schema.json` and `src/config/app-config.ts`, keeping editor completions and runtime types in sync with your config extensions.

## Infisical secret resolution

- Looks for `INFISICAL_TOKEN` / `INFISICAL_PERSONAL_TOKEN`, then `/run/secrets/infisical_token`.
- If unavailable, logs a warning and returns `default` (or `undefined` for `optional: true` secrets).
- Required secrets throw with the original error message when Infisical is unreachable.
- Call `resolveInfisicalConfig()` to inspect the resolved token/projectId/siteUrl.

## Development

```bash
pnpm run typecheck   # type-check sources
pnpm run build       # emit JS + declarations to dist/
```

## Business events v1

Use one stable UNS Table topic per event kind and partition access by area. Keep
source IDs in columns. A receipt, production step or inspection is one business
event even if an operator corrects it later.

```ts
import { prepareBusinessEvent } from "@uns-kit/core";
import { UnsPacket } from "@uns-kit/core/uns/uns-packet.js";

const event = prepareBusinessEvent({
  source: "warehouse-a", kind: "receipt", key: ["0007", "2"],
  occurredAt: new Date("2026-03-01T10:00:00Z"), dataGroup: "receipts",
  columns: {
    receipt_id: { type: "string", value: "0007" },
    line_no: { type: "long", value: 2 },
    weight: { type: "double", value: 120 },
  },
});
const table = event.table(1, new Date()); // first observation
const packet = await UnsPacket.unsPacketFromUnsMessage({ table });
```

- Use stable source, kind and ordered string keys. Keep source identifiers
  exact. Use lowercase snake_case names of up to 63 characters.
  Reserve archive metadata names such as `time` and `topic`. Use string, boolean, safe long or
  finite double values. Use explicit typed null for unknowns.
- Compare the fingerprint with the latest snapshot per businessId. It includes
  event time and typed columns, excluding observation time and storage group.
  Unchanged reads are a no-op. Each change, including a return to a previous
  value, increments event_revision. Publish a full snapshot on correction.
- Keep one writer with durable revision state and outbox. Persist both before
  sending. Retry the same message with QoS 1, retain false. PUBACK confirms
  broker acceptance only. Never reset revision counters on restart.
- table.time represents source time. observed_at records detection time in UTC.
  Multiple events may share a timestamp. Preserve table.eventId for deduplication
  (business_event_id plus revision). Archive both identity columns with time.
  Select highest revision per business_event_id before filtering on corrected
  timestamps. Do not treat a missing row as a deletion.
- Source adapters own schemas, linkage, read windows and reconciliation.
  Keep process telemetry separate. A business confirmation need not coincide
  with a physical sensor event.

Consumers can use `readBusinessEvent(table)` to check the v1 envelope, extract
the revision and get the application columns separately. Validate the expected
source, kind, access rights and application fields before using the payload.

## Minimal OpenHub schema and service definitions

A new service can start without any preinstalled business definitions.
OpenHub provides namespace addressing (path, asset, object type, object ID,
attribute), packet shapes, timestamps, types, units and schema review.
Specific equipment, products, lifecycle steps, relationships and business
events belong to the services or the tenant. A solution profile is optional
for this workflow. Existing platform definitions retain their ownership.

To offer reusable definitions, add an optional `src/service-schema.json`:

```json
{
  "contractVersion": "service-schema-contract/v1",
  "schemaId": "demo.meter",
  "schemaVersion": "1.0.0",
  "namespaceTemplates": ["{asset}/meter/main/power"],
  "definitions": [
    {
      "definitionKind": "attribute",
      "definitionKey": "meter.power",
      "content": { "description": "Power", "unit": "MW" }
    }
  ]
}
```

Keep the schema ID and definition keys stable. Increase the schema version
when definitions change. The schema version is independent of the software
release. Include the complete set on each revision. Omitted definitions can
be marked stale. Namespace templates describe intended placement. They do
not bind live assets or grant access.

`uns-kit pack` validates the declaration and stores the original JSON as a
checksummed source file. `verifyServicePackage(bytes).serviceSchema` exposes
the validated declaration if present. No service code runs during packing.
Keep deployment identities, credentials, scripts and queries out of this file.

At runtime use the same normalized status prefix and instance segment as
the service's existing metadata. For a TypeScript ESM project enable
`resolveJsonModule` and include the JSON in the build output.

```ts
import schema from "./service-schema.json" with { type: "json" };
import { serviceSchemaOffer } from "@uns-kit/core/runtime/service-schema.js";

const { topic, payload } = serviceSchemaOffer(
  schema, topicBuilder.getProcessStatusTopic(), instanceName
);
// With an authorized, connected MQTT.js client on the internal broker:
await client.publishAsync(topic, payload, { retain: true, qos: 1 });
```

The helper builds the instance-bound envelope and SHA-256 digest locally.
Only the explicit publish call sends data. The Controller checks the topic
identity and digest. A valid offer is an untrusted proposal requiring review
and Apply. The digest checks consistency and does not authenticate a sender.
Packet observations, config validation, and schema adoption are separate.

Limits are 100 definitions, 32 templates, 20 nesting levels in definition
content and 256 KiB for the complete envelope. Leave room for the runtime
identity and digest. Canonical keys use lowercase dotted names with hyphens,
or a quantity/unit pair such as `power/mw` for measurement units.

## Product traceability

Run the offline example from your service root with Node.js 24.

```sh
node node_modules/@uns-kit/core/dist/runtime/api-examples/product-trace/example.mjs
```

Import `buildProductTrace` from `@uns-kit/core`. Supply products, event steps,
confirmed or reviewed transformations and optional output plans for one tenant.
The helper uses the latest revision per source and business ID. It preserves
repeat visits and only exposes complete confirmed links in both directions.
Inspect `pending` for incomplete operations and `outputs(operationId)` for the
states `planned`, `produced`, `review` and `input-reference`. The adjacent README
and service-schema.json show how to declare a table and adapt the example.

## License

MIT © Aljoša Vister

## Configuration-specific service metadata

[Instance descriptions](../../examples/instance-description/README.md) shows how to publish a public summary and endpoints per instance.
