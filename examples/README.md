## Archive scalar measurements

[Store changes with periodic confirmations](archive-on-change/README.md) for a live gauge or telemetry table while keeping every event and counter reading.

## Choose an API

| Consumer | Use | Installed example |
| --- | --- | --- |
| A caller submitting a forecast or managing a service | Service route with its own grants | `service-api/receive-forecast` |
| A partner finding and exporting a documented dataset | Data Catalog offer with an approved publication | `data-catalog/production-plan` |
| A user reading or plotting a computed UNS attribute | On-demand Data or Table provider | `virtual-attributes/calculated-temperature` and `virtual-attributes/production-forecast` |
| A user inspecting one product by identity | Current Table snapshot | [Product details](product-trace/README.md#read-the-current-order-for-a-selected-product) |

Find all four projects in `node_modules/@uns-kit/core/dist/runtime/api-examples/`.
Run `node example.mjs` in a copied example with the SDK installed.
A service route, a Catalog offer and a virtual attribute each need a separate declaration and authorization.

## Virtual attributes v1

For regularly spaced Data or Table rows, declare the optional operation field `expectedIntervalMs` in the package manifest. The forecast example uses 900000 for 15 minutes. Explore uses it for line gaps. It does not schedule collection, change query buckets or fill missing values. Omit it for irregular data. Upgrade the Controller and other definition readers before publishing this field because older schemas are strict.

Use an API proxy from a managed launch. Register a provider once with
`await api.registerVirtualAttributes({ manifest: pkg.unsDatahub.serviceAccess.virtualAttributes, configuration: config.virtualAttributes, handlers })`.
Use service access protocol 2 with an empty `requirements` array for a provider
that computes values locally or reads its own database. This binds the reviewed
package and instance to its launch without granting UNS reads. Declare each
background UNS read separately when a calculation needs it.
See the examples for the operation IDs and matching handler names. The manifest
describes supported shapes and limits. The reviewed instance configuration
binds stable attribute IDs to exact topics and operations. A package upgrade
or new launch does not authorize a new topic.

Only definition and availability announcements go over MQTT. The SDK binds
them to the current launch and refreshes the 30-second availability lease
every ten seconds and on reconnect. A current authenticated Controller route
is required separately. Never put payloads, samples, request parameters,
addresses, SQL or credentials into discovery. No observation or QuestDB
mapping is created for a virtual attribute.

Read through the normal data API. The provider accepts only a short-lived,
single-use signed delegation for the exact read on this launch. Never use a
caller's bearer or the provider's source credentials as this delegation.
Any other source access needs its own review. Use the existing Service access
examples for that. There is no automatic conversion between these three APIs.

Handlers receive `{ definition, query, signal }`. Honor cancellation and
return `{ complete: true, rows }` only for complete windows. The example
handlers return bounded, strictly increasing, typed UNS rows. Latest means
at or before the supplied query instant. A range includes both endpoints
unless `toExclusive` is set. Use millisecond UTC times for rows. Empty rows
are valid, a null Data value needs its declared `valueType`, and a Table
must contain every declared column with its type and unit.

For sampling, return the original rows in the bounded window. The SDK
aggregates by UTC bucket and selected numeric column, ignores nulls in Avg
and leaves gaps empty. The reader resolves a requested point count into
a bucket width. Unsupported operations and excessive ranges, counts, or
serialized sizes fail explicitly. A handler that cannot return complete
coverage must set `complete: false`. Availability never proves completeness.

## Product traceability and service schema

[Follow a coil through two visits and a split](product-trace/README.md).
The offline example includes a service schema, a partial transfer, replay and a planned output.

## Configuration-specific service metadata

[Instance descriptions](instance-description/README.md) shows how to publish a public summary and endpoints per instance.
