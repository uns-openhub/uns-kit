# Follow a coil through two visits and a split

Run `node example.mjs` with Node.js 24 and `@uns-kit/core` 3.0.75 or later.
The example uses fictional data and opens no network connections.

1. Copy `service-schema.json` into your service as `src/service-schema.json`.
   Adapt the table columns to your published rows. Run `uns-kit pack` in the
   service root and review the proposed definitions in Controller before applying.
   The example builds a runtime offer locally. Packaging alone needs no MQTT call.
2. Map authorized records for one tenant to products and steps. Keep IDs as
   strings. Assign a unique operation ID per visit, even on the same machine.
   Map each participation to its own stable source event ID. A correction reuses
   that ID with a higher revision. Replay of the same revision must be identical.
3. Build the operation manifest from confirmed production evidence. A plan can
   include extra outputs. Here B03 is only planned and has no predecessor.
   A missing confirmed output leaves the whole cut pending. A partner reference
   alone does not establish a merge. Use a confirmed multi-input operation for that.
4. Use timeline for visits, outgoing and incoming for one hop in either direction,
   and outputs to compare the plan with observed production. Rebuild the projection
   after corrections with current manifests and plans. Persistence, authorization
   and fetching measurements for a visit remain the caller's responsibility.

## Read the current order for a selected product

Run `node details.mjs` offline with `@uns-kit/core` 3.0.76 or later.
The example uses a fictional split into 16 coils on three orders. Each coil
has its own order. Keep leading zeros when reading both product and line IDs.

Declare `manifest` in `unsDatahub.serviceAccess.virtualAttributes` and
`configuration` in the instance's `virtualAttributes`. Register the handlers
with `await api.registerVirtualAttributes({ manifest, configuration, handlers })`.
One Table topic covers an issuer and product type. The required legacy limit
`maxRangeMs` is unused. Product lookups reject latest, range and sample.
Upgrade strict manifest readers and the authorizing host before enabling this
capability. Existing time series do not need a new declaration.

The host must check tenant, product access and the fields allowed for the caller
before delegating the exact request. Use separate reviewed topics for sensitive
fields such as customer names. The SDK validates the request and response,
while permission decisions belong to the host. Publish only definitions and
availability over MQTT. Do not retain product rows or send them in metadata.

Use the selected TraceProduct with `virtualProductRequest`. Resolve its ID
within the declared issuer and product type. Bind database parameters and
return the matched record's own ID. Use UTC read time for `time`. This is a
current snapshot, even for an old operation. Return zero rows for no record,
a null cell for a missing field, and an error for ambiguity or outages.
Keep the archived path available independently of this lookup.

## Archive a visit, split or assembly

Run `node assembly.mjs` offline with `@uns-kit/core` 3.0.77 or later. The motor and housing share number 001.
The product type distinguishes them. Pump 008 has two inputs. The planned pump
009 has no physical link. The correction replaces motor 001 with motor 002.

1. Register one Table attribute ending in `/trace-step` anywhere below your
   asset, e.g. `demo/factory/bench/production/main/trace-step`. Keep one
   issuer and one event format per topic. Use a separate table group for
   this format. Archive each revision with the business event ID and revision
   (or eventId), never with the timestamp alone.
2. Use `prepareTraceEvent` once per participant. Keep the operation ID unique
   within the source. Keep its time, topic, asset and participant slots stable.
   Use the same occurrence time for all participants. Supply a sequence local
   to each product. Give repeat visits separate operations. A visit needs no counts.
3. For a transformation, give every input and output the total confirmed input and
   output counts. Split unrelated transformations into separate operations.
   Plans use `planned` and do not count as visits or links. Missing or disagreeing
   evidence suppresses links. Persist revision numbers and the outbox atomically.
   Reuse a slot and increment its revision when correcting a participant.
4. For current details use the same source as issuer and the same productType in
   the virtual Table declaration. Give each separately authorized group its own
   topic. The system UI renders its description, field descriptions and units.
   History also works without a details service.
