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
