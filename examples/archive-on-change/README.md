# Archive changes to a gauge

Start with [the example configuration](config.json.example). Merge its `output.archive` into the existing MQTT output. Keep your broker, login, TLS and project settings. Run `pnpm run generate-config-schema` in the updated TypeScript service to refresh editor completion for `config.json` and the generated config type.

Services should pass `mqttChannelParameters(resolveMqttChannel(config.infra, config.output))` to the output proxy. The proxy includes the request on scalar Data in raw publication mode. MQTT still receives every live reading.

```ts
const time = "2026-01-01T10:00:00.000Z";
await publisher.publishMqttMessage({
  topic: "example/plant/line/",
  asset: "drive",
  objectType: "motor",
  objectId: "01",
  attributes: [
    { attribute: "current", data: { time, value: 12, uom: "A", dataGroup: "gauges" } },
    { attribute: "starts", data: {
      time, value: 42, dataGroup: "counters", archive: { mode: "always" }
    } }
  ]
});
```

Use an ISO timestamp for `time`. For a mixed output, omit `output.archive` and set `archive: { mode: "onChange", heartbeatSeconds: 300 }` only inside the gauge's `data`. A per-signal request overrides the output default. The interval must be an integer from 1 to 86400 seconds.

## Enable the request on a trusted Archiver route

In `questdb.dataStorage` use a rule like this one. The Archiver ignores publisher requests by default. A direct route or group setting takes precedence over the request.

```json
{
  "topic": "example/plant/line/#",
  "tablePrefix": "demo",
  "archive": { "mode": "publisher" },
  "dataGroups": [
    { "name": "counters", "ingestMode": "append", "archive": { "mode": "always" } }
  ]
}
```

With 12 A at 10:00, 10:01 and 10:05, and 14 A at 10:06, expect rows at 10:00, 10:05 and 10:06. The clock restarts on a stored change. Silence produces no synthetic rows. Keep dense sampling for exact sample averages, counts, counters and process profiles. Keep events on a separate always-recorded route even if they have unique IDs.
