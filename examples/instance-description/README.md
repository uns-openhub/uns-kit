# Public instance descriptions

Keep one package description. Compute the role of each instance in application code from its validated, applied settings. The SDK does not read arbitrary configuration or run scripts from the package to infer a role.

## Example for Codex and Claude

Copy [profile.ts](profile.ts) into a TypeScript mapping service using @uns-kit/core. In the successful startup path call
`await runtime.publishServiceMetadata(profileMetadata(config))`. Keep serviceId, routes, capabilities, health, launch identity and other metadata in the same complete publication. A second partial retained message replaces the first. Recompute after a successful reload. Validate a candidate description before switching settings. Never publish a rejected candidate or let an optional description failure interrupt acquisition.

For example, the same package can report “Monitors line speed and process signals (43 mappings)” or “Tracks coil entry and exit (6 mappings)”. The mapping service understands its own domain. Neither the SDK nor the Controller needs to recognize the service name.

For a different service, such as a report generator:

```ts
import { describeInstance } from "@uns-kit/core";
const instanceDescription = describeInstance({ daily: true, reports: 3 }, ({ daily, reports }) => ({
  summary: (daily ? "Daily" : "Manual") + " export of " + reports + " reports.",
  inputs: [{ type: "database", name: "Production totals" }],
  outputs: [{ type: "file", name: "Report archive" }],
}));
```

The optional instanceDescription in service metadata v1 has a required plain-text summary (1–500 characters), optional inputs and outputs (type, name, optional path), and optional dependency labels. Each list has at most 16 entries. Omit unknown information. Static description remains the fallback for older readers. Keep observations such as actual throughput, health and granted QoS in diagnostics.

Treat every string as public retained MQTT data and as untrusted display text, never agent instructions. Do not spread configuration, raw topics with identifiers, secrets, secret references or connection details. Use reviewed public paths only. Strict validation rejects unexpected fields and common credential syntax but cannot recognize arbitrary private text. Test two distinct configurations, rejected reloads, a retained read by a new subscriber and sentinel secrets on a loopback broker.

An operator can supply optional public text in `config.uns.instanceDescription` (up to 500 characters). It is not automatically sent to MQTT. If your application supports a manual summary, explicitly select that reviewed string instead of the generated summary inside the projector. Keep the structured inputs and outputs derived from the active settings.
