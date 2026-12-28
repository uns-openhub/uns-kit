import { describeInstance, type UnsServiceMetadataInput } from "@uns-kit/core";

// Only the public subset of an already validated mapping profile is needed.
type Settings = {
  kepware: {
    qos1Input?: unknown;
    profile: {
      uns?: { dataGroup: string; expectedIntervalMs?: number };
      outputNamespace: string;
      mappings: ReadonlyArray<{ outputTopic: string; archive?: { mode: string; heartbeatSeconds?: number } }>;
    };
  };
  output?: { publishQueue?: { mode?: string; enabled?: boolean } };
};

export function profileMetadata(settings: Settings): UnsServiceMetadataInput {
  return {
    serviceId: "kepware2uns",
    kind: "service",
    description: "Maps Kepware data to UNS attributes.",
    instanceId: process.env.RTT_INSTANCE_ID,
    controller: { name: process.env.UNS_CONTROLLER_NAME },
    instanceDescription: describeInstance(settings, ({ kepware, output }) => {
      const { mappings, uns, outputNamespace } = kepware.profile;
      const name = uns?.dataGroup ?? "UNS";
      const changed = mappings.filter(m => m.archive?.mode === "onChange");
      const always = mappings.filter(m => m.archive?.mode === "always").length;
      const periods = new Set(changed.map(m => m.archive?.heartbeatSeconds));
      const heartbeat = periods.size === 1 ? changed[0]?.archive?.heartbeatSeconds : undefined;
      const queue = output?.publishQueue;
      const fields = new Set(mappings.map(m => m.outputTopic.split("/").pop()));
      const coils = fields.has("coil-id-entry") && fields.has("coil-id-exit");
      const samples = mappings.some(m => m.outputTopic.endsWith("/speed") && m.archive?.mode === "always");
      const role = coils ? "Tracks coil entry and exit" : samples ? "Monitors line speed and process signals" : "Maps Kepware signals";
      return {
        summary: [
          role + " (" + mappings.length + " mappings).",
          uns?.expectedIntervalMs && "Expected interval " + uns.expectedIntervalMs + " ms.",
          always && "Every sample requested for " + always + ".",
          changed.length && "Changes requested for " + changed.length + ".",
          heartbeat && "Heartbeat " + heartbeat + " s.",
          kepware.qos1Input && "Persistent MQTT input, QoS 1.",
          queue?.mode === "durable" && queue.enabled !== false && "Durable output queue.",
        ].filter(Boolean).join(" "),
        inputs: [{ type: "mqtt", name: "Kepware" }],
        outputs: [{ type: "uns", name, path: outputNamespace }],
      };
    }),
  };
}
