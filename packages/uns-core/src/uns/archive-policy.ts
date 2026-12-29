import { z } from "zod";

/** A producer requests a storage policy. Live delivery is never filtered. */
export const archivePolicySchema = z.discriminatedUnion("mode", [
  z.strictObject({
    mode: z.literal("always").describe("Store every sample, including unchanged values."),
  }),
  z.strictObject({
    mode: z.literal("onChange").describe("Store the first sample, changes and periodic confirmations."),
    heartbeatSeconds: z.number().int().min(1).max(86400).describe(
      "Write the first actual sample at or after this many seconds since the last write (1 to 86400). No data is invented during outages.",
    ),
  }),
]).describe("Optional storage policy for scalar readings and telemetry rows. Does not reduce MQTT traffic. Requires Archiver support.");

export type ArchivePolicy = z.infer<typeof archivePolicySchema>;
