import { z } from "zod";

// MQTT metadata is retained. Accept a small public projection, never a config bag.
const publicText = (limit: number) => z.string().trim().min(1).max(limit)
  .refine(text => !/[\p{Cc}\p{Cf}]|:\/\/|\$\{|infisical:|-----BEGIN |\b(?:password|token|secret|api[_-]?key)\s*[:=]|\bbearer\s/iu.test(text));
const endpoint = z.strictObject({
  type: z.string().regex(/^[a-z][a-z0-9-]{0,31}$/),
  name: publicText(100),
  path: publicText(256).refine(path => !/[?#@+\\]/.test(path)).optional(),
});
export const instanceDescriptionSchema = z.strictObject({
  summary: publicText(500),
  inputs: z.array(endpoint).max(16).optional(),
  outputs: z.array(endpoint).max(16).optional(),
  dependencies: z.array(publicText(80)).max(16).optional(),
});

export type InstanceDescription = z.infer<typeof instanceDescriptionSchema>;

/** Project the validated, active settings into public service metadata. */
export function describeInstance<T>(active: T, project: (active: T) => InstanceDescription): InstanceDescription {
  try {
    const result = instanceDescriptionSchema.safeParse(project(active));
    if (result.success) return result.data;
  } catch {
    // A projector or validator error may contain confidential input.
  }
  throw new Error("Invalid public instance description.");
}
