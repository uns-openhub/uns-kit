import { z } from "zod";

import { prepareBusinessEvent } from "./business-event.js";

export const traceEventKind = "production.participation";
const id = z
  .string()
  .min(1)
  .max(128)
  .regex(/^[^\x00-\x1f\x7f]+$/)
  .refine((v) => v === v.trim());
const scope = z
  .string()
  .max(120)
  .regex(/^[A-Za-z0-9][A-Za-z0-9._-]*$/);
const count = z.int().positive();

// One stable slot per participation. A correction can change the product,
// role or sequence without inventing a second business event.
export const traceParticipation = z
  .strictObject({
    assetRef: id,
    operationId: id,
    productType: scope,
    productId: id,
    sequence: z.int().nonnegative(),
    role: z.enum(["visit", "input", "output", "planned"]),
    expectedInputs: count.optional(),
    expectedOutputs: count.optional(),
  })
  .refine((row) =>
    row.role === "input" || row.role === "output"
      ? row.expectedInputs !== undefined && row.expectedOutputs !== undefined
      : row.expectedInputs === undefined && row.expectedOutputs === undefined,
  );

type Participation = z.infer<typeof traceParticipation>;
export function prepareTraceEvent(
  input: Participation & {
    source: string;
    slot: string;
    occurredAt: Date;
    dataGroup?: string;
  },
) {
  const { source, slot, occurredAt, dataGroup = "product_trace", ...fields } = input;
  const row = traceParticipation.parse(fields);
  return prepareBusinessEvent({
    source: scope.parse(source),
    kind: traceEventKind,
    key: [row.operationId, id.parse(slot)],
    occurredAt,
    dataGroup,
    columns: {
      asset_ref: { type: "string", value: row.assetRef },
      operation_id: { type: "string", value: row.operationId },
      product_type: { type: "string", value: row.productType },
      product_id: { type: "string", value: row.productId },
      step_no: { type: "long", value: row.sequence },
      participation: { type: "string", value: row.role },
      expected_input_count: { type: "long", value: row.expectedInputs ?? null },
      expected_output_count: { type: "long", value: row.expectedOutputs ?? null },
    },
  });
}
