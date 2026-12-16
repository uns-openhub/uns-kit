import { buildApiInteractionTopicPath, buildServiceApiInteractions, registerApiCatalog } from "@uns-kit/api";
import { UnsTopicMatcher } from "@uns-kit/core/uns/uns-topic-matcher.js";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { pathToFileURL } from "node:url";

export function service(config, save) {
  const schema = {
    type: "object",
    additionalProperties: false,
    required: ["time", "power"],
    properties: {
      time: { type: "string", format: "date-time" },
      power: { type: "number", minimum: 0, maximum: config.maxPower },
    },
  };
  return {
    topic: "example/plant/line-1",
    asset: "furnace",
    objectType: "schedule",
    objectId: "main",
    attribute: "receive",
    description: "Accept a planned load in kW at a UTC instant.",
    method: "POST",
    requestBody: { required: true, contentType: "application/json", schema },
    handler: async ({ req, res }) => {
      const body = req.body;
      if (
        !body ||
        Object.keys(body).length !== 2 ||
        typeof body.time !== "string" ||
        !Number.isFinite(Date.parse(body.time)) ||
        new Date(body.time).toISOString() !== body.time ||
        !Number.isFinite(body.power) ||
        body.power < 0 ||
        body.power > config.maxPower
      )
        return res.status(400).json({ error: "Invalid time or power" });
      await save({ time: body.time, power: body.power });
      return res.status(202).json({ accepted: true });
    },
  };
}

// A managed proxy must be configured with Controller JWKS and enforce the caller's route grants.
export function register(api, config, save) {
  return registerApiCatalog(api, { serviceApis: { receive: service(config, save) }, context: undefined });
}

if (process.argv[1] && pathToFileURL(process.argv[1]).href === import.meta.url) {
  const config = JSON.parse(readFileSync(new URL("./config-example.json", import.meta.url)));

  const saved = [];
  const { receive } = buildServiceApiInteractions("line-1", { receive: service(config, (row) => saved.push(row)) });
  assert.equal(receive.registryTopic, "service-endpoints");
  assert.equal(receive.routeOnly, true);
  const scope = buildApiInteractionTopicPath(receive);
  // Offline simulation of accessRules from a verified caller. Never take rules from a request body.
  const call = (rules, body) => {
    if (!rules.some((rule) => UnsTopicMatcher.matches(rule, scope))) return { status: 403 };
    const res = {
      status(code) {
        return { json: (value) => ({ status: code, value }) };
      },
    };
    return receive.handler({ req: { body }, res });
  };
  const request = { time: "2026-12-15T08:15:00.000Z", power: 42.5 };
  assert.equal((await call([], request)).status, 403);
  assert.equal((await call([scope], { ...request, power: -1 })).status, 400);
  const result = await call([scope], request);
  assert.deepEqual(result, { status: 202, value: { accepted: true } });
  assert.deepEqual(saved, [request]);
  console.log(JSON.stringify({ path: "/api/" + scope, request, result }, null, 2));
}
