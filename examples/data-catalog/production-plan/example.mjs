import {
  buildApiInteractionPath,
  buildApiInteractionsFromDataOfferSources,
  catalogPublicationHandler,
  defineDataCatalogField,
  defineDataCatalogQueryParam,
  defineDataCatalogSchema,
  registerApiCatalog,
} from "@uns-kit/api";
import { CatalogPublicationClient } from "@uns-kit/core/runtime/catalog-publication-client.js";
import { loadServiceAccessDeclaration } from "@uns-kit/core/runtime/service-access-package.js";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { pathToFileURL } from "node:url";

const { publications } = await loadServiceAccessDeclaration(new URL("./package.json", import.meta.url));
const operation = publications.operations[0];
export function offer(client) {
  return {
    offerId: operation.id,
    displayName: operation.title,
    description: "Planned furnace power in kW by start time",
    topic: "example/public/line-1",
    asset: "furnace",
    objectType: "dataset",
    objectId: "production-plan",
    attribute: "json",
    method: "GET",
    queryParams: ["from", "to"].map((key) =>
      defineDataCatalogQueryParam(key, "Instant with timezone, one hour maximum", { required: true, format: "date-time" }),
    ),
    response: { statusCode: "200", contentType: "application/json" },
    schema: defineDataCatalogSchema({
      id: operation.id,
      title: operation.title,
      contentType: "application/json",
      fields: [
        defineDataCatalogField("time", "string", "UTC start of interval", { path: "rows[].time", required: true, format: "date-time" }),
        defineDataCatalogField("plannedPower", "number", "Expected load in kW", { path: "rows[].plannedPower", required: true }),
      ],
    }),
    handler: ({ req, res }) =>
      catalogPublicationHandler(client, operation.id, async ({ history }) => {
        const source = await history("plan");
        if (source.truncated !== false) throw Error("Plan window incomplete");
        const names = source.columns.map((c) => (typeof c === "string" ? c : c.name));
        const time = names.findIndex((n) => n === "timestamp" || n === "time"),
          power = names.indexOf("value");
        if (time < 0 || power < 0) throw Error("Source shape changed");
        return { rows: source.data.map((row) => ({ time: row[time], plannedPower: row[power] })) };
      })(req, res),
  };
}

export function register(api, { controllerBase, rttNode, version, instanceId }) {
  const client = new CatalogPublicationClient({ controllerBase, rttNode, version, instanceId, manifest: publications });
  return registerApiCatalog(api, { dataOfferSources: { plan: offer(client) }, context: undefined });
}

if (process.argv[1] && pathToFileURL(process.argv[1]).href === import.meta.url) {
  const config = JSON.parse(readFileSync(new URL("./config-example.json", import.meta.url)));

  // Local broker fixture. The real client still performs both authorization checks.
  const actions = [];
  const client = new CatalogPublicationClient({
    controllerBase: "http://localhost",
    rttNode: "example-production-plan",
    version: "1.0.0",
    instanceId: "example",
    manifest: publications,
    tokenProvider: { getAccessToken: async () => "fixture" },
    fetch: async (url, request) => {
      const action = url.pathname.split("/").pop();
      actions.push(action);
      if (JSON.parse(request.body).callerToken !== "reader") return Response.json({}, { status: 403 });
      return Response.json(action === "history" ? { columns: ["time", "value"], data: [[config.from, 42.5]], truncated: false } : {});
    },
  });
  const plan = offer(client);
  const route = buildApiInteractionsFromDataOfferSources({ plan }).plan;
  assert.equal(buildApiInteractionPath(route), operation.path);
  assert.equal(route.registryTopic, "data-offer-endpoints");
  const run = async (caller) => {
    let response;
    await plan.handler({
      req: { method: "GET", headers: { authorization: "Bearer " + caller }, query: config },
      res: {
        setHeader() {},
        status(code) {
          return {
            json: () => {
              response = code;
            },
          };
        },
        json(body) {
          response = body;
        },
      },
    });
    return response;
  };
  assert.equal(await run("denied"), 403);
  const result = await run("reader");
  assert.deepEqual(actions, ["authorize", "authorize", "history", "authorize"]);
  assert.deepEqual(result, { rows: [{ time: config.from, plannedPower: 42.5 }] });
  // Pipe stdout to a file for a JSON export.
  console.log(JSON.stringify(result, null, 2));
}
