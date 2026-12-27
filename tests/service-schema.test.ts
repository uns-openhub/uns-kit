import { describe, expect, it } from "vitest";
import { buildServiceSchemaContract, parseServiceSchema, serviceSchemaOffer } from "../packages/uns-core/src/runtime/service-schema.js";

const definition = { definitionKind: "attribute", definitionKey: "meter.power", content: { unit: "MW", description: "Power" } };
const schema = { contractVersion: "service-schema-contract/v1", schemaId: "demo.meter", schemaVersion: "1.0.0", definitions: [definition] };
const prefix = "uns-infra/demo/1-0-0/reader/";

describe("service schema v1", () => {
  it("matches the Controller v1 test vector and binds the exact transport identity", () => {
    const offer = serviceSchemaOffer(schema, prefix, "line");
    expect(offer.topic).toBe(prefix + "line/schema-contract");
    const contract = JSON.parse(offer.payload);
    expect(contract.digest).toBe("sha256:e04b81b71d7600cfd397ea264eb96800f50b0d1888acf1670a90221cfa169b77");
    expect(JSON.parse(serviceSchemaOffer(schema, prefix, "other").payload).digest).not.toBe(contract.digest);
    expect(() => serviceSchemaOffer(schema, prefix, "+")).toThrow();
    expect(() => serviceSchemaOffer(schema, "uns-infra/foo/+/bar/", "line")).toThrow();
    expect(() => parseServiceSchema(contract)).toThrow();
  });

  it("sorts definitions and normalizes templates without reordering columns", () => {
    const definitions = [{definitionKind:"measurement_unit", definitionKey:"power/mw", content:{columns:["b","a"]}}, definition];
    const a = serviceSchemaOffer({...schema, definitions, namespaceTemplates:["z","a","a"]}, prefix, "line");
    const b = serviceSchemaOffer({...schema, definitions:[...definitions].reverse(), namespaceTemplates:["a","z"]}, prefix, "line");
    expect(a).toEqual(b);
    expect(JSON.parse(a.payload).definitions[1].content.columns).toEqual(["b","a"]);
  });

  it("rejects malformed, oversized and executable definitions", () => {
    for (const definitions of [[], [definition,definition], Array(101).fill(definition),
      [{...definition,definitionKey:"a/b"}], [{...definition,definitionKind:"measurement_unit"}]]) {
      expect(() => parseServiceSchema({...schema,definitions})).toThrow();
    }
    for (const content of [{items:[{private_key:"x"}]}, {sql:"x"}, {invalid:Infinity},
      {text:"x".repeat(262144)}, JSON.parse('{"__proto__":{}}'), Array.from({length:21}).reduce(v=>({v}),{})]) {
      expect(() => parseServiceSchema({...schema,definitions:[{...definition,content}]})).toThrow();
    }
    expect(() => buildServiceSchemaContract(schema, {processVersion:" ",processName:"reader"})).toThrow();
  });
});
