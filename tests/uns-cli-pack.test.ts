import { afterEach, describe, expect, it } from "vitest";
import { mkdir, mkdtemp, readFile, rm, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { spawnSync } from "node:child_process";
import { createRequire } from "node:module";
import { buildServicePackage, verifyServicePackage, SERVICE_ZIP_LIMIT } from "../packages/uns-core/src/runtime/service-package.js";

const pkg = {
  name: "demo-meter", version: "1.2.3",
  scripts: { build: "exit 1" },
  unsDatahub: { schemaVersion: 1, kind: "addon", controllerCompatibility: ">=2 <3" },
};
function fixture() {
  return new Map([
    ["package.json", Buffer.from(JSON.stringify(pkg))],
    ["tsconfig.json", Buffer.from("{}")],
    ["pnpm-lock.yaml", Buffer.from("lockfileVersion: '9.0'\n")],
    ["src/index.ts", Buffer.from("console.log('demo');")],
  ]);
}
const roots: string[] = [];
afterEach(async () => { for (const root of roots.splice(0)) await rm(root,{recursive:true,force:true}); });

describe("uns-kit pack", () => {
  it("runs without Git, excludes local files, and never overwrites a different release", async () => {
    const root = await mkdtemp(join(tmpdir(), "service-pack-"));
    roots.push(root);
    for (const dir of ["src", "node_modules", ".git", "dist"]) await mkdir(join(root, dir));
    for (const [file, contents] of fixture()) await writeFile(join(root, file), contents);
    for (const file of [".env", ".npmrc", "config.json", "config-production.json", "node_modules/a.js", "dist/index.js", ".git/config"]) {
      await writeFile(join(root, file), "LOCAL_ONLY");
    }
    const cli = resolve("packages/uns-cli/src/index.ts");
    const run = () => spawnSync(process.execPath, [createRequire(import.meta.url).resolve("tsx/cli"), cli, "pack"], {
      cwd:root,env:{...process.env,PATH:root},encoding:"utf8",
    });
    const first = run();
    expect(first.status,first.stderr).toBe(0);
    const out = join(root,"demo-meter-1.2.3.uns.zip");
    const bytes = await readFile(out);
    expect(bytes.includes("LOCAL_ONLY")).toBe(false);
    const unpacked = verifyServicePackage(bytes).files;
    const template = JSON.parse(unpacked.get("config-example.json")!.toString());
    expect(template).toEqual({
      uns: { processName: pkg.name, instanceMode: "wait", env: "prod" },
      infra: {},
    });
    expect(unpacked.delete("config-example.json")).toBe(true);
    expect(unpacked).toEqual(fixture());
    await expect(readFile(join(root, "config-example.json"))).rejects.toMatchObject({code: "ENOENT"});
    expect(run().status).toBe(0);
    await writeFile(join(root,"src/index.ts"), "new code");
    expect(run().status).not.toBe(0);
    expect(await readFile(out)).toEqual(bytes);
    await symlink("../.env", join(root,"src/linked.ts"));
    expect(run().stderr).toContain("Cannot package links");
  }, 20000);

  it("preserves explicit examples and rejects unusable templates or links", async () => {
    const { packService } = await import("../packages/uns-cli/src/pack.js");
    const root = await mkdtemp(join(tmpdir(), "service-template-"));
    roots.push(root);
    await mkdir(join(root, "src"));
    for (const [file, contents] of fixture()) await writeFile(join(root, file), contents);
    const file = join(root, "config-example.json");
    await writeFile(file, "private-values-are-not-printed");
    await expect(packService(root)).rejects.toThrow(/^Invalid JSON in config-example\.json\.$/);
    for (const bad of ["[]", "null", "{", " ".repeat(65536) + "{}"]) {
      await writeFile(file, bad);
      await expect(packService(root)).rejects.toThrow();
    }
    const custom = Buffer.from('{"meter":{"interval":15}}');
    await writeFile(file, custom);
    await packService(root);
    const zip = await readFile(join(root, "demo-meter-1.2.3.uns.zip"));
    expect(verifyServicePackage(zip).files.get("config-example.json")).toEqual(custom);
    await rm(file);
    await symlink("package.json", file);
    await expect(packService(root)).rejects.toThrow("Cannot package links");
  });

  it("rejects altered content, altered directory records and trailing bytes", () => {
    const {bytes} = buildServicePackage(fixture());
    for (const at of [0, 7, bytes.indexOf("console.log"), bytes.length-5]) {
      const bad = Buffer.from(bytes);
      bad[at] ^= 1;
      expect(() => verifyServicePackage(bad)).toThrow();
    }
    expect(() => verifyServicePackage(Buffer.concat([bytes,Buffer.from("x")]))).toThrow();
    expect(() => verifyServicePackage(Buffer.alloc(SERVICE_ZIP_LIMIT+1))).toThrow();
  });

  it.each(["src/../escape.ts", "src/.env", "src/Config.json", "src/INDEX.ts", "/src/file.ts", "src/bad\\file.ts", "src/node_modules/a.ts"])("rejects %s", name => {
    expect(() => buildServicePackage(fixture().set(name,Buffer.from("x")))).toThrow();
  });

  it("rejects dependencies unavailable outside the developer workspace", () => {
    expect(() => buildServicePackage(fixture().set("pnpm-lock.yaml",Buffer.from("version: link:../dev")))).toThrow();
  });
});

it("carries an optional schema in a checksummed v1 source entry", () => {
  const name = "src/service-schema.json";
  const schema = { contractVersion: "service-schema-contract/v1", schemaId: "meter", schemaVersion: "1.0.0",
    definitions: [{ definitionKind: "attribute", definitionKey: "meter.power", content: { unit: "MW" } }] };
  expect(verifyServicePackage(buildServicePackage(fixture()).bytes).serviceSchema).toBeUndefined();
  const files = fixture().set(name,Buffer.from(JSON.stringify(schema)));
  const {bytes} = buildServicePackage(files);
  const verified = verifyServicePackage(bytes);
  expect(verified.serviceSchema).toEqual(schema);
  expect(verified.files.get(name)).toEqual(files.get(name));
  expect(verified.manifest.format).toBe("uns-service-package-v1");
  for (const bad of ["{", "{}", JSON.stringify({...schema,service:{}})]) {
    expect(() => buildServicePackage(fixture().set(name,Buffer.from(bad)))).toThrow();
  }
});
