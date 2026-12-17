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
    expect(verifyServicePackage(bytes).files).toEqual(fixture());
    expect(run().status).toBe(0);
    await writeFile(join(root,"src/index.ts"), "new code");
    expect(run().status).not.toBe(0);
    expect(await readFile(out)).toEqual(bytes);
    await symlink("../.env", join(root,"src/linked.ts"));
    expect(run().stderr).toContain("Cannot package links");
  }, 20000);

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
