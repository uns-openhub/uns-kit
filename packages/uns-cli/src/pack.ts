import { lstat, readFile, readdir, writeFile } from "node:fs/promises";
import path from "node:path";
import { buildServicePackage, isServiceFile, SERVICE_ROOT_FILES, SERVICE_ZIP_FILES, SERVICE_ZIP_LIMIT } from "@uns-kit/core/runtime/service-package.js";

function parseJson(file: string, contents: Buffer) {
  try {
    return JSON.parse(contents.toString("utf8"));
  } catch {
    // SyntaxError can include excerpts of the input.
    throw Error("Invalid JSON in " + file + ".");
  }
}

export async function packService(dir = ".") {
  const root = path.resolve(dir);
  const files = new Map<string, Buffer>();
  let total = 0;
  async function collect(name: string) {
    const file = path.join(root, name);
    const stat = await lstat(file);
    if (stat.isSymbolicLink()) throw Error("Cannot package links: " + name);
    if (stat.isDirectory() && (name === "src" || name.startsWith("src/"))) {
      if (name.length > 240) throw Error("Source path too long.");
      for (const child of await readdir(file)) {
        if (!child.startsWith(".") && child !== "node_modules") await collect(name + "/" + child);
      }
      return;
    }
    if (!stat.isFile() || !isServiceFile(name)) throw Error("Unsupported service file: " + name);
    total += stat.size;
    if (total > SERVICE_ZIP_LIMIT || files.size >= SERVICE_ZIP_FILES) throw Error("Package exceeds the file or size limit.");
    files.set(name, await readFile(file));
  }
  const names = await readdir(root);
  for (const name of SERVICE_ROOT_FILES) if (names.includes(name)) await collect(name);
  await collect("src");
  // Only an explicit example may override the SDK defaults. Never read a
  // deployment profile from the project: it may contain live credentials.
  const example = "config-example.json";
  if (!files.has(example)) {
    const pkg = files.get("package.json");
    if (!pkg) throw Error("Missing required file package.json");
    const name = parseJson("package.json", pkg)?.name;
    // The target resolves the broker and API addresses. A developer machine,
    // a container and a three-node cluster need different connection settings.
    const defaults = { uns: { processName: name, instanceMode: "wait", env: "prod" }, infra: {} };
    files.set(example, Buffer.from(JSON.stringify(defaults, null, 2) + "\n"));
  }
  const contents = files.get(example)!;
  if (contents.length > 65536) throw Error("config-example.json exceeds 64 KiB.");
  const config = parseJson(example, contents);
  if (!config || typeof config !== "object" || Array.isArray(config)) {
    throw Error("config-example.json must contain a JSON object.");
  }
  // Reserve one ZIP entry for the manifest added by the package builder.
  if (files.size >= SERVICE_ZIP_FILES) throw Error("Package exceeds the file limit.");
  const { bytes, sha256, manifest, serviceSchema } = buildServicePackage(files);
  const target = path.join(root, manifest.name + "-" + manifest.version + ".uns.zip");
  try {
    await writeFile(target, bytes, { flag: "wx", mode: 0o600 });
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== "EEXIST") throw error;
    const existing = await lstat(target);
    if (!existing.isFile() || existing.size !== bytes.length || !(await readFile(target)).equals(bytes)) {
      throw Error("Package already exists with different contents. Increase the service version.");
    }
  }
  if (serviceSchema) console.log("Schema " + serviceSchema.schemaId + " · " + serviceSchema.definitions.length + (serviceSchema.definitions.length === 1 ? " definition" : " definitions"));
  console.log(target + "\n" + files.size + " files, " + bytes.length + " bytes\nSHA-256 " + sha256);
}
