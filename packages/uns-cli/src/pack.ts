import { lstat, readFile, readdir, writeFile } from "node:fs/promises";
import path from "node:path";
import { buildServicePackage, isServiceFile, SERVICE_ROOT_FILES, SERVICE_ZIP_FILES, SERVICE_ZIP_LIMIT } from "@uns-kit/core/runtime/service-package.js";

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
  const { bytes, sha256, manifest } = buildServicePackage(files);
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
  console.log(target + "\n" + files.size + " files, " + bytes.length + " bytes\nSHA-256 " + sha256);
}
