import { SERVICE_SCHEMA_FILE, SERVICE_SCHEMA_MAX_BYTES, parseServiceSchema } from "./service-schema.js";
import { createHash } from "node:crypto";
import { crc32 } from "node:zlib";

// A deterministic, bounded ZIP subset. Only regular, stored files, no OS
// attributes, links, compression, extra fields or alternate directory names.
export const SERVICE_ZIP_LIMIT = 2 * 1024 * 1024;
export const SERVICE_ZIP_FILES = 512;
export const SERVICE_ROOT_FILES = [
  "package.json", "pnpm-lock.yaml", "tsconfig.json", "tsconfig.build.json",
  "config.schema.json", "config-example.json", "service.bundle.json",
  "README.md", "LICENSE", "SERVICE_SPEC.md", "AGENTS.md",
];
export function isServiceFile(name: string): boolean {
  if (SERVICE_ROOT_FILES.includes(name)) return true;
  if (!name.startsWith("src/") || name.length > 240 || !/\.(?:[cm]?ts|[cm]?js|json|graphql|sql|example)$/.test(name)) return false;
  return name.split("/").every(p => /^[a-zA-Z0-9_@-][a-zA-Z0-9_.@-]*$/.test(p)
    && !p.endsWith(".") && !/^(?:node_modules|credentials|secrets?|config(?:-production)?\.json|con|aux|nul|prn|com\d|lpt\d)(?:\.|$)/i.test(p));
}
const sha256 = (bytes: Buffer) => createHash("sha256").update(bytes).digest("hex");
const fail = (): never => { throw Error("Invalid or modified UNS package. Run uns-kit pack again."); };

function archive(entries: Map<string, Buffer>): Buffer {
  const local: Buffer[] = [], directory: Buffer[] = [];
  let offset = 0;
  for (const [file, body] of entries) {
    const name = Buffer.from(file);
    const header = Buffer.alloc(30);
    header.writeUInt32LE(0x04034b50);
    header.writeUInt16LE(20, 4);
    header.writeUInt16LE(33, 12); // 1980-01-01
    header.writeUInt32LE(crc32(body), 14);
    header.writeUInt32LE(body.length, 18);
    header.writeUInt32LE(body.length, 22);
    header.writeUInt16LE(name.length, 26);
    const central = Buffer.alloc(46);
    central.writeUInt32LE(0x02014b50);
    central.writeUInt16LE(20, 4);
    header.copy(central, 6, 4, 30);
    central.writeUInt32LE(offset, 42);
    directory.push(central, name);
    local.push(header, name, body);
    offset += 30 + name.length + body.length;
  }
  const end = Buffer.alloc(22);
  end.writeUInt32LE(0x06054b50);
  end.writeUInt16LE(entries.size, 8);
  end.writeUInt16LE(entries.size, 10);
  end.writeUInt32LE(directory.reduce((n, b) => n + b.length, 0), 12);
  end.writeUInt32LE(offset, 16);
  return Buffer.concat([...local, ...directory, end]);
}

export function buildServicePackage(files: ReadonlyMap<string, Buffer>) {
  if (files.size > SERVICE_ZIP_FILES) throw Error("Too many service files.");
  const sorted = new Map<string, Buffer>();
  const names = new Set<string>();
  let total = 0;
  for (const name of [...files.keys()].sort()) {
    if (!isServiceFile(name) || names.has(name.toLowerCase())) throw Error("Invalid or duplicate service file.");
    names.add(name.toLowerCase());
    const body = files.get(name)!;
    total += body.length;
    if (total > SERVICE_ZIP_LIMIT) throw Error("Service package exceeds 2 MiB.");
    if (body.includes(0) || /-----BEGIN [A-Z ]*PRIVATE KEY-----/.test(body.toString())) throw Error("Binary or private key material cannot be packaged.");
    sorted.set(name, body);
  }
  for (const name of ["package.json", "pnpm-lock.yaml", "tsconfig.json", "src/index.ts"]) {
    if (!files.get(name)?.length) throw Error("Missing required file " + name);
  }
  let pkg;
  try { pkg = JSON.parse(files.get("package.json")!.toString("utf8")); } catch { throw Error("Invalid package.json."); }
  if (typeof pkg?.name !== "string" || !/^[a-z0-9][a-z0-9_-]{0,99}$/.test(pkg.name)
      || typeof pkg.version !== "string" || !/^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)$/.test(pkg.version)
      || pkg.version.length > 48 || pkg.unsDatahub?.schemaVersion !== 1 || pkg.unsDatahub.kind !== "addon"
      || typeof pkg.scripts?.build !== "string" || !pkg.scripts.build.trim()) {
    throw Error("Expected an OpenHub add-on with a lowercase service name, an x.y.z version and a build script.");
  }
  if (pkg.packageManager && !/^pnpm@\d+\.\d+\.\d+(?:\+sha\d+\.[a-f0-9]+)?$/.test(pkg.packageManager)) throw Error("Use a pinned pnpm package manager.");
  if (/(?:^|[\s'"])(?:file:|link:|workspace:|git\+|git:\/\/|git@|https?:\/\/[^/\s]+@)/im.test(files.get("pnpm-lock.yaml")!.toString())) {
    throw Error("Use registry dependencies without local paths, Git or credentials.");
  }
  if (names.has(SERVICE_SCHEMA_FILE) && !sorted.has(SERVICE_SCHEMA_FILE)) throw Error("Use " + SERVICE_SCHEMA_FILE);
  const schemaFile = sorted.get(SERVICE_SCHEMA_FILE);
  let serviceSchema;
  if (schemaFile) {
    if (schemaFile.length > SERVICE_SCHEMA_MAX_BYTES) throw Error("Service schema exceeds 256 KiB.");
    let input: unknown;
    try { input = JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(schemaFile)); }
    catch { throw Error("Invalid JSON in " + SERVICE_SCHEMA_FILE); }
    serviceSchema = parseServiceSchema(input);
  }
  const manifest = {
    format: "uns-service-package-v1", name: pkg.name as string, version: pkg.version as string,
    files: [...sorted].map(([path, body]) => ({ path, bytes: body.length, sha256: sha256(body) })),
  };
  const bytes = archive(new Map([["manifest.json", Buffer.from(JSON.stringify(manifest) + "\n")], ...sorted]));
  if (bytes.length > SERVICE_ZIP_LIMIT) throw Error("Service package exceeds 2 MiB.");
  return { ...(serviceSchema ? { serviceSchema } : {}), bytes, sha256: sha256(bytes), manifest, packageJson: pkg as Record<string, unknown> };
}

export function verifyServicePackage(bytes: Buffer) {
  if (bytes.length > SERVICE_ZIP_LIMIT) return fail();
  const files = new Map<string, Buffer>();
  let offset = 0;
  while (offset + 30 <= bytes.length && bytes.readUInt32LE(offset) === 0x04034b50) {
    const nameLength = bytes.readUInt16LE(offset + 26);
    const start = offset + 30 + nameLength;
    const end = start + bytes.readUInt32LE(offset + 18);
    if (end > bytes.length || nameLength > 240 || files.size >= SERVICE_ZIP_FILES) return fail();
    const name = bytes.toString("utf8", offset + 30, start);
    if (offset === 0 ? name !== "manifest.json" : !isServiceFile(name) || files.has(name)) return fail();
    if (offset !== 0) files.set(name, bytes.subarray(start, end));
    offset = end;
  }
  // Rebuild every byte including CRCs, file hashes, names and the central
  // directory before exposing any file. Never extract using an external tool.
  const verified = buildServicePackage(files);
  if (!bytes.equals(verified.bytes)) return fail();
  return { ...verified, files };
}
