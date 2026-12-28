const fs = require("fs");
const path = require("path");

const protoSource = path.resolve("src/uns-grpc/uns-gateway.proto");
const protoDest = path.resolve("dist/uns-grpc/uns-gateway.proto");

if (!fs.existsSync(protoSource)) {
  console.error(`Cannot find ${protoSource}`);
  process.exit(1);
}

fs.mkdirSync(path.dirname(protoDest), { recursive: true });
fs.copyFileSync(protoSource, protoDest);

console.log(`Copied uns-gateway.proto -> ${protoDest}`);

const runtimeSnapshotSource=path.resolve("src/runtime/process-group-snapshot.mjs");
const runtimeSnapshotDest=path.resolve("dist/runtime/process-group-snapshot.mjs");
fs.mkdirSync(path.dirname(runtimeSnapshotDest),{recursive:true});
fs.copyFileSync(runtimeSnapshotSource,runtimeSnapshotDest);

fs.copyFileSync(path.resolve("src/runtime/process-group-backup-contract.json"),path.resolve("dist/runtime/process-group-backup-contract.json"));
for (const asset of ['mqtt-output-state-program.mjs','mqtt-output-state-program.d.mts','mqtt-output-state-contract.json']) {
  fs.copyFileSync(path.resolve('src/runtime',asset),path.resolve('dist/runtime',asset));
}
for (const asset of ["retained-store-job.mjs", "retained-store-job.d.mts", "retained-store-copy.mjs", "retained-store-copy.d.mts", "retained-store-storage.mjs", "retained-store-storage.d.mts", "retained-store-storage-contract.json"]) {
  fs.copyFileSync(path.resolve("src/runtime", asset), path.resolve("dist/runtime", asset));
}
fs.copyFileSync(path.resolve("../../docs/retained-store-adoption.md"), path.resolve("dist/runtime/retained-store-guide.md"));
fs.copyFileSync(path.resolve("../../docs/catalog-publication-access.md"), path.resolve("dist/runtime/service-access-guide.md"));
const serviceExamples = path.resolve("dist/runtime/service-access-examples");
fs.rmSync(serviceExamples, { recursive: true, force: true });
fs.mkdirSync(serviceExamples, { recursive: true });
fs.copyFileSync(path.resolve("../../examples/service-access/README.md"), path.join(serviceExamples, "README.md"));
// Explicit assets only: never bundle a developer's ignored config, .env or node_modules.
for (const [name, module] of [["background-reader", "reader.mjs"], ["configured-reader", "reader.mjs"], ["catalog-summary", "offer.mjs"], ["configured-catalog", "offer.mjs"]]) {
  for (const asset of ["package.json", "config-example.json", "README.md", "build.mjs", ".gitignore", "src/index.mjs", `src/${module}`]) {
    const target = path.join(serviceExamples, name, asset);
    fs.mkdirSync(path.dirname(target), { recursive: true });
    fs.copyFileSync(path.resolve("../../examples/service-access", name, asset), target);
  }
}
const retainedExamples = path.resolve("dist/runtime/retained-store-examples");
fs.mkdirSync(retainedExamples, { recursive: true });
for (const name of ["measurement-worker.manifest.json", "index-worker.manifest.json"]) {
  fs.copyFileSync(path.resolve("../../examples/retained-store", name), path.join(retainedExamples, name));
}

// Only reviewed files, never developer credentials, databases or generated output.
const apiExamples = path.resolve("dist/runtime/api-examples");
fs.rmSync(apiExamples, { recursive: true, force: true });
fs.mkdirSync(apiExamples, { recursive: true });
fs.copyFileSync(path.resolve("../../examples/README.md"),path.join(apiExamples,"README.md"));
const archiveExample = path.join(apiExamples, "archive-on-change");
fs.mkdirSync(archiveExample, { recursive: true });
for (const file of ["README.md", "config.json.example"]) {
  fs.copyFileSync(path.resolve("../../examples/archive-on-change", file), path.join(archiveExample, file));
}
for (const project of ["service-api/receive-forecast", "data-catalog/production-plan", "virtual-attributes/calculated-temperature", "virtual-attributes/production-forecast"]) {
  fs.mkdirSync(path.join(apiExamples, project), { recursive: true });
  for (const file of ["README.md", "package.json", "config-example.json", "example.mjs"]) {
    fs.copyFileSync(path.resolve("../../examples", project, file), path.join(apiExamples, project, file));
  }
}

const traceExample = path.join(apiExamples, "product-trace");
fs.mkdirSync(traceExample, { recursive: true });
for (const file of ["README.md", "service-schema.json", "example.mjs", "details.mjs", "assembly.mjs"]) {
  fs.copyFileSync(path.resolve("../../examples/product-trace", file), path.join(traceExample, file));
}
