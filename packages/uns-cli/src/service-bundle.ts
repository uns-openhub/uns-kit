import { readFile } from "node:fs/promises";

export type SupportedBundleStack = "ts" | "python";

export type ServiceBundle = {
  schemaVersion: 1;
  kind: "uns-service-bundle";
  metadata: {
    name: string;
    displayName?: string;
    serviceType?: string;
    summary?: string;
    description?: string;
    owner?: string;
    tags: string[];
  };
  scaffold: {
    stack: SupportedBundleStack | string;
    template: string;
    features: string[];
  };
  repository?: {
    provider?: string;
    organization?: string;
    project?: string;
    repository?: string;
    defaultBranch?: string;
  };
  domain?: {
    inputs: unknown[];
    outputs: unknown[];
  };
  docs: {
    serviceSpec: {
      goals: string[];
      nonGoals: string[];
      acceptanceCriteria: string[];
    };
    agents: {
      projectContext: string[];
      guardrails: string[];
      firstTasks: string[];
      verification: string[];
    };
  };
};

type JsonRecord = Record<string, unknown>;

export type ServiceBundlePathParts = {
  topicPrefix: string;
  asset: string;
  objectType: string;
  objectId: string;
  attribute: string;
};

export type ServiceBundlePublisherContract = {
  mode: "uns-topic-publish";
  fullPath: string;
  pathParts: ServiceBundlePathParts;
  validityMode: "interval";
  expectedIntervalMs: number;
};

type ReadBundleOptions = {
  expectedStack: SupportedBundleStack;
  cliName: string;
  counterpartCliName: string;
};

const DEFAULT_PUBLISHER_EXPECTED_INTERVAL_MS = 60_000;

export async function readAndValidateServiceBundle(
  bundlePath: string,
  options: ReadBundleOptions,
): Promise<{ bundle: ServiceBundle; raw: string }> {
  const raw = await readFile(bundlePath, "utf8");
  const parsed = parseJsonObject(raw, bundlePath);
  const bundle = validateServiceBundle(parsed, options);
  return { bundle, raw };
}

export function generateServiceSpecMarkdown(bundle: ServiceBundle): string {
  const lines = [
    "# SERVICE_SPEC",
    "",
    "> Generated from `service.bundle.json`. Update the bundle as the source of truth.",
    "",
    "## Service Identity",
    ...renderKeyValueList([
      ["Name", bundle.metadata.name],
      ["Display Name", bundle.metadata.displayName],
      ["Service Type", bundle.metadata.serviceType],
      ["Owner", bundle.metadata.owner],
      ["Tags", bundle.metadata.tags.length ? bundle.metadata.tags.join(", ") : "None"],
    ]),
    "",
    "## Summary",
    "",
    bundle.metadata.summary?.trim() || "Not provided.",
    "",
    "## Description",
    "",
    bundle.metadata.description?.trim() || "Not provided.",
    "",
    "## Scaffold",
    ...renderKeyValueList([
      ["Stack", bundle.scaffold.stack],
      ["Template", bundle.scaffold.template],
      ["Features", bundle.scaffold.features.length ? bundle.scaffold.features.join(", ") : "None"],
    ]),
  ];

  if (bundle.repository) {
    lines.push(
      "",
      "## Repository",
      ...renderKeyValueList([
        ["Provider", bundle.repository.provider],
        ["Organization", bundle.repository.organization],
        ["Project", bundle.repository.project],
        ["Repository", bundle.repository.repository],
        ["Default Branch", bundle.repository.defaultBranch],
      ]),
    );
  }

  if (bundle.domain) {
    const outputPublisherContracts = getServiceBundleOutputPublisherContracts(bundle);
    lines.push(
      "",
      "## Domain Inputs",
      ...renderUnknownList(bundle.domain.inputs),
      "",
      "## Domain Outputs",
      ...renderUnknownList(bundle.domain.outputs),
    );
    if (outputPublisherContracts.length) {
      lines.push(
        "",
        "## Output Publisher Contracts",
        ...outputPublisherContracts.map(
          (contract) =>
            `- ${contract.fullPath}: validityMode: "interval", expectedIntervalMs: ${contract.expectedIntervalMs}`,
        ),
      );
    }
  }

  lines.push(
    "",
    "## Goals",
    ...renderStringList(bundle.docs.serviceSpec.goals),
    "",
    "## Non-Goals",
    ...renderStringList(bundle.docs.serviceSpec.nonGoals),
    "",
    "## Acceptance Criteria",
    ...renderStringList(bundle.docs.serviceSpec.acceptanceCriteria),
    "",
  );

  return lines.join("\n");
}

export function generateAgentsMarkdown(bundle: ServiceBundle): string {
  const outputPublisherContracts = getServiceBundleOutputPublisherContracts(bundle);
  const lines = [
    "# AGENTS",
    "",
    "> This project was bootstrapped from `service.bundle.json`. Regenerate derived docs from the bundle instead of treating this file as the source of truth.",
    "",
    "## Service",
    ...renderKeyValueList([
      ["Name", bundle.metadata.name],
      ["Display Name", bundle.metadata.displayName],
      ["Stack", bundle.scaffold.stack],
      ["Template", bundle.scaffold.template],
    ]),
    "",
    ...(bundle.scaffold.stack === "ts" ? [
      "## Instance descriptions (Codex and Claude)",
      "- With @uns-kit/core >=3.0.78 keep description stable. Build instanceDescription with describeInstance(active, project) and publish both via the same UnsProxyProcess.publishServiceMetadata call after startup and each successful configuration change.",
      "- Project only public counts, modes, labels and approved UNS paths into summary, inputs, outputs and dependencies. Keep capabilities on service metadata. Never include credentials, references, host addresses, raw config, customer values or logs. Describe intent, not observed health.",
      "- Test two different configurations, invalid updates and retained MQTT output on loopback. Keep the previous description on rejected changes. See UNS Kit examples/instance-description.",
      "",
    ] : []),
    "## Bundle Source",
    "",
    "- Read `service.bundle.json` first when planning or generating service-specific code; it is the project source of truth.",
    "- Keep `SERVICE_SPEC.md` and this file aligned with `service.bundle.json` when the bundle changes.",
    "",
    "<!-- uns-kit:migrations:start -->",
    "## UNS Kit dependency upgrades",
    "- When crossing `<3.0.41` to `>=3.0.41`, typed null scalar clears require explicit publisher allowNullData and data.valueType string/number. Update readers first; opt-in peers have a distinct handover compatibility hash, ordinary peers remain unchanged. Never replace null with zero, empty text or a missing update.",
    "- When crossing `<3.0.40` to `>=3.0.40`, async MQTT consumers may opt into managedInput/setInputHandler and bounded RAM publishBackpressure. Review an initial cold upgrade for the changed input compatibility; await all work, preserve failed input and use one retryable SDK signal owner. Supporting hosts must use launch-bound cooperative stop; a legacy PM2 deadline can still force termination. Follow MIGRATIONS.md and the MQTT drain example.",
    "- When crossing `<3.0.39` to `>=3.0.39`, read-only API handlers may explicitly await runReadOnlyRequest(res, work) before their first async step. Drain waits for actual work after disconnect; undeclared/effectful unknown outcomes stay blocked. Do not infer safety from GET/POST. Follow MIGRATIONS.md and the HTTP example.",
    "- When crossing `<3.0.38` to `>=3.0.38`, correlated-v2 MQTT handover uses format3 on both peers. Review the initial stop-before-start SDK upgrade; never bypass mixed-format refusal. Missing or ambiguous input overlap keeps the source active. Reconcile an unknown result under the same operation, and return ownership through a fresh reverse hot handover. Follow `MIGRATIONS.md` and the SDK example.",
    "- When crossing `<3.0.34` to `>=3.0.34`, paired-to-direct retirement is optional: use the shared declared selectors, startup/readiness and retained policy5 contract; stop/drain both old owners before one launch, preserve the input journal, update the backup helper for manifest2 and reconcile unknown outcomes in the same operation.",
    "- When crossing `<3.0.33` to `>=3.0.33`, clean MQTT migration is an opt-in shared capability: declare mqttDrain protocol1 and acknowledge prepared handlers with enableMigrationDrain(); preserve retained queues and standalone cleanup. Explicit enabled:false requires an empty, unowned output queue.",
    "- When crossing `<3.0.32` to `>=3.0.32`, existing services remain unchanged. Enabling a Runtime MQTT outbox on an authorized process group requires the separate reviewed protocol3 transition and shared capability declaration. Preserve input/output journals, stop admission and drain accepted input before stopping the publisher on rollback, and block restoration on pending output or unknown outcomes. Never add application-specific Controller rules.",
    "- When crossing `<3.0.31` to `>=3.0.31`, ordinary services remain unchanged. Optional Runtime-managed MQTT outboxes require explicit `output.publishQueue.storage: runtime`, a trusted private per-Controller external mount and matching backup support. Preserve schema1 queues; restoring managed state requires a stopped source and an empty offline target. Read the version-bounded migration before enabling it.",
    "- When crossing `<3.0.30` to `>=3.0.30`, MQTT output persistence remains opt-in. Preserve existing queues; distinguish local admission from broker delivery, and do not combine a durable outbox with legacy RAM/hash handover. Read MIGRATIONS.md for the actual version boundary.",
    "- When crossing `<3.0.29` to `>=3.0.29`, configuration-owned process groups opt into shared protocol2/policy4. Keep business resources in the app, bind immutable snapshots and journal generations, use reviewed generation/version transitions, and preserve old journals/policies. Ordinary services and existing file groups need no migration.",
    "- When crossing `<3.0.27` to `>=3.0.27`, reviewed process-group runtimes and host launchers must use the shared runtime contract and data-only package descriptor; keep application names, mappings and group lists out of the Controller. Legacy policies remain frozen compatibility readers.",
    "",
    "- Before changing any `@uns-kit/*` version, record the installed source version and intended target version.",
    "- When crossing `<3.0.23` to `>=3.0.23`, applications with accepted work outside MQTT should register `handoverShutdown` before creating proxies; its async drain must not call `process.exit`.",
    "- After installing the target version, read `node_modules/@uns-kit/core/MIGRATIONS.md` and apply every migration whose version boundary is crossed. Do not apply unrelated migrations.",
    "- When crossing `<2.0.71` to `>=2.0.71`, inspect MQTT proxy ownership and follow the documented shutdown migration. Process-owned and standalone proxies have different shutdown paths.",
    "- When crossing `<3.0.0` to `>=3.0.0`, migrate MQTT `message.table.columns` publishers from named arrays to named objects and consumers to object-entry iteration. Keep schema `tableColumns` and Assistant/UI table formats unchanged.",
    "- When crossing `<3.0.7` to `>=3.0.7`, update the application's direct `zod` dependency to Zod 4, migrate Zod-3-only project config extension APIs, and regenerate `config.schema.json` plus `src/config/app-config.ts`.",
    "<!-- uns-kit:migrations:end -->",
    "",
  ];

  if (outputPublisherContracts.length) {
    lines.push(
      "## Output Publishing",
      ...outputPublisherContracts.flatMap((contract) => [
        `- ${contract.fullPath} publishes interval data with validityMode: "interval" and expectedIntervalMs: ${contract.expectedIntervalMs}.`,
        "- Do not publish interval attributes without both fields.",
      ]),
      "",
    );
  }

  lines.push(
    "## Project Context",
    ...renderStringList(bundle.docs.agents.projectContext),
    "",
    "## Guardrails",
    ...renderStringList(bundle.docs.agents.guardrails),
    "",
    "## First Tasks",
    ...renderStringList(bundle.docs.agents.firstTasks),
    "",
    "## Verification",
    ...renderStringList(bundle.docs.agents.verification),
    "",
  );

  return lines.join("\n");
}

export function getServiceBundleOutputPublisherContracts(bundle: ServiceBundle): ServiceBundlePublisherContract[] {
  const outputs = Array.isArray(bundle.domain?.outputs) ? bundle.domain.outputs : [];
  return outputs
    .map((output) => readOutputPublisherContract(output))
    .filter((contract): contract is ServiceBundlePublisherContract => Boolean(contract));
}

function readOutputPublisherContract(output: unknown): ServiceBundlePublisherContract | null {
  if (!isRecord(output)) {
    return null;
  }
  const rawPublisherContract = isRecord(output.publisherContract) ? output.publisherContract : null;
  if (!rawPublisherContract) {
    return null;
  }
  const mode = readOptionalString(rawPublisherContract.mode);
  if (mode && mode !== "uns-topic-publish") {
    return null;
  }
  const validityMode = readOptionalString(rawPublisherContract.validityMode);
  if (validityMode && validityMode !== "interval") {
    return null;
  }
  const fullPath = readOptionalString(rawPublisherContract.fullPath) ?? readOptionalString(output.topic);
  const pathParts = readPathParts(rawPublisherContract.pathParts) ?? readPathParts(output.pathParts);
  if (!fullPath || !pathParts) {
    return null;
  }
  return {
    mode: "uns-topic-publish",
    fullPath,
    pathParts,
    validityMode: "interval",
    expectedIntervalMs:
      readPositiveInteger(rawPublisherContract.expectedIntervalMs) ??
      readPositiveInteger(output.expectedIntervalMs) ??
      DEFAULT_PUBLISHER_EXPECTED_INTERVAL_MS,
  };
}

function readPathParts(value: unknown): ServiceBundlePathParts | null {
  if (!isRecord(value)) {
    return null;
  }
  const topicPrefix = readOptionalString(value.topicPrefix);
  const asset = readOptionalString(value.asset);
  const objectType = readOptionalString(value.objectType);
  const objectId = readOptionalString(value.objectId);
  const attribute = readOptionalString(value.attribute);
  if (!topicPrefix || !asset || !objectType || !objectId || !attribute) {
    return null;
  }
  return { topicPrefix, asset, objectType, objectId, attribute };
}

function readOptionalString(value: unknown): string | undefined {
  return typeof value === "string" && value.trim().length ? value.trim() : undefined;
}

function readPositiveInteger(value: unknown): number | undefined {
  const parsed =
    typeof value === "number"
      ? value
      : typeof value === "string" && value.trim().length
        ? Number(value.trim())
        : NaN;
  if (!Number.isFinite(parsed) || parsed <= 0) {
    return undefined;
  }
  return Math.floor(parsed);
}

function isRecord(value: unknown): value is JsonRecord {
  return Boolean(value && typeof value === "object" && !Array.isArray(value));
}

function validateServiceBundle(value: JsonRecord, options: ReadBundleOptions): ServiceBundle {
  const schemaVersion = value.schemaVersion;
  if (schemaVersion !== 1) {
    throw new Error(`service bundle schemaVersion must be 1. Received ${JSON.stringify(schemaVersion)}.`);
  }

  const kind = value.kind;
  if (kind !== "uns-service-bundle") {
    throw new Error(`service bundle kind must be "uns-service-bundle". Received ${JSON.stringify(kind)}.`);
  }

  const metadata = requireObject(value.metadata, "metadata");
  const scaffold = requireObject(value.scaffold, "scaffold");
  const repository = optionalObject(value.repository, "repository");
  const domain = optionalObject(value.domain, "domain");
  const docs = optionalObject(value.docs, "docs");
  optionalObject(value.provenance, "provenance");

  const normalized: ServiceBundle = {
    schemaVersion: 1,
    kind: "uns-service-bundle",
    metadata: {
      name: requireNonEmptyString(metadata.name, "metadata.name"),
      displayName: optionalNonEmptyString(metadata.displayName, "metadata.displayName"),
      serviceType: optionalNonEmptyString(metadata.serviceType, "metadata.serviceType"),
      summary: optionalNonEmptyString(metadata.summary, "metadata.summary"),
      description: optionalNonEmptyString(metadata.description, "metadata.description"),
      owner: optionalNonEmptyString(metadata.owner, "metadata.owner"),
      tags: optionalStringArray(metadata.tags, "metadata.tags"),
    },
    scaffold: {
      stack: requireNonEmptyString(scaffold.stack, "scaffold.stack"),
      template: requireNonEmptyString(scaffold.template, "scaffold.template"),
      features: dedupeStrings(optionalStringArray(scaffold.features, "scaffold.features")),
    },
    repository: repository
      ? {
          provider: optionalNonEmptyString(repository.provider, "repository.provider"),
          organization: optionalNonEmptyString(repository.organization, "repository.organization"),
          project: optionalNonEmptyString(repository.project, "repository.project"),
          repository: optionalNonEmptyString(repository.repository, "repository.repository"),
          defaultBranch: optionalNonEmptyString(repository.defaultBranch, "repository.defaultBranch"),
        }
      : undefined,
    domain: domain
      ? {
          inputs: optionalUnknownArray(domain.inputs, "domain.inputs"),
          outputs: optionalUnknownArray(domain.outputs, "domain.outputs"),
        }
      : undefined,
    docs: {
      serviceSpec: normalizeServiceSpecDocs(optionalObject(docs?.serviceSpec, "docs.serviceSpec")),
      agents: normalizeAgentsDocs(optionalObject(docs?.agents, "docs.agents")),
    },
  };

  if (normalized.scaffold.stack !== options.expectedStack) {
    throw new Error(
      `Bundle scaffold.stack is "${normalized.scaffold.stack}". Use ${options.counterpartCliName} create --bundle <path> instead of ${options.cliName}.`,
    );
  }

  if (normalized.scaffold.template !== "default") {
    throw new Error(
      `Bundle scaffold.template must be "default" for this MVP. Received "${normalized.scaffold.template}".`,
    );
  }

  return normalized;
}

function normalizeServiceSpecDocs(value?: JsonRecord): ServiceBundle["docs"]["serviceSpec"] {
  return {
    goals: optionalStringArray(value?.goals, "docs.serviceSpec.goals"),
    nonGoals: optionalStringArray(value?.nonGoals, "docs.serviceSpec.nonGoals"),
    acceptanceCriteria: optionalStringArray(value?.acceptanceCriteria, "docs.serviceSpec.acceptanceCriteria"),
  };
}

function normalizeAgentsDocs(value?: JsonRecord): ServiceBundle["docs"]["agents"] {
  return {
    projectContext: optionalStringArray(value?.projectContext, "docs.agents.projectContext"),
    guardrails: optionalStringArray(value?.guardrails, "docs.agents.guardrails"),
    firstTasks: optionalStringArray(value?.firstTasks, "docs.agents.firstTasks"),
    verification: optionalStringArray(value?.verification, "docs.agents.verification"),
  };
}

function parseJsonObject(raw: string, bundlePath: string): JsonRecord {
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch (error) {
    throw new Error(`Failed to parse bundle JSON at ${bundlePath}: ${(error as Error).message}`);
  }

  return requireObject(parsed, "bundle");
}

function requireObject(value: unknown, path: string): JsonRecord {
  if (!value || typeof value !== "object" || Array.isArray(value)) {
    throw new Error(`${path} must be an object.`);
  }
  return value as JsonRecord;
}

function optionalObject(value: unknown, path: string): JsonRecord | undefined {
  if (value === undefined || value === null) {
    return undefined;
  }
  return requireObject(value, path);
}

function requireNonEmptyString(value: unknown, path: string): string {
  if (typeof value !== "string" || !value.trim()) {
    throw new Error(`${path} is required and must be a non-empty string.`);
  }
  return value.trim();
}

function optionalNonEmptyString(value: unknown, path: string): string | undefined {
  if (value === undefined || value === null || value === "") {
    return undefined;
  }
  return requireNonEmptyString(value, path);
}

function optionalStringArray(value: unknown, path: string): string[] {
  if (value === undefined || value === null) {
    return [];
  }
  if (!Array.isArray(value)) {
    throw new Error(`${path} must be an array of strings.`);
  }
  return value.map((item, index) => requireNonEmptyString(item, `${path}[${index}]`));
}

function optionalUnknownArray(value: unknown, path: string): unknown[] {
  if (value === undefined || value === null) {
    return [];
  }
  if (!Array.isArray(value)) {
    throw new Error(`${path} must be an array.`);
  }
  return value;
}

function dedupeStrings(values: string[]): string[] {
  const seen = new Set<string>();
  const deduped: string[] = [];
  for (const value of values) {
    if (!seen.has(value)) {
      seen.add(value);
      deduped.push(value);
    }
  }
  return deduped;
}

function renderKeyValueList(entries: Array<[string, string | undefined]>): string[] {
  return entries.map(([label, value]) => `- ${label}: ${value && value.trim() ? value : "Not specified"}`);
}

function renderStringList(items: string[]): string[] {
  if (!items.length) {
    return ["- None specified."];
  }
  return items.map((item) => `- ${item}`);
}

function renderUnknownList(items: unknown[]): string[] {
  if (!items.length) {
    return ["- None specified."];
  }

  return items.map((item) => {
    if (typeof item === "string" && item.trim()) {
      return `- ${item}`;
    }
    return `- \`${JSON.stringify(item)}\``;
  });
}
