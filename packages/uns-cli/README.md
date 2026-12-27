# @uns-kit/cli

Command line scaffolding tool for the UNS toolkit. Bootstraps new projects with `@uns-kit/core` preconfigured and ready to extend with plugins. Also provides configure and upgrade commands for existing projects.

Note: Apps built with uns-kit are intended to be managed by the **UNS OpenHub controller**.

## Choose an API

| Consumer | Use | Installed example |
| --- | --- | --- |
| A caller submitting a forecast or managing a service | Service route with its own grants | `service-api/receive-forecast` |
| A partner finding and exporting a documented dataset | Data Catalog offer with an approved publication | `data-catalog/production-plan` |
| A user reading or plotting a computed UNS attribute | On-demand Data or Table provider | `virtual-attributes/calculated-temperature` and `virtual-attributes/production-forecast` |

Find all four projects in `node_modules/@uns-kit/core/dist/runtime/api-examples/`.
Run `node example.mjs` in a copied example with the SDK installed.
A service route, a Catalog offer and a virtual attribute each need a separate declaration and authorization.

## Package a TypeScript service without Git

Run `uns-kit pack` in the project directory, or `uns-kit pack ./demo-meter`.

Optional `src/service-schema.json` declares reusable OpenHub definitions using
`service-schema-contract/v1`. Pack validates it, reports the schema ID and
definition count, and includes the file in the v1 ZIP manifest. Existing
projects can omit it. See the `@uns-kit/core` README for the declaration and
runtime offer example. Packing neither connects to MQTT nor activates a schema.

The CLI reads the project without running its scripts. It creates
`<name>-<version>.uns.zip` beside package.json and prints its SHA-256 digest.
Keep that exact ZIP for reinstallation. Bump the version before changing its contents.

Version 1 accepts an OpenHub add-on with an x.y.z version, a build script,
`src/index.ts`, `tsconfig.json` and `pnpm-lock.yaml`. The archive contains
source, the dependency lock, metadata and selected optional files, including
`config-example.json` and `service.bundle.json`. The limit is 512 files and
2 MiB including the manifest and ZIP headers. The CLI skips local environment
files, config.json, deployment profiles, Git metadata, build output and dependencies.
If your service needs custom settings, provide a credential-free
`config-example.json` in the project root (JSON object, up to 64 KiB). Otherwise
`pack` inserts the CLI's built-in OpenHub template with your package name into
the ZIP. A Controller with uploaded template support fills the empty `infra`
section with its broker host and port and supplies the missing UNS API URLs.
For older Controllers provide an explicit example with the required settings.
The CLI does not copy your project's production profile or write a file back
to the project. Check the broker and Controller addresses in the preview before
starting the service on a non-standard deployment.

Review source, examples and the bundle for embedded secrets before sharing them.

In a compatible Controller, an administrator can use **Micro services → Create
instance… → Upload package…**. Compare the digest with the CLI output and
import only code you trust. Import adds the version to the cluster catalog.
Installation runs package scripts on the selected controllers and needs registry
access or a populated pnpm cache. Configuration, access approval and starting
the instance remain separate. No repository connection or Git client is required.

## uns-kit in context

| Package | Description |
| --- | --- |
| [`@uns-kit/core`](https://github.com/uns-openhub/uns-kit/tree/master/packages/uns-core) | Base runtime (UnsProxyProcess, MQTT helpers, config tooling, gRPC gateway). |
| [`@uns-kit/api`](https://github.com/uns-openhub/uns-kit/tree/master/packages/uns-api) | Express plugin — HTTP endpoints, JWT/JWKS auth, Swagger, UNS metadata. |
| [`@uns-kit/cron`](https://github.com/uns-openhub/uns-kit/tree/master/packages/uns-cron) | Cron-driven scheduler that emits UNS events on a fixed cadence. |
| [`@uns-kit/cli`](https://github.com/uns-openhub/uns-kit/tree/master/packages/uns-cli) | CLI for scaffolding new UNS applications. |

## Prerequisites

- Node.js 22 or newer
- `pnpm`, `npm`, or `yarn`
- Git is optional for local projects. The separate `configure-devops` command requires Git.

## Create a new project

```bash
pnpm --package=@uns-kit/cli dlx uns-kit create my-uns-app
# or with npx
npx @uns-kit/cli create my-uns-app
```

After scaffolding:

```bash
cd my-uns-app
pnpm install
pnpm run dev
```

The scaffold creates a project directory from the default TypeScript template, pins `@uns-kit/core` to the current version, initialises a git repository if `git` is available, and marks the package as a controller-installable UNS OpenHub add-on in `package.json`.

The default template includes a Datahub REST client example (`UnsClient`) using
`ServiceTokenProvider`, which picks up the Controller's rotating service
credential on each request. Its README and agent guidance link to the
[Service access walkthrough](https://github.com/uns-openhub/uns-kit/blob/master/docs/catalog-publication-access.md)
and complete background-reader/catalog projects shipped with core. Declare the
required rights, have an administrator review them under Service access, then
start the prepared release. API scopes and MQTT broker ACLs are separate.

### Create from a service bundle

```bash
uns-kit create --bundle ./service.bundle.json
uns-kit create --bundle ./service.bundle.json --dest ./my-dir
uns-kit create --bundle ./service.bundle.json --dest . --allow-existing
```

For a local project, omit `repository` and leave `devops` out of `scaffold.features`.
The CLI skips Git entirely and creates no Azure pipeline. No repository account or token is needed.
Existing bundles that explicitly request `devops` still use their Azure organization and project.
Choosing a repository or publishing the project is a separate step.

Run `pnpm install` and `pnpm run build` inside the generated directory.
Set `infra.host` and `infra.port` for process messages and `output.host` and `output.port`
for measurements in your local `config.json`, then run `pnpm start`.
The default `wait` mode allows 25 seconds for activation. The interval publisher sends one sample per declared output at startup. Its value is
a placeholder. Implement and verify the calculation in `src/index.ts` using the
acceptance criteria in `SERVICE_SPEC.md`.

Bundle-driven create uses `service.bundle.json` as the source of truth. The CLI scaffolds the base app, copies the bundle into the project root, generates `SERVICE_SPEC.md` and `AGENTS.md`, and applies supported bundle features (`vscode`, `devops`, etc.). Only bundles with `scaffold.stack = "ts"` are accepted by this CLI; use `uns-kit-py` for Python bundles.

## Commands

### `uns-kit create <name>`
Scaffold a new project from the default TypeScript template.

### `uns-kit create --bundle <path> [--dest <dir>] [--allow-existing]`
Scaffold from a `service.bundle.json` descriptor.

### `uns-kit configure [dir] [features...]`
Apply one or more feature templates to an existing project in one go.

```bash
uns-kit configure                        # prompts for features
uns-kit configure --all                  # apply all available features
uns-kit configure ./my-app api cron      # add API and cron scaffolding
uns-kit configure ./my-app --overwrite   # refresh existing files from latest templates
```

Available feature names: `devops`, `vscode`, `codegen`, `api`, `cron`, `python`, `uns-reference`.

### `uns-kit configure-templates [dir] [templates...]`
Copy any template directory by name.

```bash
uns-kit configure-templates --all
uns-kit configure-templates uns-dictionary uns-measurements --overwrite
```

### `uns-kit configure-devops [dir]`
Add Azure DevOps pull-request tooling. Requires a git repository.

```bash
uns-kit configure-devops
pnpm install
pnpm run pull-request
```

### `uns-kit configure-vscode [dir]`
Copy `.vscode/launch.json` and a workspace file. Skips existing files unless `--overwrite` is passed.

### `uns-kit configure-codegen [dir]`
Scaffold GraphQL code generation (`codegen.ts`, placeholder types in `src/uns/`).

```bash
uns-kit configure-codegen
pnpm install
pnpm run generate-codegen   # regenerate strongly-typed GraphQL operations
```

### `uns-kit configure-api [dir]`
Copy API example stubs (`src/examples/api-example.ts`) and add `@uns-kit/api`.

```bash
uns-kit configure-api
pnpm install
```

The example shows both GET and POST endpoint registration with JWT auth, query params, request body schemas, and event handlers. Rename and adapt `api-example.ts` to `index.ts` as your starting point.

### `uns-kit configure-cron [dir]`
Copy cron example stubs and add `@uns-kit/cron`.

```bash
uns-kit configure-cron
pnpm install
```

### `uns-kit configure-python [dir]`
Copy Python gRPC gateway client scaffolding (no npm dependency required).

```bash
uns-kit configure-python
```

### `uns-kit configure-uns-reference [dir]`
Copy UNS dictionary and measurements JSON files into the project and add the `sync-uns-schema` script to `package.json`.

```bash
uns-kit configure-uns-reference
pnpm run sync-uns-schema   # pull latest schema from the controller
```

### `uns-kit upgrade [dir]`
Remove obsolete scripts from `package.json` and migrate to current conventions.

```bash
uns-kit upgrade           # upgrade current directory
uns-kit upgrade ./my-app  # upgrade a specific project
```

Adds missing `generate-config-schema`, `sync-uns-schema` and `sync-uns-metadata` entries to the project's `package.json`, preserving custom commands and installed dependency versions. Removes recognized legacy template commands only when other project scripts do not reference the old aliases. It also ensures UNS OpenHub add-on metadata and version-bounded migration guidance in `AGENTS.md`.

Run `pnpm install` and `pnpm run generate-config-schema` to regenerate the configuration schema and TypeScript types using the project's own `@uns-kit/core`. For GraphQL types, opt in with `uns-kit configure-codegen .`, then run `pnpm install` and `pnpm run generate-codegen`. Older projects can already have a GraphQL script from a previous template. The same opt-in command adds its configuration and declares its development dependencies.

The installed migration guide is `node_modules/@uns-kit/core/MIGRATIONS.md`.
For example, an upgrade crossing `<2.0.71` to `>=2.0.71` must review MQTT
shutdown ownership, while an upgrade starting at `2.0.71` or newer must not
rewrite shutdown code solely because of that migration.

### `uns-kit help`
Display usage information.

## Extend the config schema

Edit `src/config/project.config.extension.ts` inside your project and run:

```bash
pnpm run generate-config-schema
```

This regenerates `config.schema.json` and `src/config/app-config.ts` so editors and runtime types stay in sync with your extensions.

## Sync the UNS schema

After scaffolding (or at any time) pull the latest UNS dictionary and measurements from the controller:

```bash
pnpm run sync-uns-schema
```

The controller URL is read from `config.json` (`uns.rest`) automatically. You will be prompted for the bearer token if `UNS_CONTROLLER_TOKEN` is not set.

## License

MIT © Aljoša Vister
